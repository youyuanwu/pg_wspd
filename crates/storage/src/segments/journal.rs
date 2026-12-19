use std::{
    fs,
    io::{self, Write},
    os::unix::fs::FileExt,
    path::Path,
};

use super::{Manifest, SegmentStore, StoreConfig, corrupt, open_directory, open_file, read_exact};
use crate::remove_if_present;

const MAGIC: &[u8; 8] = b"WSPDSEG1";
const MANIFEST: &str = "segments";
const MAX_MANIFEST_BYTES: u64 = 64 << 20;
const UNDO_HEADER: usize = 32;

fn publish_record(dir: &Path, name: &str, bytes: &[u8]) -> io::Result<()> {
    let next = dir.join("next");
    let mut file = open_file(&next, true)?;
    file.write_all(bytes)?;
    file.write_all(&crc32fast::hash(bytes).to_le_bytes())?;
    file.sync_all()?;
    fs::rename(next, dir.join(name))?;
    open_directory(dir)?.sync_all()
}

fn record(path: &Path, limit: u64) -> io::Result<Vec<u8>> {
    let file = open_file(path, false)?;
    let len = file.metadata()?.len();
    if !(4..=limit).contains(&len) {
        return Err(corrupt("invalid WAL metadata length"));
    }
    let mut bytes = vec![0; len as usize];
    read_exact(&file, 0, &mut bytes)?;
    let (body, crc) = bytes.split_at(bytes.len() - 4);
    if crc32fast::hash(body).to_le_bytes() != crc {
        return Err(corrupt("WAL metadata checksum mismatch"));
    }
    bytes.truncate(bytes.len() - 4);
    Ok(bytes)
}

pub(super) fn load_manifest(root: &Path, config: StoreConfig) -> io::Result<Manifest> {
    let bytes = record(&root.join(MANIFEST), MAX_MANIFEST_BYTES)?;
    let body = bytes
        .strip_prefix(MAGIC)
        .ok_or_else(|| corrupt("unknown WAL segment format"))?;
    let manifest: Manifest =
        serde_json::from_slice(body).map_err(|_| corrupt("invalid WAL segment manifest"))?;
    let snap = manifest.snapshot;
    let size = u64::from(config.segment_size);
    if manifest.config != config
        || snap.id == 0
        || snap.first_segno != config.start_lsn / size
        || manifest.segments.len() as u64 > config.capacity_bytes / size
        || snap.next_segno != snap.first_segno + manifest.segments.len() as u64
        || snap
            .through
            .is_some_and(|end| !(config.start_lsn..=snap.next_segno * size).contains(&end))
        || (snap.id == 1) != snap.through.is_none()
        || (snap.id == 1) != manifest.segments.is_empty()
    {
        return Err(corrupt("invalid WAL inventory or mismatched configuration"));
    }
    for image in &manifest.segments {
        if image.checksums.len() != (config.segment_size / config.block_size.max(4096)) as usize
            || image
                .written
                .iter()
                .any(|r| r.is_empty() || r.end > config.segment_size)
            || image.written.windows(2).any(|w| w[0].end >= w[1].start)
        {
            return Err(corrupt("invalid WAL block inventory or coverage"));
        }
    }
    Ok(manifest)
}

impl SegmentStore {
    pub(super) fn publish(&self) -> io::Result<()> {
        let mut bytes = MAGIC.to_vec();
        serde_json::to_writer(&mut bytes, &self.manifest)?;
        if bytes.len() as u64 + 4 > MAX_MANIFEST_BYTES {
            return Err(io::Error::new(
                io::ErrorKind::StorageFull,
                "WAL segment manifest capacity exhausted",
            ));
        }
        publish_record(&self.root, MANIFEST, &bytes)
    }

    // One immutable record per published unit. Empty payloads are creation
    // intents for new segments; they never stand for missing preimages.
    pub(super) fn save_undo(&self, lsn: u64, block: &[u8]) -> io::Result<()> {
        let mut bytes = Vec::with_capacity(UNDO_HEADER + block.len());
        bytes.extend_from_slice(&self.manifest.config.store_id.to_le_bytes());
        bytes.extend_from_slice(&self.manifest.snapshot.id.to_le_bytes());
        bytes.extend_from_slice(&lsn.to_le_bytes());
        bytes.extend_from_slice(block);
        publish_record(&self.root.join("undo"), &format!("{lsn:016X}"), &bytes)
    }

    pub(super) fn clear_undo(&self) -> io::Result<()> {
        let dir = self.root.join("undo");
        for entry in fs::read_dir(&dir)? {
            fs::remove_file(entry?.path())?;
        }
        open_directory(&dir)?.sync_all()
    }

    pub(super) fn restore(&self, path: &Path) -> io::Result<()> {
        let bytes = record(path, (UNDO_HEADER + self.unit() as usize + 4) as u64)?;
        if bytes.len() < UNDO_HEADER {
            return Err(corrupt("short WAL undo header"));
        }
        let store_id = u128::from_le_bytes(bytes[..16].try_into().unwrap());
        let version = u64::from_le_bytes(bytes[16..24].try_into().unwrap());
        let lsn = u64::from_le_bytes(bytes[24..32].try_into().unwrap());
        let block = &bytes[UNDO_HEADER..];
        let config = self.manifest.config;
        let snap = self.manifest.snapshot;
        if store_id != config.store_id
            || version == 0
            || path.file_name().unwrap() != format!("{lsn:016X}").as_str()
            || !lsn.is_multiple_of(self.unit().into())
            || lsn < config.start_lsn
            || lsn > config.start_lsn + config.capacity_bytes - u64::from(self.unit())
        {
            return Err(corrupt("invalid WAL undo identity"));
        }
        if version == snap.id - 1 {
            return Ok(());
        }
        if version != snap.id {
            return Err(corrupt("unexpected WAL undo version"));
        }
        let segno = lsn / self.size();
        let offset = lsn % self.size();
        if segno >= snap.next_segno {
            if !block.is_empty()
                || offset != 0
                || config.start_lsn + config.capacity_bytes - lsn < self.size()
            {
                return Err(corrupt("invalid WAL creation intent"));
            }
            return remove_if_present(&self.path(segno));
        }
        let index = self.index(segno)?;
        let expected =
            self.manifest.segments[index].checksums[(offset / u64::from(self.unit())) as usize];
        if block.len() != self.unit() as usize || crc32fast::hash(block) != expected {
            return Err(corrupt("invalid WAL block preimage"));
        }
        let file = self.file(segno)?;
        file.write_all_at(block, offset)?;
        file.sync_all()
    }

    pub(super) fn reconcile(&self) -> io::Result<()> {
        let wal = self.root.join("pg_wal");
        let wal_dir = open_directory(&wal)?;
        let undo = self.root.join("undo");
        open_directory(&undo)?;
        // A rename observed after process death may not yet be durable.
        // Stabilize that choice before touching the journal.
        remove_if_present(&self.root.join("next"))?;
        self.directory.sync_all()?;
        for entry in fs::read_dir(undo)? {
            let entry = entry?;
            if entry.file_name() != "next" {
                self.restore(&entry.path())?;
            }
        }
        let snapshot = self.manifest.snapshot;
        let mut buf = vec![0; self.unit() as usize];
        for segno in snapshot.first_segno..snapshot.next_segno {
            let file = self.file(segno)?;
            let index = self.index(segno)?;
            for offset in (0..self.manifest.config.segment_size).step_by(buf.len()) {
                self.block(&file, index, offset, &mut buf)?;
            }
        }
        let count = fs::read_dir(wal)?.try_fold(0usize, |n, entry| entry.map(|_| n + 1))?;
        if count != self.manifest.segments.len() {
            return Err(corrupt("unexpected WAL segment in inventory"));
        }
        wal_dir.sync_all()?;
        self.clear_undo()
    }
}
