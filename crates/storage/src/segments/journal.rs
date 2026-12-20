use std::{
    fs::{self, File},
    io::{self, Write},
    os::unix::fs::{FileExt, MetadataExt},
    path::Path,
};

use super::{
    Manifest, SegmentStore, StoreConfig, corrupt, open_directory, open_file, read_exact, reserve,
};
use crate::remove_if_present;

const MAGIC: &[u8; 8] = b"WSPDSEG5";
const MANIFEST: &str = "segments";
const SLOTS: [&str; 2] = ["segments.0", "segments.1"];
const EXTENT: u64 = 64 << 10;
const SEAL_SIZE: usize = 40;
const RETENTION: &str = "retention";
const MAX_MANIFEST_BYTES: u64 = 64 << 20;

fn publish_record(dir: &Path, name: &str, bytes: &[u8]) -> io::Result<()> {
    let next = dir.join("next");
    let mut file = open_file(&next, true)?;
    wal_io!("file.write", {
        file.write_all(bytes)?;
        file.write_all(&crc32fast::hash(bytes).to_le_bytes())
    })?;
    wal_io!("file.sync", file.sync_all())?;
    wal_io!("file.rename", fs::rename(next, dir.join(name)))?;
    wal_io!("directory.sync", open_directory(dir)?.sync_all())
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

fn seal(manifest: &Manifest, payload_crc: u32) -> [u8; SEAL_SIZE] {
    let mut bytes = [0; SEAL_SIZE];
    bytes[..8].copy_from_slice(MAGIC);
    bytes[8..24].copy_from_slice(&manifest.config.store_id.to_le_bytes());
    bytes[24..32].copy_from_slice(&manifest.snapshot.id.to_le_bytes());
    bytes[32..36].copy_from_slice(&payload_crc.to_le_bytes());
    let crc = crc32fast::hash(&bytes[..36]);
    bytes[36..].copy_from_slice(&crc.to_le_bytes());
    bytes
}

fn read_seal(file: &File, config: StoreConfig) -> io::Result<[u8; SEAL_SIZE]> {
    let mut bytes = [0; SEAL_SIZE];
    read_exact(file, 0, &mut bytes[..8])?;
    match &bytes[..8] {
        b"WSPDSEG2" => return Err(corrupt("WSPDSEG2 requires a fresh segment store")),
        b"WSPDSEG3" => return Err(corrupt("WSPDSEG3 requires a fresh segment store")),
        b"WSPDSEG4" => return Err(corrupt("WSPDSEG4 requires a fresh segment store")),
        magic if magic != MAGIC => return Err(corrupt("unknown WAL segment format")),
        _ => {}
    }
    let meta = file.metadata()?;
    if meta.len() != SEAL_SIZE as u64 || meta.nlink() != 1 {
        return Err(corrupt("invalid WAL publication record file"));
    }
    read_exact(file, 8, &mut bytes[8..])?;
    if bytes[8..24] != config.store_id.to_le_bytes() {
        return Err(corrupt("wrong WAL publication record identity"));
    }
    Ok(bytes)
}

fn write_seal(file: &File, bytes: &[u8; SEAL_SIZE]) -> io::Result<()> {
    wal_io!("manifest.seal_write", file.write_all_at(bytes, 0))?;
    wal_io!("manifest.seal_sync", file.sync_data())
}

fn slot_size(file: &File) -> io::Result<u64> {
    let meta = file.metadata()?;
    let len = meta.len();
    if meta.nlink() != 1
        || !(EXTENT..=MAX_MANIFEST_BYTES).contains(&len)
        || !len.is_multiple_of(EXTENT)
    {
        return Err(corrupt("invalid WAL manifest slot file"));
    }
    Ok(len)
}

// A short or torn payload is only tolerable in the unacknowledged slot.
fn read_slot(
    root: &Path,
    config: StoreConfig,
    index: usize,
) -> io::Result<Option<(Manifest, u32)>> {
    let file = open_file(&root.join(SLOTS[index]), false)?;
    let size = slot_size(&file)?;
    // A complete candidate can be visible after process death before its sync.
    file.sync_data()?;
    let mut header = [0; 8];
    read_exact(&file, 0, &mut header)?;
    let len = u32::from_le_bytes(header[..4].try_into().unwrap());
    let crc = u32::from_le_bytes(header[4..].try_into().unwrap());
    if len == 0 || u64::from(len) + 8 > size {
        return Ok(None);
    }
    let mut body = vec![0; len as usize];
    read_exact(&file, 8, &mut body)?;
    if crc32fast::hash(&body) != crc {
        return Ok(None);
    }
    let manifest: Manifest =
        serde_json::from_slice(&body).map_err(|_| corrupt("invalid WAL segment manifest"))?;
    let snap = manifest.snapshot;
    let size = u64::from(config.segment_size);
    if manifest.config != config
        || snap.id == 0
        || snap.id % 2 != index as u64
        || snap.first_segno < config.start_lsn / size
        || snap.next_segno > u64::MAX / size
        || (snap.id == 1 && snap.first_segno != config.start_lsn / size)
        || manifest.segments.len() as u64 > config.capacity_bytes / size
        || snap.next_segno.checked_sub(snap.first_segno) != Some(manifest.segments.len() as u64)
        || snap
            .through
            .is_some_and(|end| !(snap.first_segno * size..=snap.next_segno * size).contains(&end))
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
    Ok(Some((manifest, crc)))
}

pub(super) fn load_manifest(root: &Path, config: StoreConfig) -> io::Result<Manifest> {
    let file = open_file(&root.join(MANIFEST), false)?;
    let published = read_seal(&file, config)?;
    let mut slots = [read_slot(root, config, 0)?, read_slot(root, config, 1)?];
    slots.sort_by_key(|slot| slot.as_ref().map(|(m, _)| m.snapshot.id));
    let [older, newest] = slots;
    let (manifest, crc) = newest.ok_or_else(|| corrupt("no valid WAL manifest slot"))?;
    let latest = seal(&manifest, crc);
    if let Some((prior, _)) = &older
        && (manifest.snapshot.id - prior.snapshot.id != 1
            || manifest.undo_device != prior.undo_device
            || manifest.undo_inode != prior.undo_inode)
    {
        return Err(corrupt("inconsistent WAL manifest slots"));
    }
    if published != latest {
        // A valid seal is a durable lower bound. Never silently roll back
        // acknowledged WAL on a bad payload. A torn seal is possible only
        // after both consecutive payloads have reached stable storage.
        let (prior, prior_crc) = older.ok_or_else(|| corrupt("missing published WAL manifest"))?;
        let previous = seal(&prior, prior_crc);
        let torn = crc32fast::hash(&published[..36]).to_le_bytes() != published[36..]
            && (0..SEAL_SIZE).all(|i| published[i] == previous[i] || published[i] == latest[i]);
        if published != previous && !torn {
            return Err(corrupt("WAL publication record does not match either slot"));
        }
        write_seal(&file, &latest)?;
    } else {
        file.sync_data()?;
    }
    Ok(manifest)
}

impl SegmentStore {
    fn retention_identity(&self) -> Vec<u8> {
        let config = self.manifest.config;
        let mut bytes = b"WSPDRET1".to_vec();
        bytes.extend_from_slice(&config.store_id.to_le_bytes());
        bytes.extend_from_slice(&config.timeline.to_le_bytes());
        bytes.extend_from_slice(&(config.start_lsn / self.size()).to_le_bytes());
        bytes
    }

    pub(super) fn publish_retention(&self, first: u64) -> io::Result<()> {
        let mut bytes = self.retention_identity();
        bytes.extend_from_slice(&first.to_le_bytes());
        publish_record(&self.root, RETENTION, &bytes)
    }

    fn reclaim_retired(&mut self) -> io::Result<()> {
        let bytes = record(&self.root.join(RETENTION), 48)?;
        let first = bytes
            .strip_prefix(self.retention_identity().as_slice())
            .and_then(|b| b.try_into().ok())
            .map(u64::from_le_bytes)
            .ok_or_else(|| corrupt("invalid WAL retention identity"))?;
        let snap = self.manifest.snapshot;
        if first < snap.first_segno
            || (first != snap.first_segno
                && (first >= snap.next_segno
                    || snap.through.is_none_or(|end| first * self.size() > end)))
        {
            return Err(corrupt("invalid WAL retention bound"));
        }
        // A later data manifest can omit an image only after its unlink
        // was synced. Only the old manifest's retired prefix needs cleanup.
        for segno in snap.first_segno..first {
            match fs::symlink_metadata(self.path(segno)) {
                Ok(_) => {
                    self.file(segno)?;
                    fs::remove_file(self.path(segno))?;
                }
                Err(e) if e.kind() == io::ErrorKind::NotFound => (),
                Err(e) => return Err(e),
            }
        }
        self.manifest
            .segments
            .drain(..(first - snap.first_segno) as usize);
        self.manifest.snapshot.first_segno = first;
        Ok(())
    }

    pub(super) fn init_manifest(&self) -> io::Result<()> {
        for name in SLOTS {
            let file = open_file(&self.root.join(name), true)?;
            reserve(&file, 0, EXTENT)?;
            file.sync_all()?;
        }
        let file = open_file(&self.root.join(MANIFEST), true)?;
        let bytes = self.write_slot()?;
        write_seal(&file, &bytes)?;
        self.directory.sync_all()
    }

    pub(super) fn write_slot(&self) -> io::Result<[u8; SEAL_SIZE]> {
        let mut bytes = vec![0; 8];
        serde_json::to_writer(&mut bytes, &self.manifest)?;
        if bytes.len() as u64 > MAX_MANIFEST_BYTES {
            return Err(io::Error::new(
                io::ErrorKind::StorageFull,
                "WAL segment manifest capacity exhausted",
            ));
        }
        let len = (bytes.len() - 8) as u32;
        let crc = crc32fast::hash(&bytes[8..]);
        bytes[..4].copy_from_slice(&len.to_le_bytes());
        bytes[4..8].copy_from_slice(&crc.to_le_bytes());
        let name = SLOTS[(self.manifest.snapshot.id % 2) as usize];
        let file = open_file(&self.root.join(name), false)?;
        let allocated = slot_size(&file)?;
        let required = (bytes.len() as u64).next_multiple_of(EXTENT);
        if required > allocated {
            reserve(&file, allocated, required - allocated)?;
        }
        wal_io!("manifest.slot_write", file.write_all_at(&bytes, 0))?;
        wal_io!("manifest.slot_sync", file.sync_data())?;
        Ok(seal(&self.manifest, crc))
    }

    #[cfg_attr(
        feature = "telemetry",
        tracing::instrument(name = "wal.publish_manifest", skip_all)
    )]
    pub(super) fn publish(&self) -> io::Result<()> {
        let file = open_file(&self.root.join(MANIFEST), false)?;
        let prior = read_seal(&file, self.manifest.config)?;
        if crc32fast::hash(&prior[..36]).to_le_bytes() != prior[36..]
            || u64::from_le_bytes(prior[24..32].try_into().unwrap())
                != self.manifest.snapshot.id - 1
        {
            return Err(corrupt("unexpected WAL publication record"));
        }
        let bytes = self.write_slot()?;
        write_seal(&file, &bytes)
    }

    pub(super) fn reconcile(&mut self) -> io::Result<()> {
        let wal = self.root.join("pg_wal");
        let wal_dir = open_directory(&wal)?;
        let undo = self.undo_file()?;
        // A rename observed after process death may not yet be durable.
        // Stabilize that choice before touching the journal.
        remove_if_present(&self.root.join("next"))?;
        self.directory.sync_all()?;
        // A complete last batch can be visible after process death before its
        // sync. Stabilize it before recovery itself can tear a segment write.
        undo.sync_all()?;
        self.reclaim_retired()?;
        let reset = self.restore_undo(&undo)?;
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
        // A new writer can reuse the same snapshot ID after rollback. Retire
        // the old prefix only after the entire image and inventory are stable.
        if reset {
            undo.set_len(0)?;
            undo.sync_all()?;
        }
        self.undo_slots = 0;
        Ok(())
    }
}
