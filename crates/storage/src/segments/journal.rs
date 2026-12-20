use std::{
    fs,
    io::{self, Write},
    path::Path,
};

use super::{Manifest, SegmentStore, StoreConfig, corrupt, open_directory, open_file, read_exact};
use crate::remove_if_present;

const MAGIC: &[u8; 8] = b"WSPDSEG3";
const MANIFEST: &str = "segments";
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

pub(super) fn load_manifest(root: &Path, config: StoreConfig) -> io::Result<Manifest> {
    let bytes = record(&root.join(MANIFEST), MAX_MANIFEST_BYTES)?;
    if bytes.starts_with(b"WSPDSEG2") {
        return Err(corrupt(
            "WSPDSEG2 uses a legacy undo directory; create a fresh segment store",
        ));
    }
    let body = bytes
        .strip_prefix(MAGIC)
        .ok_or_else(|| corrupt("unknown WAL segment format"))?;
    let manifest: Manifest =
        serde_json::from_slice(body).map_err(|_| corrupt("invalid WAL segment manifest"))?;
    let snap = manifest.snapshot;
    let size = u64::from(config.segment_size);
    if manifest.config != config
        || snap.id == 0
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

    #[cfg_attr(
        feature = "telemetry",
        tracing::instrument(name = "wal.publish_manifest", skip_all)
    )]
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

    pub(super) fn reconcile(&mut self) -> io::Result<()> {
        let wal = self.root.join("pg_wal");
        let wal_dir = open_directory(&wal)?;
        let undo = self.undo_file()?;
        // A rename observed after process death may not yet be durable.
        // Stabilize that choice before touching the journal.
        remove_if_present(&self.root.join("next"))?;
        self.directory.sync_all()?;
        // A complete last slot can be visible after process death before its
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
