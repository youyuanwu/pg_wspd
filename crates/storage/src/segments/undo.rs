//! A durable prefix of reusable, independently checksummed preimages.

use std::{
    collections::BTreeSet,
    fs::{File, Metadata},
    io,
    os::{
        fd::AsRawFd,
        unix::fs::{FileExt, MetadataExt},
    },
    path::Path,
};

use super::{SegmentStore, StoreConfig, corrupt, open_file, read_exact};
use crate::remove_if_present;

const HEADER: usize = 44;
const EXTENT: u64 = 1 << 20;

// Never share a write unit with the previous, already synced record.
pub(super) fn stride(config: StoreConfig) -> u64 {
    2 * u64::from(config.block_size.max(4096))
}

fn reserve(file: &File, offset: u64) -> io::Result<()> {
    let offset = i64::try_from(offset).map_err(|_| corrupt("WAL undo offset overflow"))?;
    // posix_fallocate returns the error number directly, not through errno.
    let error = unsafe { libc::posix_fallocate(file.as_raw_fd(), offset, EXTENT as i64) };
    if error != 0 {
        return Err(io::Error::from_raw_os_error(error));
    }
    Ok(())
}

pub(super) fn create(root: &Path) -> io::Result<Metadata> {
    let file = open_file(&root.join("undo"), true)?;
    reserve(&file, 0)?;
    file.sync_all()?;
    file.metadata()
}

impl SegmentStore {
    pub(super) fn undo_file(&self) -> io::Result<File> {
        let file = open_file(&self.root.join("undo"), false)?;
        let meta = file.metadata()?;
        let limit = self.manifest.config.capacity_bytes / self.size() * self.size();
        if (meta.dev(), meta.ino()) != (self.manifest.undo_device, self.manifest.undo_inode)
            || !meta.len().is_multiple_of(EXTENT)
            || meta.len() / 2 > limit
            || meta.len() / stride(self.manifest.config) < self.undo_slots
        {
            return Err(corrupt("invalid WAL undo file identity or size"));
        }
        Ok(file)
    }

    #[cfg_attr(
        feature = "telemetry",
        tracing::instrument(name = "wal.save_undo", skip_all)
    )]
    pub(super) fn save_undo(&mut self, lsn: u64, block: &[u8]) -> io::Result<()> {
        let config = self.manifest.config;
        let offset = self
            .undo_slots
            .checked_mul(stride(config))
            .ok_or_else(|| corrupt("WAL undo offset overflow"))?;
        let file = self.undo_file()?;
        if offset == file.metadata()?.len() {
            if offset / 2 >= config.capacity_bytes / self.size() * self.size() {
                return Err(io::Error::new(
                    io::ErrorKind::StorageFull,
                    "WAL undo capacity exhausted",
                ));
            }
            reserve(&file, offset)?;
        }

        let mut bytes = Vec::with_capacity(HEADER + self.unit() as usize + 4);
        bytes.extend_from_slice(&config.store_id.to_le_bytes());
        bytes.extend_from_slice(&self.manifest.snapshot.id.to_le_bytes());
        bytes.extend_from_slice(&self.undo_slots.to_le_bytes());
        bytes.extend_from_slice(&lsn.to_le_bytes());
        bytes.extend_from_slice(&(block.len() as u32).to_le_bytes());
        bytes.extend_from_slice(block);
        bytes.resize(HEADER + self.unit() as usize, 0);
        bytes.extend_from_slice(&crc32fast::hash(&bytes).to_le_bytes());
        wal_io!("file.write", file.write_all_at(&bytes, offset))?;
        wal_io!("file.sync", file.sync_all())?;
        self.undo_slots += 1;
        Ok(())
    }

    pub(super) fn restore_undo(&self, file: &File) -> io::Result<bool> {
        let config = self.manifest.config;
        let mut buf = vec![0; HEADER + self.unit() as usize + 4];
        let mut restored = BTreeSet::new();
        let mut ended = false;
        let mut torn = false;
        for slot in 0..file.metadata()?.len() / stride(config) {
            read_exact(file, slot * stride(config), &mut buf)?;
            if buf.iter().all(|&b| b == 0) {
                ended = true;
                continue;
            }
            let (body, crc) = buf.split_at(buf.len() - 4);
            if crc32fast::hash(body).to_le_bytes() != crc {
                // At most the next slot can tear before its WAL mutation.
                // Reconcile must still verify every segment and its inventory.
                if ended {
                    return Err(corrupt("invalid WAL undo suffix"));
                }
                torn = true;
                ended = true;
                continue;
            }
            let store_id = u128::from_le_bytes(body[..16].try_into().unwrap());
            let version = u64::from_le_bytes(body[16..24].try_into().unwrap());
            let index = u64::from_le_bytes(body[24..32].try_into().unwrap());
            let lsn = u64::from_le_bytes(body[32..40].try_into().unwrap());
            let len = u32::from_le_bytes(body[40..HEADER].try_into().unwrap());
            if store_id != config.store_id
                || index != slot
                || version == 0
                || version > self.manifest.snapshot.id
                || !lsn.is_multiple_of(self.unit().into())
                || (len != 0 && len != self.unit())
            {
                return Err(corrupt("invalid WAL undo identity"));
            }
            // Older generations can refer to segments already retired.
            if version < self.manifest.snapshot.id {
                ended = true;
                continue;
            }
            if ended || !restored.insert(lsn) {
                return Err(corrupt("noncontiguous or duplicate WAL undo record"));
            }
            self.restore(lsn, &body[HEADER..HEADER + len as usize])?;
        }
        Ok(torn || !restored.is_empty())
    }

    fn restore(&self, lsn: u64, block: &[u8]) -> io::Result<()> {
        let snap = self.manifest.snapshot;
        let segno = lsn / self.size();
        if segno < snap.first_segno
            || segno >= u64::MAX / self.size()
            || segno - snap.first_segno >= self.manifest.config.capacity_bytes / self.size()
        {
            return Err(corrupt("invalid WAL undo segment"));
        }
        let offset = lsn % self.size();
        if segno >= snap.next_segno {
            if !block.is_empty() || offset != 0 {
                return Err(corrupt("invalid WAL creation intent"));
            }
            return remove_if_present(&self.path(segno));
        }
        let image = &self.manifest.segments[self.index(segno)?];
        let expected = image.checksums[(offset / u64::from(self.unit())) as usize];
        if block.len() != self.unit() as usize || crc32fast::hash(block) != expected {
            return Err(corrupt("invalid WAL block preimage"));
        }
        let file = self.file(segno)?;
        file.write_all_at(block, offset)?;
        file.sync_all()
    }
}
