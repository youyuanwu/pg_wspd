//! A durable prefix of reusable, independently checksummed preimages.

use std::{
    collections::BTreeSet,
    fs::{File, Metadata},
    io,
    os::unix::fs::{FileExt, MetadataExt},
    path::Path,
};

use super::{SegmentStore, StoreConfig, corrupt, open_file, read_exact, reserve, sync_file};
use crate::remove_if_present;

pub(super) const BATCH_BYTES: u32 = 64 << 10;
const HEADER: usize = 48;
const EXTENT: u64 = 1 << 20;

// The first unit holds a preimage. Only a batch's first slot writes the
// second unit, so even a torn continuation cannot damage a stale header.
pub(super) fn stride(config: StoreConfig) -> u64 {
    2 * u64::from(config.block_size.max(4096))
}

pub(super) fn create(root: &Path) -> io::Result<Metadata> {
    let file = open_file(&root.join("undo"), true)?;
    reserve(&file, 0, EXTENT)?;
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
    pub(super) fn save_undo(&mut self, lsn: u64, mask: u32, blocks: &[u8]) -> io::Result<()> {
        let config = self.manifest.config;
        let stride = stride(config);
        let unit = self.unit() as usize;
        let count = u64::from(mask.count_ones().max(1));
        let required = self
            .undo_slots
            .checked_add(count)
            .and_then(|end| end.checked_mul(stride))
            .ok_or_else(|| corrupt("WAL undo offset overflow"))?;
        let file = self.undo_file()?;
        let allocated = file.metadata()?.len();
        if required > allocated {
            if required / 2 > config.capacity_bytes / self.size() * self.size() {
                return Err(io::Error::new(
                    io::ErrorKind::StorageFull,
                    "WAL undo capacity exhausted",
                ));
            }
            reserve(
                &file,
                allocated,
                required.next_multiple_of(EXTENT) - allocated,
            )?;
        }

        let offset = self.undo_slots * stride;
        let mut bytes = Vec::with_capacity(unit + HEADER);
        let mut slot = 0;
        for (i, block) in blocks.chunks_exact(unit).enumerate() {
            if mask & (1 << i) == 0 {
                continue;
            }
            if slot == 0 {
                bytes.extend_from_slice(block);
            } else {
                wal_io!(
                    "file.write",
                    file.write_all_at(block, offset + slot * stride)
                )?;
            }
            slot += 1;
        }
        // Zero mask is a new-segment intent, with no preimage.
        bytes.resize(unit, 0);
        bytes.extend_from_slice(&config.store_id.to_le_bytes());
        bytes.extend_from_slice(&self.manifest.snapshot.id.to_le_bytes());
        bytes.extend_from_slice(&self.undo_slots.to_le_bytes());
        bytes.extend_from_slice(&lsn.to_le_bytes());
        bytes.extend_from_slice(&mask.to_le_bytes());
        bytes.extend_from_slice(&crc32fast::hash(&bytes[unit..]).to_le_bytes());
        wal_io!("file.write", file.write_all_at(&bytes, offset))?;
        sync_file(&file, required > allocated)?;
        self.undo_slots += count;
        Ok(())
    }

    pub(super) fn restore_undo(&self, file: &File) -> io::Result<bool> {
        let config = self.manifest.config;
        let stride = stride(config);
        let slots = file.metadata()?.len() / stride;
        let mut buf = [0; HEADER];
        let mut restored = BTreeSet::new();
        let mut next = 0;
        let mut torn = false;
        for slot in 0..slots {
            read_exact(file, slot * stride + u64::from(self.unit()), &mut buf)?;
            if buf.iter().all(|&b| b == 0) {
                continue;
            }
            let (body, crc) = buf.split_at(buf.len() - 4);
            if crc32fast::hash(body).to_le_bytes() != crc {
                if slot != next || torn {
                    return Err(corrupt("invalid WAL undo suffix"));
                }
                torn = true;
                continue;
            }
            let store_id = u128::from_le_bytes(body[..16].try_into().unwrap());
            let version = u64::from_le_bytes(body[16..24].try_into().unwrap());
            let index = u64::from_le_bytes(body[24..32].try_into().unwrap());
            let lsn = u64::from_le_bytes(body[32..40].try_into().unwrap());
            let mask = u32::from_le_bytes(body[40..44].try_into().unwrap());
            if store_id != config.store_id
                || index != slot
                || version == 0
                || version > self.manifest.snapshot.id
                || !lsn.is_multiple_of(self.unit().into())
                || mask >> (BATCH_BYTES / self.unit() + 1) != 0
            {
                return Err(corrupt("invalid WAL undo identity"));
            }
            // Includes stale headers in the middle of a larger new batch.
            if version < self.manifest.snapshot.id {
                continue;
            }
            if slot != next || torn {
                return Err(corrupt("noncontiguous WAL undo batch"));
            }
            next += u64::from(mask.count_ones().max(1));
            torn = next > slots || !self.restore_batch(file, slot, lsn, mask, &mut restored)?;
        }
        Ok(torn || next != 0)
    }

    // A valid header may reach disk before some of its preimages. Validate
    // the entire batch against the published checksums before replaying it.
    fn restore_batch(
        &self,
        undo: &File,
        slot: u64,
        lsn: u64,
        mask: u32,
        restored: &mut BTreeSet<u64>,
    ) -> io::Result<bool> {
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
            if mask != 0 || offset != 0 || !restored.insert(lsn) {
                return Err(corrupt("invalid WAL creation intent"));
            }
            remove_if_present(&self.path(segno))?;
            return Ok(true);
        }
        let unit = u64::from(self.unit());
        let width = u32::BITS - mask.leading_zeros();
        if mask == 0 || offset + u64::from(width) * unit > self.size() {
            return Err(corrupt("invalid WAL undo range"));
        }
        let image = &self.manifest.segments[self.index(segno)?];
        let mut bytes = vec![0; mask.count_ones() as usize * unit as usize];
        let positions = (0..width)
            .filter(|i| mask & (1 << i) != 0)
            .map(|i| offset + u64::from(i) * unit);
        for (i, (pos, block)) in positions
            .clone()
            .zip(bytes.chunks_exact_mut(unit as usize))
            .enumerate()
        {
            if !restored.insert(segno * self.size() + pos) {
                return Err(corrupt("duplicate WAL undo record"));
            }
            read_exact(
                undo,
                (slot + i as u64) * stride(self.manifest.config),
                block,
            )?;
            if crc32fast::hash(block) != image.checksums[(pos / unit) as usize] {
                return Ok(false);
            }
        }
        let file = self.file(segno)?;
        for (pos, block) in positions.zip(bytes.chunks_exact(unit as usize)) {
            file.write_all_at(block, pos)?;
        }
        file.sync_all()?;
        Ok(true)
    }
}
