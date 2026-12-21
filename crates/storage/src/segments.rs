//! Offset-addressed raw WAL files. The caller owns generation admission and
//! record interpretation; the store owns image integrity and barrier ordering.

use std::{
    collections::{BTreeSet, VecDeque},
    fs::{self, DirBuilder, File},
    io::{self, ErrorKind},
    ops::Range,
    os::{
        fd::AsRawFd,
        unix::fs::{DirBuilderExt, FileExt, MetadataExt},
    },
    path::{Path, PathBuf},
};

use serde::{Deserialize, Serialize};

use super::{
    StoreConfig,
    format::{corrupt, read_exact, segment_name},
    init_wal_directory, lock_directory, open_directory, open_file,
};

macro_rules! wal_io {
    ($name:literal, $operation:expr) => {{
        #[cfg(feature = "telemetry")]
        let _span = tracing::info_span!($name).entered();
        $operation
    }};
}

#[cfg(test)]
mod crash_tests;
mod journal;
mod undo;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SegmentSnapshot {
    pub id: u64,
    pub first_segno: u64,
    pub next_segno: u64,
    /// Last requested barrier, not the file size or the next insertion LSN.
    pub through: Option<u64>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Manifest {
    config: StoreConfig,
    undo_device: u64,
    undo_inode: u64,
    snapshot: SegmentSnapshot,
    segments: VecDeque<Image>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Image {
    device: u64,
    inode: u64,
    checksums: Vec<u32>,
    written: Vec<Range<u32>>,
}

impl Image {
    // Mark supplied bytes (including literal zeros) as written, but return
    // the explicitly cleared page suffix to initialized, unwritten space.
    fn replace(&mut self, start: u32, end: u32, clear_end: u32) {
        let first = self.written.partition_point(|r| r.end < start);
        let after = self.written.partition_point(|r| r.start <= clear_end);
        let mut data = start..end;
        let mut tail = None;
        if first < after {
            data.start = data.start.min(self.written[first].start);
            let last = self.written[after - 1].end;
            if end == clear_end {
                data.end = data.end.max(last);
            } else if last > clear_end {
                tail = Some(clear_end..last);
            }
        }
        let data = (!data.is_empty()).then_some(data);
        self.written
            .splice(first..after, data.into_iter().chain(tail));
    }
}

pub struct SegmentStore {
    root: PathBuf,
    directory: File,
    manifest: Manifest,
    dirty: BTreeSet<u64>,
    undo_slots: u64,
    protect_before: Option<u64>,
    write_end: u64,
    fenced: bool,
}

fn invalid(message: &'static str) -> io::Error {
    io::Error::new(ErrorKind::InvalidInput, message)
}

fn reserve(file: &File, offset: u64, length: u64) -> io::Result<()> {
    let offset = i64::try_from(offset).map_err(|_| corrupt("WAL file offset overflow"))?;
    let length = i64::try_from(length).map_err(|_| corrupt("WAL file length overflow"))?;
    // posix_fallocate returns the error number directly, not through errno.
    let error = unsafe { libc::posix_fallocate(file.as_raw_fd(), offset, length) };
    if error != 0 {
        return Err(io::Error::from_raw_os_error(error));
    }
    Ok(())
}

fn sync_file(file: &File, new_or_extended: bool) -> io::Result<()> {
    // fdatasync includes the extent mappings needed to read newly written
    // sparse blocks. Existing images do not depend on inode timestamps.
    wal_io!(
        "file.sync",
        if new_or_extended {
            file.sync_all()
        } else {
            file.sync_data()
        }
    )
}

impl SegmentStore {
    fn validate(config: StoreConfig) -> io::Result<()> {
        config.validate()?;
        let size = u64::from(config.segment_size);
        if !config.start_lsn.is_multiple_of(size) || config.capacity_bytes < size {
            return Err(invalid(
                "expected segment-aligned start and room for a WAL segment",
            ));
        }
        Ok(())
    }

    /// Initialize a new, empty recovery snapshot. Even the importer must
    /// explicitly acquire write access before allocating the first segment.
    pub fn create(path: impl AsRef<Path>, config: StoreConfig) -> io::Result<Self> {
        Self::validate(config)?;
        DirBuilder::new().mode(0o700).create(path.as_ref())?;
        let (root, directory) = lock_directory(path.as_ref())?;
        let undo = undo::create(&root)?;
        init_wal_directory(&root, &directory)?;
        let first = config.start_lsn / u64::from(config.segment_size);
        let manifest = Manifest {
            config,
            undo_device: undo.dev(),
            undo_inode: undo.ino(),
            snapshot: SegmentSnapshot {
                id: 1,
                first_segno: first,
                next_segno: first,
                through: None,
            },
            segments: VecDeque::new(),
        };
        let store = Self::new(root, directory, manifest);
        store.publish_retention(first)?;
        store.init_manifest()?;
        Ok(store)
    }

    /// Discard uncommitted changes under the directory lock, then pin the
    /// verified, read-only snapshot. No writable state survives reopening.
    pub fn open(path: impl AsRef<Path>, config: StoreConfig) -> io::Result<Self> {
        Self::validate(config)?;
        let (root, directory) = lock_directory(path.as_ref())?;
        let manifest = journal::load_manifest(&root, config)?;
        let mut store = Self::new(root, directory, manifest);
        store.reconcile()?;
        Ok(store)
    }

    /// After the caller has revoked the previous writer, return to recovery
    /// without releasing the target lock. Uncertain I/O still requires reopen.
    pub fn recover(&mut self) -> io::Result<SegmentSnapshot> {
        self.snapshot()?;
        self.fenced = true;
        self.protect_before = None;
        self.dirty.clear();
        self.manifest = journal::load_manifest(&self.root, self.manifest.config)?;
        self.reconcile()?;
        self.fenced = false;
        self.snapshot()
    }

    fn new(root: PathBuf, directory: File, manifest: Manifest) -> Self {
        Self {
            root,
            directory,
            manifest,
            dirty: BTreeSet::new(),
            undo_slots: 0,
            protect_before: None,
            write_end: 0,
            fenced: false,
        }
    }

    fn size(&self) -> u64 {
        u64::from(self.manifest.config.segment_size)
    }

    fn unit(&self) -> u32 {
        self.manifest.config.block_size.max(4096)
    }

    fn path(&self, segno: u64) -> PathBuf {
        self.root
            .join("pg_wal")
            .join(segment_name(self.manifest.config, segno * self.size()))
    }

    fn index(&self, segno: u64) -> io::Result<usize> {
        segno
            .checked_sub(self.manifest.snapshot.first_segno)
            .and_then(|n| usize::try_from(n).ok())
            .filter(|&n| n <= self.manifest.segments.len())
            .ok_or_else(|| invalid("WAL segment outside retained inventory"))
    }

    fn file(&self, segno: u64) -> io::Result<File> {
        let image = self
            .manifest
            .segments
            .get(self.index(segno)?)
            .ok_or_else(|| corrupt("missing WAL segment metadata"))?;
        let file = open_file(&self.path(segno), false).map_err(|e| {
            if e.kind() == ErrorKind::NotFound {
                corrupt("missing required WAL segment")
            } else {
                e
            }
        })?;
        let meta = file.metadata()?;
        if meta.len() != self.size() || (meta.dev(), meta.ino()) != (image.device, image.inode) {
            return Err(corrupt("WAL segment size or identity changed"));
        }
        Ok(file)
    }

    #[cfg_attr(
        feature = "telemetry",
        tracing::instrument(name = "wal.read_block", skip_all)
    )]
    fn block(&self, file: &File, index: usize, offset: u32, buf: &mut [u8]) -> io::Result<()> {
        read_exact(file, offset.into(), buf)?;
        let image = &self.manifest.segments[index];
        if crc32fast::hash(buf) != image.checksums[(offset / self.unit()) as usize] {
            return Err(corrupt("WAL block checksum mismatch"));
        }
        Ok(())
    }

    pub fn snapshot(&self) -> io::Result<SegmentSnapshot> {
        if self.fenced {
            return Err(io::Error::other(
                "WAL segment store fenced; reopen to recover",
            ));
        }
        Ok(self.manifest.snapshot)
    }

    /// One handoff per open. PostgreSQL, not the barrier receipt, chooses I.
    pub fn resume(&mut self, snapshot_id: u64, protect_before: u64) -> io::Result<()> {
        let snapshot = self.snapshot()?;
        if self.protect_before.is_some()
            || snapshot.id != snapshot_id
            || !(snapshot.first_segno * self.size()..=snapshot.next_segno * self.size())
                .contains(&protect_before)
        {
            return Err(invalid("invalid WAL snapshot or protection boundary"));
        }
        self.protect_before = Some(protect_before);
        self.write_end = protect_before;
        Ok(())
    }

    fn writable(&self) -> io::Result<u64> {
        self.snapshot()?;
        self.protect_before
            .ok_or_else(|| io::Error::new(ErrorKind::PermissionDenied, "read-only WAL snapshot"))
    }

    fn end(&self, offset: u32, len: usize) -> io::Result<u32> {
        u32::try_from(len)
            .ok()
            .and_then(|n| offset.checked_add(n))
            .filter(|&end| len != 0 && u64::from(end) <= self.size())
            .ok_or_else(|| invalid("expected a nonempty in-segment WAL range"))
    }

    /// Return written spans clipped to the request, in segment offsets.
    /// NotFound means exactly the next, as yet unallocated, segment.
    pub fn read(&mut self, segno: u64, offset: u32, out: &mut [u8]) -> io::Result<Vec<Range<u32>>> {
        self.snapshot()?;
        let end = self.end(offset, out.len())?;
        let index = self.index(segno)?;
        if index == self.manifest.segments.len() {
            self.fenced = true;
            self.check_unallocated(segno)?;
            self.fenced = false;
            return Err(io::Error::new(
                ErrorKind::NotFound,
                "unallocated WAL segment",
            ));
        }
        self.fenced = true;
        let file = self.file(segno)?;
        let unit = self.unit();
        let mut buf = vec![0; unit as usize];
        for pos in (offset - offset % unit..end).step_by(unit as usize) {
            self.block(&file, index, pos, &mut buf)?;
            let from = offset.max(pos);
            let to = end.min(pos + unit);
            out[(from - offset) as usize..(to - offset) as usize]
                .copy_from_slice(&buf[(from - pos) as usize..(to - pos) as usize]);
        }
        self.fenced = false;
        let spans = &self.manifest.segments[index].written;
        let first = spans.partition_point(|r| r.end <= offset);
        Ok(spans[first..]
            .iter()
            .take_while(|r| r.start < end)
            .map(|r| r.start.max(offset)..r.end.min(end))
            .collect())
    }

    fn check_unallocated(&self, segno: u64) -> io::Result<()> {
        open_directory(&self.root.join("pg_wal")).map_err(|e| {
            if e.kind() == ErrorKind::NotFound {
                corrupt("missing WAL directory")
            } else {
                e
            }
        })?;
        match fs::symlink_metadata(self.path(segno)) {
            Err(e) if e.kind() == ErrorKind::NotFound => Ok(()),
            Err(e) => Err(e),
            Ok(_) => Err(corrupt("unexpected WAL segment outside inventory")),
        }
    }

    fn allocate(&mut self, segno: u64) -> io::Result<File> {
        self.check_unallocated(segno)?;
        self.save_undo(segno * self.size(), 0, &[])?;
        let file = open_file(&self.path(segno), true)?;
        file.set_len(self.size())?;
        let meta = file.metadata()?;
        let zero_crc = crc32fast::hash(&vec![0; self.unit() as usize]);
        self.manifest.segments.push_back(Image {
            device: meta.dev(),
            inode: meta.ino(),
            checksums: vec![zero_crc; (self.manifest.config.segment_size / self.unit()) as usize],
            written: Vec::new(),
        });
        Ok(file)
    }

    /// Replace the stable page image, optionally clearing the rest of its
    /// final WAL page. Never turn protected initialized space into written WAL.
    #[cfg_attr(
        feature = "telemetry",
        tracing::instrument(name = "wal.write", skip_all)
    )]
    pub fn write(
        &mut self,
        segno: u64,
        mut offset: u32,
        mut bytes: &[u8],
        zero_suffix: u32,
    ) -> io::Result<()> {
        let protect = self.writable()?;
        let index = self.index(segno)?;
        let config = self.manifest.config;
        let end = self.end(offset, bytes.len())?;
        if zero_suffix != 0 && zero_suffix != end.next_multiple_of(config.block_size) - end {
            return Err(invalid("invalid WAL page zero suffix"));
        }
        let clear_end = end + zero_suffix;
        if index as u64 >= config.capacity_bytes / self.size() || segno >= u64::MAX / self.size() {
            return Err(io::Error::new(
                ErrorKind::StorageFull,
                "WAL segment capacity exhausted",
            ));
        }
        let base = segno * self.size();
        let protected = protect.saturating_sub(base + u64::from(offset));
        if protected > 0 {
            let len = protected.min(bytes.len() as u64) as usize;
            let mut prefix = vec![0; len];
            self.read(segno, offset, &mut prefix)?;
            if prefix != bytes[..len] || (protected > len as u64 && zero_suffix != 0) {
                return Err(invalid("attempt to change protected WAL"));
            }
            offset += len as u32;
            bytes = &bytes[len..];
            if offset == clear_end {
                return Ok(());
            }
        }

        self.fenced = true;
        let file = if index == self.manifest.segments.len() {
            self.allocate(segno)?
        } else {
            self.file(segno)?
        };
        let unit = self.unit();
        let mut start = offset - offset % unit;
        let limit = clear_end.next_multiple_of(unit);
        // One unaligned 64 KiB request can touch one extra protection unit.
        let mut buf = vec![0; (limit - start).min(undo::BATCH_BYTES + unit) as usize];
        while start < limit {
            let len = buf.len().min((limit - start) as usize);
            let blocks = &mut buf[..len];
            let mut mask = 0;
            for (i, block) in blocks.chunks_exact_mut(unit as usize).enumerate() {
                let pos = start + i as u32 * unit;
                self.block(&file, index, pos, block)?;
                if self.dirty.insert(base + u64::from(pos))
                    && segno < self.manifest.snapshot.next_segno
                {
                    mask |= 1 << i;
                }
            }
            if mask != 0 {
                self.save_undo(base + u64::from(start), mask, blocks)?;
            }
            for (i, block) in blocks.chunks_exact_mut(unit as usize).enumerate() {
                let pos = start + i as u32 * unit;
                let from = offset.max(pos);
                let to = clear_end.min(pos + unit);
                let part = &mut block[(from - pos) as usize..(to - pos) as usize];
                let n = part.len().min(bytes.len());
                part[..n].copy_from_slice(&bytes[..n]);
                bytes = &bytes[n..];
                part[n..].fill(0);
                wal_io!("wal.write_block", file.write_all_at(part, from.into()))?;
                self.manifest.segments[index].checksums[(pos / unit) as usize] =
                    crc32fast::hash(block);
            }
            start += len as u32;
        }
        self.manifest.segments[index].replace(offset, end, clear_end);
        self.write_end = self.write_end.max(base + u64::from(end));
        self.fenced = false;
        Ok(())
    }

    /// Retire exactly the oldest published segment. A busy image defers
    /// cleanup; a failed publication or unlink requires reopening the store.
    pub fn remove(&mut self, segno: u64) -> io::Result<bool> {
        let protect = self.writable()?;
        let snap = self.manifest.snapshot;
        if segno != snap.first_segno || segno + 1 >= snap.next_segno {
            return Err(invalid("expected oldest non-active WAL segment"));
        }
        let end = (segno + 1) * self.size();
        if self.dirty.range(..end).next().is_some() {
            return Ok(false);
        }
        if protect < end || snap.through.is_none_or(|through| through < end) {
            return Err(invalid("cannot retire unprotected WAL"));
        }

        self.fenced = true;
        self.file(segno)?;
        self.publish_retention(segno + 1)?;
        fs::remove_file(self.path(segno))?;
        open_directory(&self.root.join("pg_wal"))?.sync_all()?;
        self.manifest.segments.pop_front();
        self.manifest.snapshot.first_segno += 1;
        self.fenced = false;
        Ok(true)
    }

    /// Publish all dirty images, including rewrites at an unchanged receipt.
    #[cfg_attr(
        feature = "telemetry",
        tracing::instrument(name = "wal.flush", skip_all)
    )]
    pub fn flush(&mut self, through: u64) -> io::Result<SegmentSnapshot> {
        let protect = self.writable()?;
        if self.manifest.segments.is_empty() || !(protect..=self.write_end).contains(&through) {
            return Err(invalid("flush outside current WAL writes"));
        }
        if through > protect {
            let segno = (through - 1) / self.size();
            let offset = ((through - 1) % self.size()) as u32;
            let spans = &self.manifest.segments[self.index(segno)?].written;
            if !spans.iter().any(|span| span.contains(&offset)) {
                return Err(invalid("flush ends in initialized WAL space"));
            }
        }
        if self.dirty.is_empty() && self.manifest.snapshot.through == Some(through) {
            return self.snapshot();
        }
        self.fenced = true;
        self.sync_dirty()?;
        self.advance(through)?;
        self.publish()?;
        // Only the durable manifest makes the previous undo slots reusable.
        self.undo_slots = 0;
        self.dirty.clear();
        self.protect_before = Some(through);
        self.fenced = false;
        self.snapshot()
    }

    #[cfg_attr(
        feature = "telemetry",
        tracing::instrument(name = "wal.sync_dirty", skip_all)
    )]
    fn sync_dirty(&self) -> io::Result<()> {
        let mut buf = vec![0; self.unit() as usize];
        let mut created = false;
        let mut iter = self.dirty.iter().copied().peekable();
        while let Some(&lsn) = iter.peek() {
            let segno = lsn / self.size();
            let index = self.index(segno)?;
            let file = self.file(segno)?;
            while let Some(pos) = iter.next_if(|&pos| pos / self.size() == segno) {
                self.block(&file, index, (pos % self.size()) as u32, &mut buf)?;
            }
            let new_segment = segno >= self.manifest.snapshot.next_segno;
            sync_file(&file, new_segment)?;
            created |= new_segment;
        }
        // Still reject a missing or symlinked directory on every publication.
        // Retirement synchronizes its own unlink before releasing capacity.
        let wal = open_directory(&self.root.join("pg_wal"))?;
        if created {
            wal_io!("directory.sync", wal.sync_all())?;
        }
        Ok(())
    }

    fn advance(&mut self, through: u64) -> io::Result<()> {
        let snapshot = &mut self.manifest.snapshot;
        snapshot.id = snapshot
            .id
            .checked_add(1)
            .ok_or_else(|| corrupt("WAL snapshot ID exhausted"))?;
        snapshot.next_segno = snapshot.first_segno + self.manifest.segments.len() as u64;
        snapshot.through = Some(through);
        Ok(())
    }
}
