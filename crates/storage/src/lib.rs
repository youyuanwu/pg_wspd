//! Single-writer WAL storage. LSNs are absolute; all ends are exclusive.
//! A store is private to one cluster and timeline. Dropping it never flushes.

use std::{
    fs::{self, DirBuilder, File, OpenOptions},
    io::{self, ErrorKind, Write},
    os::unix::fs::{DirBuilderExt, OpenOptionsExt},
    path::{Path, PathBuf},
};

mod format;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct StoreConfig {
    pub store_id: u64,
    pub system_id: u64,
    pub timeline: u32,
    pub segment_size: u32,
    pub block_size: u32,
    pub start_lsn: u64,
    /// Maximum retained WAL payload, excluding physical framing and metadata.
    pub capacity_bytes: u64,
}

impl StoreConfig {
    fn validate(self) -> io::Result<()> {
        if self.store_id == 0 || self.system_id == 0 || self.timeline == 0 {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                "invalid WAL identity",
            ));
        }
        if !self.segment_size.is_power_of_two()
            || !(1 << 20..=1 << 30).contains(&self.segment_size)
            || !self.block_size.is_power_of_two()
            || !(1024..=65536).contains(&self.block_size)
        {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                "invalid WAL geometry",
            ));
        }
        if self.capacity_bytes == 0 || self.start_lsn.checked_add(self.capacity_bytes).is_none() {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                "invalid WAL capacity",
            ));
        }
        Ok(())
    }
}

pub struct WalStore {
    config: StoreConfig,
    root: PathBuf,
    directory: File,
    data: File,
    frames: Vec<format::Frame>,
    prefix: crc32fast::Hasher,
    written: u64,
    durable: u64,
    fenced: bool,
}

impl WalStore {
    /// Initialize a new private directory. Never reuse an existing store.
    pub fn create(path: impl AsRef<Path>, config: StoreConfig) -> io::Result<Self> {
        config.validate()?;
        DirBuilder::new().mode(0o700).create(path.as_ref())?;
        let store = Self::acquire(path.as_ref(), config, true)?;
        File::open(store.root.parent().expect("new directory has a parent"))?.sync_all()?;
        store.data.sync_all()?;
        store.directory.sync_all()?;
        store.publish()?;
        Ok(store)
    }

    /// Recover the published prefix. A missing or invalid manifest is fatal;
    /// neither the length of the data file nor a staged manifest is authoritative.
    pub fn open(path: impl AsRef<Path>, config: StoreConfig) -> io::Result<Self> {
        config.validate()?;
        let mut store = Self::acquire(path.as_ref(), config, false)?;
        let manifest = open_file(&store.root.join("manifest"), false)?;
        let (end, expected_crc) = format::read_manifest(&manifest, config)?;
        let mut buffer = vec![0; format::MAX_PAYLOAD];
        while store.written < end {
            let frame = format::Frame::load(
                &store.data,
                store.next_offset(),
                store.written,
                end,
                config,
                &mut buffer,
            )?;
            store.written = frame.end();
            store.index_frame(frame);
        }
        if store.prefix.clone().finalize() != expected_crc {
            return Err(io::Error::new(
                ErrorKind::InvalidData,
                "WAL prefix does not match manifest",
            ));
        }
        // A crash before rename may leave the next manifest behind.
        match fs::remove_file(store.root.join("manifest.next")) {
            Ok(()) => (),
            Err(e) if e.kind() == ErrorKind::NotFound => (),
            Err(e) => return Err(e),
        }
        store.directory.sync_all()?;
        store.durable = end;
        Ok(store)
    }

    fn acquire(path: &Path, config: StoreConfig, create: bool) -> io::Result<Self> {
        let root = path.canonicalize()?;
        let directory = File::open(&root)?;
        directory.try_lock()?;
        let data = open_file(&root.join("wal"), create)?;
        Ok(Self {
            config,
            root,
            directory,
            data,
            frames: Vec::new(),
            prefix: crc32fast::Hasher::new(),
            written: config.start_lsn,
            durable: config.start_lsn,
            fenced: false,
        })
    }

    pub fn written_end(&self) -> u64 {
        self.written
    }

    pub fn durable_end(&self) -> u64 {
        self.durable
    }

    fn next_offset(&self) -> u64 {
        self.frames.last().map_or(0, format::Frame::next_offset)
    }

    fn index_frame(&mut self, frame: format::Frame) {
        self.prefix.update(&frame.crc.to_le_bytes());
        self.frames.push(frame);
    }

    fn check_live(&self) -> io::Result<()> {
        if self.fenced {
            return Err(io::Error::other("WAL store fenced; reopen to recover"));
        }
        Ok(())
    }

    /// Accept the next nonempty range in one segment. The caller may release
    /// its buffer on success. An uncertain I/O result requires reopening.
    pub fn write(&mut self, lsn: u64, bytes: &[u8]) -> io::Result<()> {
        self.check_live()?;
        let segment = u64::from(self.config.segment_size);
        if lsn != self.written || bytes.is_empty() || bytes.len() as u64 > segment - lsn % segment {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                "expected contiguous, segment-local WAL",
            ));
        }
        if bytes.len() as u64 > self.config.capacity_bytes - (lsn - self.config.start_lsn) {
            return Err(io::Error::new(
                ErrorKind::StorageFull,
                "WAL capacity exhausted",
            ));
        }

        self.fenced = true;
        let mut next = lsn;
        for chunk in bytes.chunks(format::MAX_PAYLOAD) {
            let frame =
                format::Frame::append(&self.data, self.next_offset(), next, self.config, chunk)?;
            next = frame.end();
            self.index_frame(frame);
        }
        self.written = next;
        self.fenced = false;
        Ok(())
    }

    /// Make at least `through` durable. A new barrier publishes all accepted
    /// writes, including those submitted by other clients of the same owner.
    pub fn flush(&mut self, through: u64) -> io::Result<u64> {
        self.check_live()?;
        if !(self.config.start_lsn..=self.written).contains(&through) {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                "flush outside written WAL",
            ));
        }
        if through > self.durable {
            self.fenced = true;
            self.data.sync_all()?;
            self.publish()?;
            self.durable = self.written;
            self.fenced = false;
        }
        Ok(self.durable)
    }

    fn stage_manifest(&self) -> io::Result<PathBuf> {
        let next = self.root.join("manifest.next");
        let mut file = open_file(&next, true)?;
        file.write_all(&format::manifest(
            self.config,
            self.written,
            self.prefix.clone().finalize(),
        ))?;
        file.sync_all()?;
        Ok(next)
    }

    fn publish(&self) -> io::Result<()> {
        fs::rename(self.stage_manifest()?, self.root.join("manifest"))?;
        self.directory.sync_all()
    }

    /// Read exactly from the live written range. On recovery only durable
    /// bytes are visible. UnexpectedEof is reserved for the known tail.
    pub fn read(&mut self, lsn: u64, out: &mut [u8]) -> io::Result<()> {
        self.check_live()?;
        if lsn < self.config.start_lsn {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                "read before retained WAL",
            ));
        }
        let end = lsn
            .checked_add(out.len() as u64)
            .ok_or_else(|| io::Error::new(ErrorKind::InvalidInput, "WAL read overflow"))?;
        if end > self.written {
            return Err(io::Error::new(
                ErrorKind::UnexpectedEof,
                "read past written WAL",
            ));
        }
        if out.is_empty() {
            return Ok(());
        }

        let first = self.frames.partition_point(|frame| frame.end() <= lsn);
        let mut buffer = vec![0; format::MAX_PAYLOAD];
        self.fenced = true;
        for frame in &self.frames[first..] {
            if frame.start >= end {
                break;
            }
            let bytes = frame.read(&self.data, self.config, &mut buffer)?;
            let from = frame.start.max(lsn);
            let to = frame.end().min(end);
            out[(from - lsn) as usize..(to - lsn) as usize].copy_from_slice(
                &bytes[(from - frame.start) as usize..(to - frame.start) as usize],
            );
        }
        self.fenced = false;
        Ok(())
    }
}

fn open_file(path: &Path, create: bool) -> io::Result<File> {
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create_new(create)
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)?;
    if !file.metadata()?.is_file() {
        return Err(io::Error::new(
            ErrorKind::InvalidData,
            "expected regular WAL store file",
        ));
    }
    Ok(file)
}

#[cfg(test)]
mod tests;
