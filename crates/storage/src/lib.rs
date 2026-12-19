//! Single-writer WAL storage. LSNs are absolute; all ends are exclusive.
//! A store is private to one cluster and timeline. Dropping it never flushes.

use std::{
    fs::{self, DirBuilder, File, OpenOptions},
    io::{self, ErrorKind, Write},
    os::unix::fs::{DirBuilderExt, FileExt, OpenOptionsExt},
    path::{Path, PathBuf},
};

mod format;
mod recovery;
mod resume;
mod segments;

pub use resume::{Recovery, Stop};
pub use segments::{SegmentSnapshot, SegmentStore};

#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StoreConfig {
    pub store_id: u128,
    pub system_id: u64,
    pub timeline: u32,
    pub segment_size: u32,
    pub block_size: u32,
    pub start_lsn: u64,
    /// Retained byte budget: payload for WalStore, whole files for SegmentStore.
    pub capacity_bytes: u64,
}

impl StoreConfig {
    pub fn validate(self) -> io::Result<()> {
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
    active: Option<File>,
    blocks: Vec<u32>,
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
        let store = Self::acquire(path.as_ref(), config)?;
        init_wal_directory(&store.root, &store.directory)?;
        store.publish()?;
        Ok(store)
    }

    /// Recover the published prefix. A missing or invalid manifest is fatal;
    /// neither the length of the data file nor a staged manifest is authoritative.
    pub fn open(path: impl AsRef<Path>, config: StoreConfig) -> io::Result<Self> {
        config.validate()?;
        let mut store = Self::acquire(path.as_ref(), config)?;
        store.reload()?;
        Ok(store)
    }

    fn reload(&mut self) -> io::Result<()> {
        let manifest = open_file(&self.root.join("manifest"), false)?;
        let (end, expected_crc) = format::read_manifest(&manifest, self.config)?;
        self.active = None;
        self.blocks.clear();
        self.prefix = crc32fast::Hasher::new();
        self.recover(end, expected_crc)?;
        for name in ["manifest.next", "tail.next", "tail", "superseded.next"] {
            remove_if_present(&self.root.join(name))?;
        }
        self.directory.sync_all()?;
        self.written = end;
        self.durable = end;
        Ok(())
    }

    fn acquire(path: &Path, config: StoreConfig) -> io::Result<Self> {
        let (root, directory) = lock_directory(path)?;
        Ok(Self {
            config,
            root,
            directory,
            active: None,
            blocks: Vec::new(),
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

    fn segment_path(&self, lsn: u64) -> PathBuf {
        self.root
            .join("pg_wal")
            .join(format::segment_name(self.config, lsn))
    }

    fn segment(&self, lsn: u64) -> io::Result<File> {
        let file = match open_file(&self.segment_path(lsn), false) {
            Err(e) if e.kind() == ErrorKind::NotFound => {
                return Err(format::corrupt("missing required WAL segment"));
            }
            result => result?,
        };
        if file.metadata()?.len() != u64::from(self.config.segment_size) {
            return Err(format::corrupt("wrong WAL segment size"));
        }
        Ok(file)
    }

    fn offset(&self, lsn: u64) -> u64 {
        lsn % u64::from(self.config.segment_size)
    }

    fn unit(&self) -> u64 {
        u64::from(self.config.block_size.max(4096))
    }

    fn index(&mut self, mut lsn: u64, mut bytes: &[u8]) {
        self.prefix.update(bytes);
        while !bytes.is_empty() {
            let offset = lsn % self.unit();
            let len = bytes.len().min((self.unit() - offset) as usize);
            if offset == 0 || lsn == self.config.start_lsn {
                self.blocks.push(0);
            }
            let crc = self.blocks.last_mut().unwrap();
            let mut hasher = crc32fast::Hasher::new_with_initial(*crc);
            hasher.update(&bytes[..len]);
            *crc = hasher.finalize();
            lsn += len as u64;
            bytes = &bytes[len..];
        }
    }

    /// Admission and status checks must fail after an uncertain I/O result.
    pub fn check_live(&self) -> io::Result<()> {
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
        let offset = self.offset(lsn);
        if offset == 0 || lsn == self.config.start_lsn {
            if let Some(previous) = self.active.take() {
                previous.sync_all()?;
            }
            let file = open_file(&self.segment_path(lsn), true)?;
            file.set_len(segment)?;
            self.active = Some(file);
        } else if self.active.is_none() {
            self.active = Some(self.segment(lsn)?);
        }
        let file = self.active.as_ref().unwrap();
        if lsn == self.durable && lsn > self.config.start_lsn && offset != 0 {
            self.protect_tail(file)?;
        }
        file.write_all_at(bytes, offset)?;
        self.index(lsn, bytes);
        self.written += bytes.len() as u64;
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
            self.sync_segments()?;
            self.publish()?;
            // The manifest is already durable. A crash before the unlink
            // persists leaves an older journal, never a rollback request.
            remove_if_present(&self.root.join("tail"))?;
            self.durable = self.written;
            self.fenced = false;
        }
        Ok(self.durable)
    }

    fn sync_segments(&self) -> io::Result<()> {
        if let Some(active) = &self.active {
            active.sync_all()?;
        }
        self.wal_directory()?.sync_all()
    }

    fn stage_manifest(&self, end: u64, crc: u32) -> io::Result<PathBuf> {
        let next = self.root.join("manifest.next");
        let mut file = open_file(&next, true)?;
        file.write_all(&format::manifest(self.config, end, crc))?;
        file.sync_all()?;
        Ok(next)
    }

    fn publish(&self) -> io::Result<()> {
        self.publish_end(self.written, self.prefix.clone().finalize())
    }

    fn publish_end(&self, end: u64, crc: u32) -> io::Result<()> {
        fs::rename(self.stage_manifest(end, crc)?, self.root.join("manifest"))?;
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

        let unit = self.unit();
        let base = self.config.start_lsn;
        let mut buffer = vec![0; unit as usize];
        let mut pos = (lsn - lsn % unit).max(base);
        self.fenced = true;
        while pos < end {
            let file = self.segment(pos)?;
            loop {
                let len = (unit - pos % unit).min(self.written - pos);
                let block = &mut buffer[..len as usize];
                format::read_exact(&file, self.offset(pos), block)?;
                let index = (pos / unit - base / unit) as usize;
                if crc32fast::hash(block) != self.blocks[index] {
                    return Err(format::corrupt("WAL block checksum mismatch"));
                }
                let from = pos.max(lsn);
                let to = (pos + len).min(end);
                out[(from - lsn) as usize..(to - lsn) as usize]
                    .copy_from_slice(&block[(from - pos) as usize..(to - pos) as usize]);
                pos += len;
                if pos >= end || self.offset(pos) == 0 {
                    break;
                }
            }
        }
        self.fenced = false;
        Ok(())
    }
}

fn lock_directory(path: &Path) -> io::Result<(PathBuf, File)> {
    let root = path.canonicalize()?;
    let directory = File::open(&root)?;
    directory.try_lock()?;
    Ok((root, directory))
}

fn init_wal_directory(root: &Path, directory: &File) -> io::Result<()> {
    DirBuilder::new().mode(0o700).create(root.join("pg_wal"))?;
    File::open(root.parent().expect("new directory has a parent"))?.sync_all()?;
    directory.sync_all()
}

fn open_directory(path: &Path) -> io::Result<File> {
    OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW)
        .open(path)
}

fn remove_if_present(path: &Path) -> io::Result<()> {
    match fs::remove_file(path) {
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(()),
        result => result,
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
mod crash_tests;
