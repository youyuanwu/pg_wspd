use std::{
    fs::{self, File, OpenOptions},
    io::{self, ErrorKind, Read, Write},
    os::unix::fs::OpenOptionsExt,
    path::Path,
};

use iceoryx2::prelude::ZeroCopySend;
use serde::{Deserialize, Serialize, de::DeserializeOwned};

use super::Identity;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Stage {
    pub identity: Identity,
    pub device: u64,
    pub inode: u64,
    pub token: u128,
    pub checkpoint: u64,
    pub end: u64,
    pub checksum: u32,
}

impl Stage {
    pub fn start(&self) -> u64 {
        let size = u64::from(self.identity.segment_size);
        self.checkpoint - self.checkpoint % size
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum StageMode {
    Create,
    Continue,
    Verify,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, ZeroCopySend)]
#[repr(C)]
pub struct Grant {
    pub store_id: u128,
    pub transition: u128,
    pub generation: u64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Binding {
    pub stage: Stage,
    pub transition: u128,
}

impl Binding {
    pub const PENDING: &str = "pg_wspd.binding.pending";
    pub const COMPLETED: &str = "pg_wspd.binding";

    pub fn grant(&self) -> Grant {
        Grant {
            store_id: self.stage.identity.store_id,
            transition: self.transition,
            generation: self.stage.identity.generation,
        }
    }

    pub fn load(path: &Path) -> io::Result<Option<Self>> {
        let binding: Option<Self> = load_record(path)?;
        if let Some(binding) = binding {
            binding.validate(false)?;
        }
        Ok(binding)
    }

    pub(super) fn validate(&self, create: bool) -> io::Result<()> {
        let stage = self.stage;
        let id = stage.identity;
        if (create && (id.store_id != 0 || id.generation != 0 || self.transition != 0))
            || (!create && (id.generation == 0 || self.transition == 0 || id.store_id == 0))
            || !id.valid_primary()
            || stage.checkpoint < u64::from(id.segment_size)
            || stage.end <= stage.checkpoint
            || stage.end - stage.checkpoint > u64::from(id.block_size)
            || stage.token == 0
        {
            return Err(io::Error::new(
                ErrorKind::InvalidData,
                "invalid WAL binding",
            ));
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Start {
    pub binding: Binding,
    pub mode: StageMode,
    pub pid: u32,
    pub reset: bool,
}

impl Start {
    pub(super) fn decode(bytes: &[u8]) -> io::Result<Self> {
        let start: Self = serde_json::from_slice(bytes)?;
        start.binding.validate(start.mode == StageMode::Create)?;
        Ok(start)
    }
}

/// The caller holds the data-directory or target lock. Never rely on a
/// temporary file for recovery, including after a failed directory sync.
pub fn publish_record(path: &Path, value: &impl Serialize) -> io::Result<()> {
    let mut bytes = serde_json::to_vec(value)?;
    bytes.extend_from_slice(&crc32fast::hash(&bytes).to_le_bytes());
    publish_bytes(path, &bytes)
}

pub(super) fn publish_bytes(path: &Path, bytes: &[u8]) -> io::Result<()> {
    let next = path.with_added_extension("next");
    match fs::remove_file(&next) {
        Err(e) if e.kind() == ErrorKind::NotFound => (),
        result => result?,
    }
    let mut file = OpenOptions::new()
        .create_new(true)
        .write(true)
        .mode(0o600)
        .open(&next)?;
    file.write_all(bytes)?;
    file.sync_all()?;
    fs::rename(next, path)?;
    File::open(path.parent().expect("record has a directory"))?.sync_all()
}

pub fn load_record<T: DeserializeOwned>(path: &Path) -> io::Result<Option<T>> {
    let Some(bytes) = load_bytes(path, 4096)? else {
        return Ok(None);
    };
    let (payload, crc) = bytes.split_at(bytes.len() - 4);
    if crc32fast::hash(payload).to_le_bytes() != crc {
        return Err(io::Error::new(
            ErrorKind::InvalidData,
            "WAL metadata checksum mismatch",
        ));
    }
    Ok(Some(serde_json::from_slice(payload)?))
}

pub(super) fn load_bytes(path: &Path, limit: u64) -> io::Result<Option<Vec<u8>>> {
    let file = match File::options()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)
    {
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(None),
        other => other?,
    };
    let meta = file.metadata()?;
    if !meta.is_file() || !(5..=limit).contains(&meta.len()) {
        return Err(io::Error::new(
            ErrorKind::InvalidData,
            "invalid WAL metadata file",
        ));
    }
    let mut bytes = vec![0; meta.len() as usize];
    (&file).read_exact(&mut bytes)?;
    Ok(Some(bytes))
}
