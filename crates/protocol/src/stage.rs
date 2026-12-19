use std::{
    fs::{File, OpenOptions},
    io::{self, ErrorKind, Read, Write},
    os::unix::fs::OpenOptionsExt,
    path::Path,
};

use super::Identity;

/// Generation zero is reserved for an inactive snapshot, never a writer lease.
#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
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

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StageMode {
    Create = 0,
    Continue = 1,
    Verify = 2,
}

impl Stage {
    pub fn start(&self) -> u64 {
        let size = u64::from(self.identity.segment_size);
        self.checkpoint - self.checkpoint % size
    }

    pub(super) fn decode(bytes: &[u8]) -> io::Result<Self> {
        let stage: Self = serde_json::from_slice(bytes)?;
        let id = stage.identity;
        if id.generation != 0
            || id.store_id == 0
            || id.system_id == 0
            || id.timeline != 1
            || id.segment_size == 0
            || stage.checkpoint < u64::from(id.segment_size)
            || stage.end <= stage.checkpoint
            || stage.end - stage.checkpoint > u64::from(id.block_size)
            || stage.token == 0
        {
            return Err(io::Error::new(
                ErrorKind::InvalidData,
                "invalid WAL staging metadata",
            ));
        }
        Ok(stage)
    }

    pub fn load(path: &Path) -> io::Result<Option<Self>> {
        let file = match File::options()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .open(path)
        {
            Err(e) if e.kind() == ErrorKind::NotFound => return Ok(None),
            other => other?,
        };
        let meta = file.metadata()?;
        if !meta.is_file() || meta.len() > 1024 {
            return Err(io::Error::new(
                ErrorKind::InvalidData,
                "invalid WAL staging file",
            ));
        }
        let mut bytes = Vec::new();
        file.take(1025).read_to_end(&mut bytes)?;
        Self::decode(&bytes).map(Some)
    }

    /// Never replace an existing claim. An incomplete claim fails closed.
    pub fn save(&self, path: &Path) -> io::Result<()> {
        let mut file = OpenOptions::new()
            .create_new(true)
            .write(true)
            .mode(0o600)
            .open(path)?;
        file.write_all(&serde_json::to_vec(self)?)?;
        file.sync_all()?;
        File::open(path.parent().expect("staging file has a directory"))?.sync_all()
    }
}
