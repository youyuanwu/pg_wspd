//! Pending conversion is a reservation only, never a recovery handoff.

use std::os::unix::fs::MetadataExt;

use super::*;
use crate::stage::{load_bytes, publish_bytes};

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Pending {
    pub checkpoint: u64,
    pub end: u64,
    pub checksum: u32,
}

impl Binding {
    pub const GUARD: &str = "global/pg_wal.guard";
    pub const LOCAL: &str = "global/pg_wal.binding";

    // Match PG19 WalStorageGuard in native byte order. Pending permits an
    // unassigned store ID: keep the guard stable across generation changes.
    fn pending_guard(&self) -> Vec<u8> {
        let id = self.identity;
        let mut bytes = b"PGWALG01".to_vec();
        bytes.extend_from_slice(&id.system_id.to_ne_bytes());
        bytes.extend_from_slice(&self.conversion_id.to_ne_bytes());
        bytes.extend_from_slice(&0u128.to_ne_bytes());
        for value in [1, 1, id.segment_size, id.block_size, id.timeline] {
            bytes.extend_from_slice(&value.to_ne_bytes());
        }
        bytes.extend_from_slice(&crc32c::crc32c(&bytes).to_ne_bytes());
        bytes
    }

    pub fn load_pending(data: &Path) -> io::Result<Option<Self>> {
        for name in [
            crate::Binding::PENDING,
            crate::Binding::COMPLETED,
            "pg_wspd.stage",
            "pg_wspd.stage.pending",
            Self::FILE,
        ] {
            match fs::symlink_metadata(data.join(name)) {
                Err(e) if e.kind() == io::ErrorKind::NotFound => (),
                Err(e) => return Err(e),
                Ok(_) => {
                    return Err(invalid(
                        "cannot recover a staged cluster or standalone coordinator as external WAL",
                    ));
                }
            }
        }
        let guard = load_bytes(&data.join(Self::GUARD))?;
        let binding = load_record::<Self>(&data.join(Self::LOCAL))?;
        if guard.is_none() && binding.is_none() {
            return Ok(None);
        }
        let binding = binding.ok_or_else(|| invalid("missing external WAL binding"))?;
        binding.validate()?;
        let dir = fs::metadata(data)?;
        if binding.pending.is_none()
            || (binding.device, binding.inode) != (dir.dev(), dir.ino())
            || guard != Some(binding.pending_guard())
        {
            return Err(invalid(
                "external WAL reservation does not match guard or PGDATA",
            ));
        }
        Ok(Some(binding))
    }

    pub(super) fn publish_intent(&self) -> io::Result<()> {
        publish_bytes(Path::new(Self::GUARD), &self.pending_guard())?;
        publish_record(Path::new(Self::LOCAL), self)
    }
}
