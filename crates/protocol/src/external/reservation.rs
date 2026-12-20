//! Postmaster conversion records. Only an Active binding grants recovery.

use std::os::unix::fs::MetadataExt;

use super::*;
use crate::stage::{load_bytes, publish_bytes};

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Pending {
    pub checkpoint: u64,
    pub end: u64,
    pub checksum: u32,
    pub inventory_crc: u32,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NativeSegment {
    pub start: u64,
    pub device: u64,
    pub inode: u64,
    pub size: u64,
    pub checksum: u32,
}

#[derive(Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Inventory {
    pub control_crc: u32,
    pub files: Vec<NativeSegment>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u32)]
pub enum Conversion {
    Pending = 1,
    Verified,
    Retiring,
    Active,
}

#[derive(Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
struct Retirement {
    store_id: u128,
    conversion_id: u128,
    source: Pending,
}

impl Inventory {
    const LIMIT: u64 = 16 << 20;

    fn bytes(&self) -> io::Result<Vec<u8>> {
        let bytes = serde_json::to_vec(self)?;
        if self.files.is_empty() || bytes.len() as u64 > Self::LIMIT {
            return Err(invalid("empty or oversized native WAL inventory"));
        }
        Ok(bytes)
    }

    pub fn checksum(&self) -> io::Result<u32> {
        Ok(crc32fast::hash(&self.bytes()?))
    }
}

impl Binding {
    pub const GUARD: &str = "global/pg_wal.guard";
    pub const LOCAL: &str = "global/pg_wal.binding";
    pub const INVENTORY: &str = "global/pg_wal.inventory";
    pub const RETIRED: &str = "global/pg_wal.retired";

    pub fn import_bytes(&self) -> io::Result<u64> {
        self.validate()?;
        let source = self
            .pending
            .ok_or_else(|| invalid("missing WAL import evidence"))?;
        Ok(source
            .end
            .next_multiple_of(self.identity.segment_size.into())
            - self.start_lsn)
    }

    pub fn check_import(&self, snapshot: Snapshot) -> io::Result<()> {
        self.validate()?;
        let source = self
            .pending
            .ok_or_else(|| invalid("missing WAL import evidence"))?;
        let size = u64::from(self.identity.segment_size);
        let first = self.start_lsn / size;
        if snapshot.first_segno != first
            || !(snapshot.id == 1 && snapshot.next_segno == first && snapshot.through == 0
                || snapshot.id == 2
                    && snapshot.next_segno == source.end.div_ceil(size)
                    && snapshot.through == source.end)
        {
            return Err(invalid("unexpected WAL import snapshot"));
        }
        Ok(())
    }

    // Match PG19 WalStorageGuard in native byte order.
    fn guard(&self, phase: Conversion) -> Vec<u8> {
        let id = self.identity;
        let store = if phase == Conversion::Pending {
            0
        } else {
            id.store_id
        };
        let mut bytes = b"PGWALG01".to_vec();
        bytes.extend_from_slice(&id.system_id.to_ne_bytes());
        bytes.extend_from_slice(&self.conversion_id.to_ne_bytes());
        bytes.extend_from_slice(&store.to_ne_bytes());
        for value in [1, phase as u32, id.segment_size, id.block_size, id.timeline] {
            bytes.extend_from_slice(&value.to_ne_bytes());
        }
        bytes.extend_from_slice(&crc32c::crc32c(&bytes).to_ne_bytes());
        bytes
    }

    pub fn phase(&self, data: &Path) -> io::Result<Conversion> {
        let guard = load_bytes(&data.join(Self::GUARD), 72)?
            .ok_or_else(|| invalid("missing external WAL guard"))?;
        for phase in [
            Conversion::Pending,
            Conversion::Verified,
            Conversion::Retiring,
            Conversion::Active,
        ] {
            if (phase == Conversion::Pending || self.identity.store_id != 0)
                && guard == self.guard(phase)
            {
                return Ok(phase);
            }
        }
        Err(invalid(
            "external WAL reservation does not match guard or PGDATA",
        ))
    }

    fn retirement(&self) -> io::Result<Retirement> {
        Ok(Retirement {
            store_id: self.identity.store_id,
            conversion_id: self.conversion_id,
            source: self
                .pending
                .ok_or_else(|| invalid("missing import evidence"))?,
        })
    }

    pub fn retired(&self, data: &Path) -> io::Result<bool> {
        match load_record::<Retirement>(&data.join(Self::RETIRED))? {
            None => Ok(false),
            Some(record) if record == self.retirement()? => Ok(true),
            Some(_) => Err(invalid("mismatched native WAL retirement receipt")),
        }
    }

    pub fn require_empty(data: &Path) -> io::Result<()> {
        let wal = data.join("pg_wal");
        if !fs::symlink_metadata(&wal)?.is_dir()
            || !fs::symlink_metadata(wal.join("archive_status"))?.is_dir()
            || !fs::symlink_metadata(wal.join("summaries"))?.is_dir()
        {
            return Err(invalid("invalid local WAL directory layout"));
        }
        for entry in fs::read_dir(wal)? {
            if !matches!(
                entry?.file_name().to_str(),
                Some("archive_status" | "summaries")
            ) {
                return Err(invalid("unexpected local WAL file after retirement"));
            }
        }
        Ok(())
    }

    pub fn inventory(&self, data: &Path) -> io::Result<Inventory> {
        let bytes = load_bytes(&data.join(Self::INVENTORY), Inventory::LIMIT)?
            .ok_or_else(|| invalid("missing native WAL inventory"))?;
        if self
            .pending
            .is_none_or(|p| p.inventory_crc != crc32fast::hash(&bytes))
        {
            return Err(invalid("native WAL inventory checksum mismatch"));
        }
        Ok(serde_json::from_slice(&bytes)?)
    }

    pub fn load_import(data: &Path) -> io::Result<Option<Self>> {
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
        let binding = load_record::<Self>(&data.join(Self::LOCAL))?;
        if binding.is_none()
            && load_bytes(&data.join(Self::GUARD), 72)?.is_none()
            && load_bytes(&data.join(Self::INVENTORY), Inventory::LIMIT)?.is_none()
            && load_bytes(&data.join(Self::RETIRED), 4096)?.is_none()
        {
            return Ok(None);
        }
        let binding = binding.ok_or_else(|| invalid("missing external WAL binding"))?;
        binding.validate()?;
        let dir = fs::metadata(data)?;
        if binding.pending.is_none() || (binding.device, binding.inode) != (dir.dev(), dir.ino()) {
            return Err(invalid(
                "external WAL reservation does not match guard or PGDATA",
            ));
        }
        match (binding.phase(data)?, binding.retired(data)?) {
            (Conversion::Pending | Conversion::Verified | Conversion::Retiring, false) => {}
            (Conversion::Retiring | Conversion::Active, true) => Self::require_empty(data)?,
            _ => return Err(invalid("inconsistent native WAL retirement state")),
        }
        binding.inventory(data)?;
        Ok(Some(binding))
    }

    pub(super) fn publish_intent(&self, inventory: &Inventory) -> io::Result<()> {
        let bytes = inventory.bytes()?;
        if self
            .pending
            .is_none_or(|p| p.inventory_crc != crc32fast::hash(&bytes))
        {
            return Err(invalid("invalid native WAL inventory"));
        }
        publish_bytes(Path::new(Self::GUARD), &self.guard(Conversion::Pending))?;
        publish_bytes(Path::new(Self::INVENTORY), &bytes)?;
        publish_record(Path::new(Self::LOCAL), self)
    }

    fn require_current(&self) -> io::Result<Conversion> {
        let data = Path::new(".");
        if Self::load_import(data)? != Some(*self) {
            return Err(invalid("external WAL binding changed during conversion"));
        }
        self.phase(data)
    }

    pub(super) fn publish_verified(&self) -> io::Result<()> {
        match self.require_current()? {
            Conversion::Pending => {
                publish_bytes(Path::new(Self::GUARD), &self.guard(Conversion::Verified))
            }
            Conversion::Verified | Conversion::Retiring => Ok(()),
            Conversion::Active => Err(invalid("cannot reimport active external WAL")),
        }
    }

    pub fn begin_retirement(&self) -> io::Result<()> {
        match self.require_current()? {
            Conversion::Verified => {
                publish_bytes(Path::new(Self::GUARD), &self.guard(Conversion::Retiring))
            }
            // Stabilize a rename observed after the prior postmaster died.
            Conversion::Retiring => fs::File::open("global")?.sync_all(),
            _ => Err(invalid("native WAL retirement requires a verified import")),
        }
    }

    pub fn finish_retirement(&self) -> io::Result<()> {
        if self.require_current()? != Conversion::Retiring {
            return Err(invalid("missing native WAL retirement intent"));
        }
        Self::require_empty(Path::new("."))?;
        fs::File::open("pg_wal")?.sync_all()?;
        publish_record(Path::new(Self::RETIRED), &self.retirement()?)
    }

    pub(super) fn publish_active(&self) -> io::Result<()> {
        if self.require_current()? != Conversion::Retiring || !self.retired(Path::new("."))? {
            return Err(invalid(
                "cannot activate before durable native WAL retirement",
            ));
        }
        publish_bytes(Path::new(Self::GUARD), &self.guard(Conversion::Active))
    }
}
