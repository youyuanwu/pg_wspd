//! Postmaster-only snapshot staging and test-only import. Native WAL is read-only.

use std::{
    collections::BTreeMap,
    ffi::CStr,
    fs::{self, File},
    io::{self, ErrorKind},
    os::unix::fs::{FileExt, MetadataExt, OpenOptionsExt},
    path::Path,
};

use pg_wspd_protocol::{Binding, Client, Identity, MAX_PAYLOAD, Progress, Stage, StageMode};
use pgrx::pg_sys;

fn invalid(message: &'static str) -> io::Error {
    io::Error::new(ErrorKind::InvalidData, message)
}

fn check_profile() -> io::Result<()> {
    for (name, expected) in [
        (c"fsync", c"on"),
        (c"wal_level", c"minimal"),
        (c"max_wal_senders", c"0"),
        (c"max_replication_slots", c"0"),
        (c"max_prepared_transactions", c"0"),
        (c"archive_mode", c"off"),
        (c"summarize_wal", c"off"),
        (c"sync_replication_slots", c"off"),
    ] {
        let actual =
            unsafe { CStr::from_ptr(pg_sys::GetConfigOption(name.as_ptr(), false, false)) };
        if actual != expected {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                format!(
                    "bootstrap requires {}={}",
                    name.to_string_lossy(),
                    expected.to_string_lossy()
                ),
            ));
        }
    }
    for file in [
        "standby.signal",
        "recovery.signal",
        "backup_label",
        "tablespace_map",
    ] {
        if Path::new(file).try_exists()? {
            return Err(invalid("cannot bootstrap a standby or restored cluster"));
        }
    }
    Ok(())
}

struct Source {
    segments: BTreeMap<u64, File>,
    size: u64,
}

impl Source {
    #[cfg(feature = "recovery-test")]
    fn inventory(&self) -> io::Result<pg_wspd_protocol::external::Inventory> {
        use pg_wspd_protocol::external::{Inventory, NativeSegment};

        let mut files = Vec::with_capacity(self.segments.len());
        for (&start, file) in &self.segments {
            let meta = file.metadata()?;
            files.push(NativeSegment {
                start,
                device: meta.dev(),
                inode: meta.ino(),
                size: meta.len(),
                checksum: chunks(0, self.size, |offset, bytes| {
                    file.read_exact_at(bytes, offset)
                })?,
            });
        }
        Ok(Inventory(files))
    }

    fn open(identity: Identity) -> io::Result<Self> {
        let size = u64::from(identity.segment_size);
        let mut segments = BTreeMap::new();
        if !fs::symlink_metadata("pg_wal")?.is_dir() {
            return Err(invalid("bootstrap requires a local pg_wal directory"));
        }
        for entry in fs::read_dir("pg_wal")? {
            let entry = entry?;
            let name = entry.file_name();
            let name = name
                .to_str()
                .ok_or_else(|| invalid("invalid WAL filename"))?;
            if matches!(name, "archive_status" | "summaries") && entry.file_type()?.is_dir() {
                continue;
            }
            if name.len() != 24
                || !name.starts_with("00000001")
                || !name
                    .bytes()
                    .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_lowercase())
                || !entry.file_type()?.is_file()
            {
                return Err(invalid("unexpected bootstrap WAL file"));
            }
            let high = u64::from_str_radix(&name[8..16], 16).unwrap();
            let index = u64::from_str_radix(&name[16..], 16).unwrap();
            let file = File::options()
                .read(true)
                .custom_flags(libc::O_NOFOLLOW)
                .open(entry.path())?;
            if index * size > u64::from(u32::MAX) || file.metadata()?.len() != size {
                return Err(invalid("invalid bootstrap segment number or size"));
            }
            segments.insert((high << 32) + index * size, file);
        }
        Ok(Self { segments, size })
    }

    fn validate_inventory(&self, stage: Stage) -> io::Result<()> {
        for (&lsn, file) in &self.segments {
            if lsn < stage.start() {
                return Err(invalid(
                    "unexpected segment before bootstrap checkpoint segment",
                ));
            }
            if lsn < stage.end {
                continue;
            }
            // initdb can recycle old segments under future names. They are not WAL
            // at those LSNs. Only allow unused or identifiable recycled files.
            let mut bytes = [0; size_of::<pg_sys::XLogLongPageHeaderData>()];
            file.read_exact_at(&mut bytes, 0)?;
            if bytes.iter().all(|&b| b == 0) {
                continue;
            }
            // Long headers contain only integers; use PG19's generated layout.
            let header = unsafe {
                bytes
                    .as_ptr()
                    .cast::<pg_sys::XLogLongPageHeaderData>()
                    .read_unaligned()
            };
            if u32::from(header.std.xlp_magic) != pg_sys::XLOG_PAGE_MAGIC
                || u32::from(header.std.xlp_info) & pg_sys::XLP_LONG_HEADER == 0
                || header.std.xlp_tli != stage.identity.timeline
                || header.std.xlp_pageaddr >= stage.start()
                || !header.std.xlp_pageaddr.is_multiple_of(self.size)
                || header.xlp_sysid != stage.identity.system_id
                || header.xlp_seg_size != stage.identity.segment_size
                || header.xlp_xlog_blcksz != stage.identity.block_size
            {
                return Err(invalid("unexpected WAL after bootstrap checkpoint"));
            }
        }
        let segment_end = stage
            .end
            .checked_next_multiple_of(self.size)
            .ok_or_else(|| invalid("invalid shutdown segment end"))?;
        chunks(stage.end, segment_end, |pos, suffix| {
            self.read(pos, suffix)?;
            if suffix.iter().any(|&b| b != 0) {
                return Err(invalid("unexpected data after shutdown checkpoint"));
            }
            Ok(())
        })?;
        Ok(())
    }

    fn read(&self, lsn: u64, buf: &mut [u8]) -> io::Result<()> {
        let offset = lsn % self.size;
        self.segments
            .get(&(lsn - offset))
            .ok_or_else(|| invalid("missing bootstrap WAL segment"))?
            .read_exact_at(buf, offset)
    }
}

fn chunks(
    start: u64,
    end: u64,
    mut visit: impl FnMut(u64, &mut [u8]) -> io::Result<()>,
) -> io::Result<u32> {
    let mut hasher = crc32fast::Hasher::new();
    let mut buf = vec![0; MAX_PAYLOAD];
    let mut pos = start;
    while pos < end {
        let len = (end - pos).min(MAX_PAYLOAD as u64 - pos % MAX_PAYLOAD as u64) as usize;
        let bytes = &mut buf[..len];
        visit(pos, bytes)?;
        hasher.update(bytes);
        pos += len as u64;
    }
    Ok(hasher.finalize())
}

/// Published for this shared-memory instance only, never loaded from a binding.
pub(super) struct FreshCheckpoint {
    pub stage: Stage,
    pub ticket: u128,
    last_page_crc: u32,
    // The shutdown record may continue into the next segment.
    native: [Option<(u64, u64)>; 2],
}

impl FreshCheckpoint {
    pub fn check_native_segments(&self) -> io::Result<()> {
        let size = self.stage.identity.segment_size;
        let first = self.stage.start() / u64::from(size);
        for (i, &expected) in self.native.iter().enumerate() {
            let Some(expected) = expected else { continue };
            let mut path = [0; pg_sys::MAXPGPATH as usize];
            unsafe {
                pg_sys::XLogFilePath(
                    path.as_mut_ptr(),
                    self.stage.identity.timeline,
                    first + i as u64,
                    size as i32,
                );
            }
            let path = unsafe { CStr::from_ptr(path.as_ptr()) };
            let meta = fs::symlink_metadata(path.to_str().expect("ASCII WAL path"))?;
            if !meta.is_file()
                || meta.len() != u64::from(size)
                || (meta.dev(), meta.ino()) != expected
            {
                return Err(invalid(
                    "verified native WAL segment was replaced or resized",
                ));
            }
        }
        Ok(())
    }

    pub fn read(&self, client: &mut Client, page: u64, bytes: &mut [u8]) -> io::Result<()> {
        client.read_staged(&self.stage, page, bytes)?;
        // Startup seeds the first native write with this page's prefix, which
        // can contain bytes preceding the checkpoint's own record CRC.
        if self.stage.end - page == bytes.len() as u64
            && crc32fast::hash(bytes) != self.last_page_crc
        {
            return Err(invalid(
                "bootstrap insertion page differs from verified WAL",
            ));
        }
        Ok(())
    }
}

fn fresh_source(identity: Identity, token: Option<u128>) -> io::Result<(Source, Stage)> {
    if Path::new("postmaster.opts").try_exists()? {
        return Err(invalid("bootstrap requires a fresh initdb cluster"));
    }
    let data = fs::metadata(".")?;
    let source = Source::open(identity)?;
    let mut checkpoint = 0;
    let end = unsafe { pg_sys::WalStorageBootstrapEnd(&mut checkpoint) };
    let mut plan = Stage {
        identity,
        device: data.dev(),
        inode: data.ino(),
        checkpoint,
        end,
        token: token.unwrap_or_default(),
        checksum: 0,
    };
    source.validate_inventory(plan)?;
    plan.checksum = chunks(plan.start(), end, |lsn, buf| source.read(lsn, buf))?;
    if token.is_none()
        && (!unsafe { pg_sys::pg_strong_random((&raw mut plan.token).cast(), size_of::<u128>()) }
            || plan.token == 0)
    {
        return Err(io::Error::other("cannot generate bootstrap transition ID"));
    }
    Ok((source, plan))
}

#[cfg(feature = "recovery-test")]
pub(super) fn import(
    mut identity: Identity,
    allow_create: bool,
    directory: &Path,
) -> io::Result<pg_wspd_protocol::external::Binding> {
    use pg_wspd_protocol::external::{Binding, Client, Pending};

    check_profile()?;
    let data = Path::new(".");
    let saved = Binding::load_import(data)?;
    if let Some(binding) = saved {
        identity.store_id = binding.identity.store_id;
        identity.generation = binding.identity.generation;
    } else if !allow_create {
        return Err(invalid(
            "unbound external WAL requires pg_wspd.bootstrap=on",
        ));
    }
    let (source, mut plan) = fresh_source(identity, saved.map(|b| b.conversion_id))?;
    let inventory = source.inventory()?;
    let binding = Binding {
        identity,
        device: plan.device,
        inode: plan.inode,
        conversion_id: plan.token,
        start_lsn: plan.start(),
        transition: saved.map_or(0, |b| b.transition),
        pending: Some(Pending {
            checkpoint: plan.checkpoint,
            end: plan.end,
            checksum: plan.checksum,
            inventory_crc: inventory.checksum()?,
        }),
    };
    if let Some(previous) = saved
        && (previous != binding || previous.inventory(data)? != inventory)
    {
        return Err(invalid("external WAL reservation or native source changed"));
    }

    let (mut client, binding, snapshot) =
        Client::reserve(directory, binding, &inventory, super::ipc::wait)?;
    plan.identity = binding.identity;
    let size = source.size;
    if snapshot.through == 0 {
        let checksum = chunks(plan.start(), plan.end, |pos, bytes| {
            source.read(pos, bytes)?;
            client.write(pos / size, (pos % size) as u32, bytes, 0)
        })?;
        if checksum != plan.checksum {
            return Err(invalid("native WAL changed during upload"));
        }
        binding.check_import(client.flush(plan.end)?)?;
    }

    let mut remote = vec![0; MAX_PAYLOAD];
    let mut coverage = vec![0; MAX_PAYLOAD / 8];
    let mut read = |pos: u64, bytes: &mut [u8]| {
        let bits = &mut coverage[..bytes.len().div_ceil(8)];
        client.read(pos / size, (pos % size) as u32, bytes, bits)?;
        for (i, &mask) in bits.iter().enumerate() {
            let written = plan
                .end
                .saturating_sub(pos + (i * 8) as u64)
                .min((bytes.len() - i * 8).min(8) as u64);
            if mask != ((1u16 << written) - 1) as u8 {
                return Err(invalid("unexpected imported WAL coverage"));
            }
        }
        Ok(())
    };
    let checksum = chunks(plan.start(), plan.end, |pos, bytes| {
        source.read(pos, bytes)?;
        let image = &mut remote[..bytes.len()];
        read(pos, image)?;
        if image != bytes {
            return Err(invalid("imported WAL differs from native source"));
        }
        Ok(())
    })?;
    chunks(plan.end, plan.end.next_multiple_of(size), |pos, bytes| {
        read(pos, bytes)?;
        if bytes.iter().any(|&b| b != 0) {
            return Err(invalid("nonzero initialized WAL suffix"));
        }
        Ok(())
    })?;
    super::reader::validate_from(plan, "imported", read)?;
    if checksum != plan.checksum || Source::open(identity)?.inventory()? != inventory {
        return Err(invalid("native WAL changed during import verification"));
    }
    client.verify_import(binding)?;
    Ok(binding)
}

pub(super) fn stage(
    mut identity: Identity,
    allow_create: bool,
    connect: impl FnOnce(Binding, StageMode, &Path) -> io::Result<(Client, Progress, Binding)>,
) -> io::Result<(Client, Option<FreshCheckpoint>)> {
    check_profile()?;
    let data = fs::metadata(".")?;
    let data_dir = Path::new(".");
    let pending = &data_dir.join(Binding::PENDING);
    let completed = &data_dir.join(Binding::COMPLETED);
    if Path::new("pg_wspd.stage").try_exists()?
        || Path::new("pg_wspd.stage.pending").try_exists()?
    {
        return Err(invalid(
            "legacy staging receipts cannot establish WAL ownership",
        ));
    }
    let saved = Binding::load(completed)?;
    let interrupted = Binding::load(pending)?;
    if saved.is_some() && interrupted.is_some() {
        return Err(invalid("conflicting bootstrap markers"));
    }
    if let Some(binding) = saved.or(interrupted) {
        let plan = binding.stage;
        identity.store_id = plan.identity.store_id;
        identity.generation = plan.identity.generation;
        if plan.identity != identity || plan.device != data.dev() || plan.inode != data.ino() {
            return Err(invalid("WAL binding does not match this cluster"));
        }
    } else if !allow_create {
        return Err(invalid("unbound WAL store requires pg_wspd.bootstrap=on"));
    }
    if let Some(binding) = saved {
        // Native WAL has moved on. Never compare with or reimport live files.
        let plan = binding.stage;
        let (mut client, _, current) = connect(binding, StageMode::Verify, completed)?;
        let checksum = chunks(plan.start(), plan.end, |lsn, buf| {
            client.read_staged(&current.stage, lsn, buf)
        })?;
        if checksum != plan.checksum {
            return Err(invalid("staged WAL checksum mismatch"));
        }
        super::reader::validate(&mut client, current.stage)?;
        return Ok((client, None));
    }
    let (source, plan) = fresh_source(identity, interrupted.map(|b| b.stage.token))?;
    let end = plan.end;
    let (binding, mode) = if let Some(previous) = interrupted {
        if plan != previous.stage {
            return Err(invalid("bootstrap WAL changed during import"));
        }
        (previous, StageMode::Continue)
    } else {
        (
            Binding {
                stage: plan,
                transition: 0,
            },
            StageMode::Create,
        )
    };
    let (mut client, progress, current) = connect(binding, mode, pending)?;
    let mut remote = vec![0; MAX_PAYLOAD];
    let mut compare = |client: &mut Client, pos, bytes: &[u8]| {
        let read = &mut remote[..bytes.len()];
        client.read(pos, read)?;
        if read != bytes {
            return Err(invalid("staged WAL differs from source"));
        }
        Ok(())
    };
    chunks(plan.start(), progress.written_end, |pos, bytes| {
        source.read(pos, bytes)?;
        compare(&mut client, pos, bytes)
    })?;
    chunks(progress.written_end, end, |pos, bytes| {
        source.read(pos, bytes)?;
        client.write(pos, bytes)
    })?;
    if client.flush(end)? != end {
        return Err(invalid("wrong bootstrap WAL flush position"));
    }
    let last_page = (end - 1) & !(u64::from(pg_sys::XLOG_BLCKSZ) - 1);
    let mut last_page_crc = crc32fast::Hasher::new();
    let checksum = chunks(plan.start(), end, |pos, bytes| {
        source.read(pos, bytes)?;
        let skip = last_page.saturating_sub(pos) as usize;
        if skip < bytes.len() {
            last_page_crc.update(&bytes[skip..]);
        }
        compare(&mut client, pos, bytes)
    })?;
    if checksum != plan.checksum {
        return Err(invalid("bootstrap WAL changed during verification"));
    }
    super::reader::validate(&mut client, current.stage)?;
    let mut native = [None; 2];
    for (slot, (_, file)) in native
        .iter_mut()
        .zip(source.segments.range(plan.start()..end))
    {
        let meta = file.metadata()?;
        *slot = Some((meta.dev(), meta.ino()));
    }
    let mut ticket = 0u128;
    if !unsafe { pg_sys::pg_strong_random((&raw mut ticket).cast(), size_of::<u128>()) } {
        return Err(io::Error::other("cannot generate WAL startup ticket"));
    }
    client.prepare_resume(&current.stage, ticket)?;
    fs::rename(pending, completed)?;
    File::open(".")?.sync_all()?;
    Ok((
        client,
        Some(FreshCheckpoint {
            stage: current.stage,
            ticket,
            last_page_crc: last_page_crc.finalize(),
            native,
        }),
    ))
}
