use std::{
    fs::{self, File},
    io::{self, ErrorKind},
    path::{Path, PathBuf},
};

use pg_wspd_protocol::{
    Grant, Identity,
    external::{
        Binding, Completion, Context, Conversion, Operation, Pending, Server, Snapshot, Start,
    },
    load_record, publish_record,
};
use pg_wspd_storage::{SegmentStore, StoreConfig};

use super::ownership::{LocalBinding, Owner, random_id};

fn reject(message: &'static str) -> io::Error {
    io::Error::new(ErrorKind::NotConnected, message)
}

impl LocalBinding for Binding {
    const RECORD: &'static str = "external.owner";
    const RETRY_RESERVATION: bool = true;

    fn directory(&self) -> (u64, u64) {
        (self.device, self.inode)
    }

    fn fields(&mut self) -> (&mut Identity, &mut u128) {
        (&mut self.identity, &mut self.transition)
    }

    fn verify(&self, data: &Path) -> io::Result<()> {
        if self.pending.is_some() {
            if !fs::symlink_metadata(data.join("global/pg_control"))?.is_file()
                || !fs::symlink_metadata(data.join("PG_VERSION"))?.is_file()
                || fs::read_to_string(data.join("PG_VERSION"))?.trim() != "19"
                || Self::load_import(data)? != Some(*self)
            {
                return Err(reject("missing or mismatched PostgreSQL WAL reservation"));
            }
            return Ok(());
        }
        for name in [
            "PG_VERSION",
            "global/pg_control",
            Self::GUARD,
            Self::LOCAL,
            Self::INVENTORY,
            Self::RETIRED,
            pg_wspd_protocol::Binding::PENDING,
            pg_wspd_protocol::Binding::COMPLETED,
            "pg_wspd.stage",
            "pg_wspd.stage.pending",
        ] {
            if present(&data.join(name))? {
                return Err(reject(
                    "external standalone coordinator cannot be a PostgreSQL cluster",
                ));
            }
        }
        let expected = (self.identity.generation != 0).then_some(*self);
        if load_record::<Binding>(&data.join(Self::FILE))? != expected {
            return Err(reject("missing or mismatched local external WAL binding"));
        }
        Ok(())
    }
}

fn present(path: &Path) -> io::Result<bool> {
    match fs::symlink_metadata(path) {
        Ok(_) => Ok(true),
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(false),
        Err(e) => Err(e),
    }
}

enum Phase {
    Pending {
        reservation: bool,
    },
    Importing {
        next: u64,
        checksum: crc32fast::Hasher,
    },
    Verifying,
    Verified,
    Recovering {
        ticket: u128,
        startup: Option<u128>,
    },
    Writable,
}

const VERIFIED: &str = "external.verified";
const ACTIVE: &str = "external.active";

#[derive(serde::Serialize, serde::Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
struct Receipt {
    store_id: u128,
    conversion_id: u128,
    source: Pending,
    snapshot: Snapshot,
}

impl Receipt {
    fn load(target: &Path) -> io::Result<Option<(Self, bool)>> {
        match (
            load_record(&target.join(VERIFIED))?,
            load_record(&target.join(ACTIVE))?,
        ) {
            (None, None) => Ok(None),
            (Some(receipt), None) => Ok(Some((receipt, false))),
            (None, Some(receipt)) => Ok(Some((receipt, true))),
            (Some(_), Some(_)) => Err(reject("conflicting WAL conversion receipts")),
        }
    }

    fn new(binding: Binding, source: Pending, snapshot: Snapshot) -> Self {
        Self {
            store_id: binding.identity.store_id,
            conversion_id: binding.conversion_id,
            source,
            snapshot,
        }
    }

    fn check(target: &Path, data: &Path, binding: Binding, snapshot: Snapshot) -> io::Result<()> {
        let receipt = Self::load(target)?;
        let Some(source) = binding.pending else {
            return if receipt.is_none() {
                Ok(())
            } else {
                Err(reject(
                    "converted WAL target cannot serve a synthetic primary",
                ))
            };
        };
        let phase = binding.phase(data)?;
        if phase != Conversion::Active {
            binding.check_import(snapshot)?;
        }
        let Some((saved, active)) = receipt else {
            return if phase == Conversion::Pending {
                Ok(())
            } else {
                Err(reject("missing service WAL verification receipt"))
            };
        };
        binding.check_import(saved.snapshot)?;
        if saved != Self::new(binding, source, saved.snapshot)
            || saved.snapshot.through != source.end
            || (phase != Conversion::Active && snapshot != saved.snapshot)
        {
            return Err(reject("mismatched verified WAL import"));
        }
        if phase == Conversion::Active {
            if !active
                || snapshot.id < saved.snapshot.id
                || snapshot.through < source.end
                || snapshot.next_segno < saved.snapshot.next_segno
            {
                return Err(reject("missing or inconsistent active WAL store"));
            }
        } else if active && (phase != Conversion::Retiring || !binding.retired(data)?) {
            return Err(reject("service activation without local WAL retirement"));
        }
        Ok(())
    }
}

struct Session {
    owner: Owner<Binding>,
    coordinator: u128,
    checkpointer_ticket: u128,
    checkpointer: Option<u128>,
    phase: Phase,
    store: SegmentStore,
}

impl Session {
    fn snapshot(&self) -> io::Result<Snapshot> {
        let s = self.store.snapshot()?;
        Ok(Snapshot {
            id: s.id,
            first_segno: s.first_segno,
            next_segno: s.next_segno,
            through: s.through.unwrap_or(0),
        })
    }

    fn start(
        current: &mut Option<Self>,
        target: &Path,
        capacity: u64,
        client: u128,
        start: Start,
    ) -> io::Result<Completion> {
        let create = start.binding.identity.generation == 0;
        let owner = Owner::prepare(
            target,
            current.as_ref().map(|s| &s.owner),
            start.binding,
            start.pid,
            create,
            start.reset,
        )?;
        let data = owner.data_path();
        start.binding.verify(&data)?;
        let reservation =
            start.binding.pending.is_some() && start.binding.phase(&data)? != Conversion::Active;
        if reservation && (start.reset || capacity < start.binding.import_bytes()?) {
            return Err(reject("invalid WAL reservation reset or capacity"));
        }
        let binding = owner.binding();
        let id = binding.identity;
        let config = StoreConfig {
            store_id: id.store_id,
            system_id: id.system_id,
            timeline: id.timeline,
            segment_size: id.segment_size,
            block_size: id.block_size,
            start_lsn: binding.start_lsn,
            capacity_bytes: capacity,
        };
        // The dispatch loop is serial. Reject competitors before revocation;
        // once recovery starts the old generation can never be re-admitted.
        let path = target.join("images");
        let store = if let Some(mut prior) = current.take() {
            prior.store.recover()?;
            prior.store
        } else if create && !target.join(Binding::RECORD).try_exists()? {
            SegmentStore::create(path, config)?
        } else {
            SegmentStore::open(path, config)?
        };
        let session = Self {
            owner,
            coordinator: client,
            checkpointer_ticket: random_id()?,
            checkpointer: None,
            phase: Phase::Pending { reservation },
            store,
        };
        let snapshot = session.snapshot()?;
        Receipt::check(target, &data, binding, snapshot)?;
        session.owner.publish(target)?;
        current.replace(session);
        Ok(Completion {
            snapshot,
            grant: Grant {
                store_id: id.store_id,
                generation: id.generation,
                transition: binding.transition,
            },
            ..Default::default()
        })
    }

    fn handoff(&mut self, snapshot: Snapshot) -> io::Result<Completion> {
        let ticket = random_id()?;
        self.phase = Phase::Recovering {
            ticket,
            startup: None,
        };
        Ok(Completion {
            snapshot,
            ticket,
            checkpointer_ticket: self.checkpointer_ticket,
            ..Default::default()
        })
    }

    fn dispatch(
        &mut self,
        target: &Path,
        ctx: Context,
        op: Operation<'_>,
    ) -> io::Result<Completion> {
        if ctx.identity != self.owner.binding().identity {
            return Err(reject("stale external WAL generation or store"));
        }
        let snapshot = self.snapshot()?;
        if let Operation::Confirm {
            transition,
            reservation,
        } = op
        {
            if ctx.client != self.coordinator
                || !matches!(self.phase, Phase::Pending { reservation: expected } if reservation == expected)
            {
                return Err(reject("wrong external WAL confirmation port"));
            }
            if reservation {
                self.owner.confirm(target, transition)?;
                self.phase = if snapshot.through == 0 {
                    let next = self.owner.binding().start_lsn;
                    self.store.resume(snapshot.id, next)?;
                    Phase::Importing {
                        next,
                        checksum: crc32fast::Hasher::new(),
                    }
                } else {
                    Phase::Verifying
                };
                return Ok(Completion {
                    snapshot,
                    ..Default::default()
                });
            }
            self.owner.confirm(target, transition)?;
            return self.handoff(snapshot);
        }
        self.owner.check()?;
        let binding = self.owner.binding();
        if let Some(source) = binding.pending
            && matches!(
                self.phase,
                Phase::Importing { .. } | Phase::Verifying | Phase::Verified
            )
        {
            if ctx.client != self.coordinator {
                return Err(reject("only the importing postmaster may access WAL"));
            }
            if let Operation::Activate { conversion_id } = op {
                let data = self.owner.data_path();
                binding.verify(&data)?;
                if !matches!(self.phase, Phase::Verified)
                    || ctx.snapshot != snapshot.id
                    || binding.conversion_id != conversion_id
                    || binding.phase(&data)? != Conversion::Retiring
                    || !binding.retired(&data)?
                {
                    return Err(reject(
                        "external WAL activation requires durable retirement",
                    ));
                }
                Receipt::check(target, &data, binding, snapshot)?;
                if !present(&target.join(ACTIVE))? {
                    fs::rename(target.join(VERIFIED), target.join(ACTIVE))?;
                }
                File::open(target)?.sync_all()?;
                self.owner.check()?;
                return self.handoff(snapshot);
            }
            if !matches!(op, Operation::Read { .. }) {
                self.import(target, ctx, op, source, snapshot)?;
                self.owner.check()?;
                return Ok(Completion {
                    snapshot: self.snapshot()?,
                    ..Default::default()
                });
            }
        }
        let mut deferred = false;
        let result = match (&mut self.phase, op) {
            (_, Operation::Attach | Operation::Status) => Ok(()),
            (_, Operation::Checkpointer { ticket })
                if ticket == self.checkpointer_ticket && self.checkpointer.is_none() =>
            {
                self.checkpointer = Some(ctx.client);
                Ok(())
            }
            (Phase::Recovering { ticket, startup }, Operation::Pin { ticket: given })
                if given == *ticket
                    && ctx.snapshot == snapshot.id
                    && startup.is_none()
                    && ctx.client != self.coordinator =>
            {
                if binding.pending.is_some() {
                    let data = self.owner.data_path();
                    binding.verify(&data)?;
                    if binding.phase(&data)? != Conversion::Active {
                        return Err(reject("cannot pin WAL before local activation"));
                    }
                    Receipt::check(target, &data, binding, snapshot)?;
                }
                *startup = Some(ctx.client);
                Ok(())
            }
            (
                Phase::Recovering {
                    ticket,
                    startup: Some(port),
                },
                Operation::Resume {
                    ticket: given,
                    protect_before,
                },
            ) if given == *ticket && *port == ctx.client && ctx.snapshot == snapshot.id => {
                self.store.resume(snapshot.id, protect_before)?;
                self.phase = Phase::Writable;
                Ok(())
            }
            (
                Phase::Writable,
                Operation::Write {
                    segno,
                    offset,
                    bytes,
                    zero_suffix,
                },
            ) => self.store.write(segno, offset, bytes, zero_suffix),
            (Phase::Writable, Operation::Flush { through }) => self.store.flush(through).map(drop),
            (Phase::Writable, Operation::Remove { segno })
                if self.checkpointer == Some(ctx.client) =>
            {
                self.store.remove(segno).map(|removed| deferred = !removed)
            }
            (
                phase,
                Operation::Read {
                    segno,
                    offset,
                    out,
                    coverage,
                },
            ) => {
                let allowed = match phase {
                    Phase::Recovering {
                        startup: Some(port),
                        ..
                    } => *port == ctx.client && ctx.snapshot == snapshot.id,
                    Phase::Writable => ctx.snapshot == 0,
                    Phase::Verifying => {
                        ctx.snapshot == snapshot.id
                            && (snapshot.first_segno..snapshot.next_segno).contains(&segno)
                    }
                    _ => false,
                };
                if !allowed {
                    return Err(reject("wrong WAL read phase, snapshot or port"));
                }
                self.store.read(segno, offset, out).map(|spans| {
                    for span in spans {
                        for i in (span.start - offset) as usize..(span.end - offset) as usize {
                            coverage[i / 8] |= 1 << (i % 8);
                        }
                    }
                })
            }
            _ => {
                return Err(reject(
                    "operation not authorized for this external WAL phase or port",
                ));
            }
        };
        // Physical ENOSPC and failed publication are ambiguous, unlike a
        // preflight capacity rejection. Never advertise a reusable handle.
        if let Err(error) = result {
            self.store
                .snapshot()
                .map_err(|e| io::Error::other(format!("{e}: {error}")))?;
            return Err(error);
        }
        self.owner.check()?;
        Ok(Completion {
            snapshot: self.snapshot()?,
            deferred: u32::from(deferred),
            ..Default::default()
        })
    }

    fn import(
        &mut self,
        target: &Path,
        ctx: Context,
        op: Operation<'_>,
        source: Pending,
        snapshot: Snapshot,
    ) -> io::Result<()> {
        let binding = self.owner.binding();
        let size = u64::from(ctx.identity.segment_size);
        match (&mut self.phase, op) {
            (
                Phase::Importing { next, checksum },
                Operation::Write {
                    segno,
                    offset,
                    bytes,
                    zero_suffix: 0,
                },
            ) if segno == *next / size
                && u64::from(offset) == *next % size
                && bytes.len() as u64 <= source.end - *next =>
            {
                self.store.write(segno, offset, bytes, 0)?;
                checksum.update(bytes);
                *next += bytes.len() as u64;
            }
            (Phase::Importing { next, checksum }, Operation::Flush { through })
                if through == source.end
                    && *next == source.end
                    && checksum.clone().finalize() == source.checksum =>
            {
                let published = self.store.flush(through)?;
                // Revoke the import writer under the lock. Startup must
                // resume a read-only snapshot even on uninterrupted cutover.
                if self.store.recover()? != published {
                    return Err(reject("WAL import changed before verification"));
                }
                self.phase = Phase::Verifying;
            }
            (
                Phase::Verifying,
                Operation::VerifyImport {
                    conversion_id,
                    end,
                    checksum,
                },
            ) if ctx.snapshot == snapshot.id
                && conversion_id == binding.conversion_id
                && end == source.end
                && end == snapshot.through
                && checksum == source.checksum =>
            {
                let path = target.join(VERIFIED);
                let receipt = Receipt::new(binding, source, snapshot);
                match Receipt::load(target)? {
                    Some((saved, _)) if saved == receipt => (),
                    Some(_) => return Err(reject("mismatched WAL verification receipt")),
                    None => publish_record(&path, &receipt)?,
                }
                self.phase = Phase::Verified;
            }
            _ => return Err(reject("invalid WAL import operation, range or checksum")),
        }
        Ok(())
    }
}

// Test-only: die after applying a mutation but before the IPC server can
// send its completion. No hook or filesystem probe in normal builds.
#[cfg(feature = "fault-injection")]
fn crash_after(op: &Operation<'_>) -> io::Result<bool> {
    let Some(path) = std::env::var_os("PG_WSPD_TEST_CRASH_AFTER") else {
        return Ok(false);
    };
    let name = match op {
        Operation::Write { bytes, .. } if bytes.len() == pg_wspd_protocol::MAX_PAYLOAD => "chunk",
        Operation::Write { .. } => "write",
        Operation::Flush { .. } => "flush",
        Operation::Remove { .. } => "remove",
        Operation::Resume { .. } => "resume",
        Operation::Activate { .. } => "activate",
        _ => return Ok(false),
    };
    match fs::read_to_string(path) {
        Ok(armed) => Ok(armed.lines().any(|point| {
            point == name
                || matches!(op, Operation::Flush { through } if point == format!("flush:{through}"))
                || matches!(op, Operation::Write { segno, .. } if point == format!("write-segment:{segno}"))
        })),
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(false),
        Err(e) => Err(e),
    }
}

pub(super) fn run(target: PathBuf, ipc: PathBuf, capacity: u64) -> io::Result<()> {
    let directory = File::open(&target)?;
    directory.try_lock()?;
    if !directory.metadata()?.is_dir() || capacity == 0 {
        return Err(reject(
            "expected external WAL target directory and positive capacity",
        ));
    }
    let mut populated = false;
    for entry in fs::read_dir(&target)? {
        let entry = entry?;
        populated = true;
        let kind = entry.file_type()?;
        match entry.file_name().to_str() {
            Some(
                Binding::RECORD
                | "external.owner.next"
                | VERIFIED
                | "external.verified.next"
                | ACTIVE,
            ) if kind.is_file() => {}
            Some("images") if kind.is_dir() => (),
            _ => return Err(reject("not an external WAL target")),
        }
    }
    if populated && (!target.join(Binding::RECORD).is_file() || !target.join("images").is_dir()) {
        return Err(reject("not an external WAL target"));
    }
    #[cfg(feature = "telemetry")]
    let telemetry = super::telemetry::Telemetry::start()?;
    let mut server = Server::bind(&ipc)?;
    let mut current = None;
    let mut dispatch = |ctx: Context, op: Operation<'_>| {
        if let Operation::CheckEmpty { required } = op {
            if current.is_some() || fs::read_dir(&target)?.next().transpose()?.is_some() {
                return Err(reject("external WAL target is not empty"));
            }
            if capacity < required {
                return Err(reject("insufficient external WAL capacity"));
            }
            Ok(Completion::default())
        } else if let Operation::Start(start) = op {
            Session::start(&mut current, &target, capacity, ctx.client, start)
        } else {
            #[cfg(feature = "fault-injection")]
            let armed = crash_after(&op)?;
            let completion = current
                .as_mut()
                .ok_or_else(|| reject("no external WAL claim"))?
                .dispatch(&target, ctx, op)?;
            #[cfg(feature = "fault-injection")]
            if armed && completion.deferred == 0 {
                std::process::exit(86);
            }
            Ok(completion)
        }
    };
    super::serve_loop(|| {
        if !server.serve_one(|ctx, op| {
            #[cfg(feature = "telemetry")]
            if let Some(telemetry) = &telemetry {
                return telemetry.observe(op, |op| dispatch(ctx, op));
            }
            dispatch(ctx, op)
        })? {
            server.wait()?;
        }
        Ok(())
    })
}
