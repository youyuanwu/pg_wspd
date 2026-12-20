use std::{
    fs::{self, File},
    io::{self, ErrorKind},
    path::{Path, PathBuf},
};

use pg_wspd_protocol::{
    Grant, Identity,
    external::{Binding, Completion, Context, Operation, Pending, Server, Snapshot, Start},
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
    Pending,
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

#[derive(serde::Serialize, serde::Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
struct Receipt {
    store_id: u128,
    conversion_id: u128,
    source: Pending,
    snapshot: Snapshot,
}

impl Receipt {
    fn new(binding: Binding, source: Pending, snapshot: Snapshot) -> Self {
        Self {
            store_id: binding.identity.store_id,
            conversion_id: binding.conversion_id,
            source,
            snapshot,
        }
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
        if start.binding.pending.is_some() {
            if start.reset {
                return Err(reject("cannot reset a pending WAL reservation"));
            }
            if capacity < start.binding.import_bytes()? {
                return Err(reject("insufficient external WAL capacity"));
            }
        }
        let owner = Owner::prepare(
            target,
            current.as_ref().map(|s| &s.owner),
            start.binding,
            start.pid,
            create,
            start.reset,
        )?;
        let data = PathBuf::from(format!("/proc/{}/cwd", start.pid));
        start.binding.verify(&data)?;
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
            phase: Phase::Pending,
            store,
        };
        let snapshot = session.snapshot()?;
        let receipt = load_record::<Receipt>(&target.join(VERIFIED))?;
        if let Some(source) = binding.pending {
            binding.check_import(snapshot)?;
            if receipt.is_some() {
                if snapshot.through != source.end
                    || receipt != Some(Receipt::new(binding, source, snapshot))
                {
                    return Err(reject("mismatched verified WAL import"));
                }
            } else if start.binding.verified(&data)? {
                return Err(reject("missing service WAL verification receipt"));
            }
        } else if receipt.is_some() {
            return Err(reject(
                "verified WAL target cannot serve a synthetic primary",
            ));
        }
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
                || !matches!(self.phase, Phase::Pending)
                || reservation != self.owner.binding().pending.is_some()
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
            let ticket = random_id()?;
            self.owner.confirm(target, transition)?;
            self.phase = Phase::Recovering {
                ticket,
                startup: None,
            };
            return Ok(Completion {
                snapshot,
                ticket,
                checkpointer_ticket: self.checkpointer_ticket,
                ..Default::default()
            });
        }
        self.owner.check()?;
        let binding = self.owner.binding();
        if let Some(source) = binding.pending {
            if ctx.client != self.coordinator {
                return Err(reject("only the importing postmaster may access WAL"));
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
                self.store.flush(through)?;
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
                match load_record::<Receipt>(&path)? {
                    Some(saved) if saved == receipt => (),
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
            Some(Binding::RECORD | "external.owner.next" | VERIFIED | "external.verified.next")
                if kind.is_file() => {}
            Some("images") if kind.is_dir() => (),
            _ => return Err(reject("not an external WAL target")),
        }
    }
    if populated && (!target.join(Binding::RECORD).is_file() || !target.join("images").is_dir()) {
        return Err(reject("not an external WAL target"));
    }
    let mut server = Server::bind(&ipc)?;
    let mut current = None;
    super::serve_loop(|| {
        server.serve_one(|ctx, op| {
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
                current
                    .as_mut()
                    .ok_or_else(|| reject("no external WAL claim"))?
                    .dispatch(&target, ctx, op)
            }
        })
    })
}
