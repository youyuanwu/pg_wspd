use std::{
    fs::File,
    io::{self, ErrorKind},
    path::{Path, PathBuf},
};

use super::ownership::Owner;
use pg_wspd_protocol::{Operation, Server, Stage, StageMode};
use pg_wspd_storage::{Recovery, Stop, StoreConfig, WalStore};

fn invalid(message: &'static str) -> io::Error {
    io::Error::new(ErrorKind::InvalidData, message)
}

fn claim(
    target: &Path,
    capacity_bytes: u64,
    stage: Stage,
    mode: StageMode,
) -> io::Result<WalStore> {
    let id = stage.identity;
    let config = StoreConfig {
        store_id: id.store_id,
        system_id: id.system_id,
        timeline: id.timeline,
        segment_size: id.segment_size,
        block_size: id.block_size,
        start_lsn: stage.start(),
        capacity_bytes,
    };
    config.validate()?;
    if stage.end - stage.start() > capacity_bytes {
        return Err(invalid("insufficient bootstrap WAL capacity"));
    }
    let path = target.join("snapshot");
    match mode {
        StageMode::Create => WalStore::create(path, config),
        StageMode::Continue | StageMode::Verify => WalStore::open(path, config),
    }
}

pub(super) fn run(target: PathBuf, ipc: PathBuf, capacity: u64) -> io::Result<()> {
    let directory = File::open(&target)?;
    if !directory.metadata()?.is_dir() || capacity == 0 {
        return Err(invalid(
            "expected a staging directory and positive capacity",
        ));
    }
    directory.try_lock()?;
    if target.join("external.owner").try_exists()? {
        return Err(invalid("external WAL target cannot be used for staging"));
    }
    let mut owner = None;
    let mut snapshot = None;
    let mut fresh = false;
    let mut startup_ticket = None;
    let server = Server::bind_stage(ipc)?;
    super::serve(server, |request| {
        if let Operation::Stage { start, grant } = request {
            let next = Owner::prepare(
                &target,
                owner.as_ref(),
                start.binding,
                start.pid,
                start.mode == StageMode::Create,
                start.reset,
            )?;
            let stage = next.binding().stage;
            if snapshot.is_none() {
                snapshot = Some(claim(&target, capacity, stage, start.mode)?);
            }
            let store = snapshot.as_mut().unwrap();
            store.check_live()?;
            if store.written_end() > stage.end
                || (start.mode == StageMode::Verify && store.durable_end() != stage.end)
            {
                return Err(invalid("wrong durable bootstrap WAL range"));
            }
            // The single dispatch loop drains old I/O before this point.
            // Fence the old owner even if publication has an ambiguous outcome.
            let next = owner.insert(next);
            next.publish(&target)?;
            fresh = start.mode != StageMode::Verify;
            startup_ticket = None;
            *grant = next.binding().grant();
            return super::dispatch(store, stage.start(), Operation::Status);
        }
        let owner = owner
            .as_mut()
            .ok_or_else(|| invalid("no bootstrap claim"))?;
        let store = snapshot.as_mut().expect("owner requires a snapshot");
        let stage = owner.binding().stage;
        if let Operation::Confirm { transition } = request {
            owner.confirm(&target, transition)?;
            return super::dispatch(store, stage.start(), Operation::Status);
        }
        owner.check()?;
        match request {
            Operation::PrepareResume { end, ticket } => {
                if !fresh
                    || end != stage.end
                    || store.durable_end() != end
                    || store.written_end() != end
                {
                    return Err(invalid("expected a freshly completed WAL snapshot"));
                }
                let progress = super::dispatch(store, stage.start(), Operation::Status)?;
                fresh = false;
                startup_ticket = Some(ticket);
                return Ok(progress);
            }
            Operation::Resume { end, ticket } => {
                if startup_ticket != Some(ticket) || end != stage.end {
                    return Err(invalid("invalid WAL startup ticket or recovery end"));
                }
                startup_ticket = None;
                store.resume(Recovery {
                    timeline: stage.identity.timeline,
                    expected_durable_end: end,
                    record_end: end,
                    insert_lsn: end,
                    aborted_record: 0,
                    missing_continuation: 0,
                    stop: Stop::Complete,
                })?;
                return super::dispatch(store, stage.start(), Operation::Status);
            }
            Operation::Write { .. } | Operation::Flush { .. } if !fresh => {
                return Err(invalid("bootstrap WAL snapshot is sealed"));
            }
            Operation::Write { lsn, bytes } if lsn + bytes.len() as u64 > stage.end => {
                return Err(invalid("write beyond bootstrap WAL"));
            }
            Operation::Flush { through } if through != stage.end => {
                return Err(invalid("incomplete bootstrap WAL barrier"));
            }
            _ => (),
        }
        super::dispatch(store, stage.start(), request)
    })
}
