use std::{
    fs::{self, File},
    io::{self, ErrorKind},
    path::{Path, PathBuf},
};

use pg_wspd_protocol::{Operation, Server, Stage, StageMode};
use pg_wspd_storage::{StoreConfig, WalStore};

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
    let marker = target.join("claim");
    let path = target.join("snapshot");
    match mode {
        StageMode::Create => {
            if fs::read_dir(target)?.next().transpose()?.is_some() {
                return Err(invalid("bootstrap target is not empty"));
            }
            stage.save(&marker)?;
            WalStore::create(path, config)
        }
        StageMode::Continue | StageMode::Verify => {
            if Stage::load(&marker)? != Some(stage) {
                return Err(invalid("missing or mismatched bootstrap claim"));
            }
            WalStore::open(path, config)
        }
    }
}

pub(super) fn run(
    target: PathBuf,
    ipc: PathBuf,
    store_id: u64,
    capacity: u64,
    managed: bool,
) -> io::Result<()> {
    let directory = File::open(&target)?;
    if !directory.metadata()?.is_dir() || capacity == 0 {
        return Err(invalid(
            "expected a staging directory and positive capacity",
        ));
    }
    directory.try_lock()?;
    let mut snapshot: Option<(Stage, WalStore)> = None;
    let server = Server::bind_stage(ipc, store_id)?;
    super::serve(server, managed, |request| {
        if let Operation::Stage { stage, mode } = request {
            if let Some((current, store)) = &snapshot {
                if *current != stage
                    || mode == StageMode::Create
                    || Stage::load(&target.join("claim"))? != Some(stage)
                {
                    return Err(invalid("bootstrap target already claimed or mismatched"));
                }
                store.check_live()?;
            } else {
                snapshot = Some((stage, claim(&target, capacity, stage, mode)?));
            }
            let (_, store) = snapshot.as_mut().unwrap();
            if store.written_end() > stage.end
                || (mode == StageMode::Verify && store.durable_end() != stage.end)
            {
                return Err(invalid("wrong durable bootstrap WAL range"));
            }
            return super::dispatch(store, stage.start(), Operation::Status);
        }
        let (stage, store) = snapshot
            .as_mut()
            .ok_or_else(|| invalid("no bootstrap claim"))?;
        match request {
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
