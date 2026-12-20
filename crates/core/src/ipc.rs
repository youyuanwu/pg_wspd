//! Opt-in lifecycle probe. The native WAL callbacks never use this client.

use std::{
    cell::Cell,
    ffi::{CString, OsStr, c_char, c_int},
    io,
    os::unix::ffi::OsStrExt,
    path::{Path, PathBuf},
    sync::atomic::{
        AtomicBool,
        Ordering::{Relaxed, SeqCst},
    },
    time::Duration,
};

use super::{bootstrap, format_lsn, shared};
use pg_wspd_protocol::{Binding, Client, Identity, MAX_CLIENTS, Start, publish_record};
use pgrx::{
    guc::{GucContext, GucFlags, GucRegistry, GucSetting},
    prelude::*,
};

const TIMEOUT: Duration = Duration::from_secs(2);
static BOOTSTRAP: GucSetting<bool> = GucSetting::<bool>::new(false);
static DIRECTORY: GucSetting<Option<CString>> = GucSetting::<Option<CString>>::new(None);
static STORE_ID: GucSetting<Option<CString>> = GucSetting::<Option<CString>>::new(None);
static GENERATION: GucSetting<Option<CString>> = GucSetting::<Option<CString>>::new(None);

pub(super) struct Probe {
    identity: Identity,
    server: u128,
    pub(super) fresh: Option<bootstrap::FreshCheckpoint>,
    fenced: AtomicBool,
}

thread_local! {
    // The postmaster retains only the pin across shared-memory recreation.
    static PIN: Cell<Option<u128>> = const { Cell::new(None) };
    static CLIENT: Cell<Option<Client>> = const { Cell::new(None) };
}

pub(super) fn register_settings() {
    GucRegistry::define_bool_guc(
        c"pg_wspd.bootstrap",
        c"Stage and verify a fresh cluster's shutdown WAL before startup.",
        c"Requires a staging service. PostgreSQL continues to use native WAL.",
        &BOOTSTRAP,
        GucContext::Postmaster,
        GucFlags::default(),
    );
    for (name, description, setting) in [
        (
            c"pg_wspd.ipc_directory",
            c"Private directory for the WAL IPC probe.",
            &DIRECTORY,
        ),
        (
            c"pg_wspd.store_id",
            c"Expected WAL store identifier.",
            &STORE_ID,
        ),
        (
            c"pg_wspd.generation",
            c"Expected WAL service generation.",
            &GENERATION,
        ),
    ] {
        GucRegistry::define_string_guc(
            name,
            description,
            c"Bootstrap negotiates the store ID and generation. Set both only for a standalone probe.",
            setting,
            GucContext::Postmaster,
            GucFlags::default(),
        );
    }
}

pub(super) fn directory() -> PathBuf {
    let path = DIRECTORY
        .get()
        .unwrap_or_else(|| pg_sys::FATAL!("pg_wspd.ipc_directory is required"));
    PathBuf::from(OsStr::from_bytes(path.as_bytes()))
}

fn id<T: std::str::FromStr + Default + PartialEq>(
    setting: &GucSetting<Option<CString>>,
    name: &str,
) -> T {
    setting
        .get()
        .and_then(|v| v.to_str().ok()?.parse().ok())
        .filter(|v| *v != T::default())
        .unwrap_or_else(|| pg_sys::FATAL!("pg_wspd.{name} must be a nonzero unsigned integer"))
}

fn cluster_identity() -> Identity {
    Identity {
        system_id: unsafe { pg_sys::GetSystemIdentifier() },
        timeline: unsafe { pg_sys::WalStorageCheckpointTimeLine() },
        segment_size: unsafe { pg_sys::wal_segment_size } as u32,
        block_size: pg_sys::XLOG_BLCKSZ,
        ..Default::default()
    }
}

#[cfg(feature = "recovery-test")]
pub(super) fn start_external(cutover: bool) -> io::Result<pg_wspd_protocol::external::Handoff> {
    if GENERATION.get().is_some() || STORE_ID.get().is_some() {
        return Err(io::Error::other(
            "external WAL ownership cannot use manual IDs",
        ));
    }
    let handoff = bootstrap::start_external(
        cluster_identity(),
        BOOTSTRAP.get(),
        &directory(),
        cutover,
        PIN.get(),
    )?;
    PIN.set(Some(handoff.server));
    Ok(handoff)
}

pub(super) fn init_probe() -> Option<Probe> {
    let bound = [Binding::PENDING, Binding::COMPLETED].iter().any(|path| {
        Path::new(path)
            .try_exists()
            .unwrap_or_else(|e| pg_sys::FATAL!("cannot inspect WAL binding: {e}"))
    });
    let staging = BOOTSTRAP.get() || bound;
    if !staging
        && DIRECTORY.get().is_none()
        && STORE_ID.get().is_none()
        && GENERATION.get().is_none()
    {
        return None;
    }
    if staging && (GENERATION.get().is_some() || STORE_ID.get().is_some()) {
        pg_sys::FATAL!("pg_wspd.store_id and pg_wspd.generation cannot be set for staging");
    }
    if !unsafe { pg_sys::IsPostmasterEnvironment } {
        pg_sys::FATAL!("pg_wspd IPC probe requires a postmaster");
    }
    let slots = unsafe { pg_sys::MaxBackends } as usize + pg_sys::NUM_AUXILIARY_PROCS as usize;
    if slots > MAX_CLIENTS {
        pg_sys::FATAL!("pg_wspd IPC probe needs {slots} clients; service limit is {MAX_CLIENTS}");
    }
    let identity = Identity {
        store_id: if staging {
            0
        } else {
            id(&STORE_ID, "store_id")
        },
        generation: if staging {
            0
        } else {
            id(&GENERATION, "generation")
        },
        ..cluster_identity()
    };
    let (client, fresh) = if staging {
        bootstrap::stage(identity, BOOTSTRAP.get(), |binding, mode, path| {
            let start = Start {
                binding,
                mode,
                pid: std::process::id(),
                reset: PIN.get().is_some(),
            };
            Client::stage(directory(), start, TIMEOUT, PIN.get(), wait, |next| {
                publish_record(path, &next)
            })
        })
        .unwrap_or_else(|e| pg_sys::FATAL!("pg_wspd bootstrap failed: {e}"))
    } else {
        let client = Client::connect_with_wait(directory(), identity, TIMEOUT, PIN.get(), wait)
            .unwrap_or_else(|e| pg_sys::FATAL!("pg_wspd IPC startup failed: {e}"));
        (client, None)
    };
    let server = client.server_id();
    let identity = client.identity();
    drop(client);
    PIN.set(Some(server));
    Some(Probe {
        identity,
        server,
        fresh,
        fenced: AtomicBool::new(false),
    })
}

pub(super) fn wait(remaining: Duration) -> io::Result<()> {
    if !unsafe { pg_sys::IsUnderPostmaster } {
        // The postmaster has no backend latch wait set.
        std::thread::sleep(remaining.min(Duration::from_millis(1)));
        return Ok(());
    }
    unsafe { pg_sys::ResetLatch(pg_sys::MyLatch) };
    pgrx::check_for_interrupts();
    let events = unsafe {
        pg_sys::WaitLatch(
            pg_sys::MyLatch,
            (pg_sys::WL_LATCH_SET | pg_sys::WL_TIMEOUT | pg_sys::WL_POSTMASTER_DEATH) as i32,
            1,
            pg_sys::PG_WAIT_EXTENSION,
        )
    };
    if events as u32 & pg_sys::WL_POSTMASTER_DEATH != 0 {
        return Err(io::Error::other("postmaster died during WAL IPC"));
    }
    Ok(())
}

impl Probe {
    pub(super) fn finish_recovery(&self, result: &pg_sys::WalStorageRecovery) {
        let Some(fresh) = &self.fresh else { return };
        let stage = &fresh.stage;
        let mut evidence = pg_sys::WalStorageEvidence::default();
        unsafe {
            pg_sys::WalStorageValidateRecovery(stage.end, Some(read_bootstrap), &mut evidence);
        }
        if result.tli != stage.identity.timeline
            || evidence.stop != pg_sys::WalStorageStop::WAL_STORAGE_COMPLETE
            || evidence.previous_record != stage.checkpoint
        {
            pg_sys::FATAL!("pg_wspd recovery did not end at the fresh shutdown checkpoint");
        }
        self.execute(|client| client.resume_checkpoint(stage, fresh.ticket));
        // Native writes can create a missing segment. Do not resume into a hole.
        if let Err(error) = fresh.check_native_segments() {
            pg_sys::FATAL!("pg_wspd cannot resume native WAL after bootstrap: {error}");
        }
        log!(
            "pg_wspd confirmed fresh WAL recovery end {} over IPC",
            format_lsn(stage.end)
        );
    }

    fn execute<T>(&self, operation: impl FnOnce(&mut Client) -> io::Result<T>) -> T {
        self.check();
        let Some(mut client) = CLIENT.take() else {
            error!("pg_wspd IPC client unavailable; start a new session");
        };
        let result = match operation(&mut client) {
            Ok(result) => result,
            Err(e) => {
                drop(client);
                self.fail(e)
            }
        };
        CLIENT.set(Some(client));
        self.check();
        result
    }

    fn check(&self) {
        if self.fenced.load(SeqCst) {
            pg_sys::FATAL!("pg_wspd IPC probe is fenced");
        }
    }

    fn fail(&self, error: io::Error) -> ! {
        self.fenced.store(true, SeqCst);
        pg_sys::FATAL!("pg_wspd IPC probe failed: {error}");
    }
}

#[pg_guard]
pub(super) unsafe extern "C-unwind" fn init_process() {
    let Some(probe) = &shared().probe else {
        return;
    };
    probe.check();
    unsafe { pg_sys::before_shmem_exit(Some(release), 0.into()) };
    let client = Client::connect_with_wait(
        directory(),
        probe.identity,
        TIMEOUT,
        Some(probe.server),
        wait,
    )
    .unwrap_or_else(|e| probe.fail(e));
    CLIENT.set(Some(client));
    probe.check();
    if unsafe { pg_sys::MyBackendType } == pg_sys::BackendType::B_STARTUP
        && let Some(fresh) = &probe.fresh
    {
        unsafe {
            pg_sys::WalStorageUseBootstrapReader(
                fresh.stage.checkpoint,
                fresh.stage.end,
                Some(read_bootstrap),
            );
        }
    }
}

#[pg_guard]
unsafe extern "C-unwind" fn read_bootstrap(
    page: pg_sys::XLogRecPtr,
    len: c_int,
    buffer: *mut c_char,
) -> c_int {
    let state = shared();
    let probe = state.probe.as_ref().expect("missing bootstrap client");
    let fresh = probe.fresh.as_ref().expect("missing fresh WAL checkpoint");
    // Core supplies an initialized page and asks for exactly the valid prefix.
    let bytes = unsafe { std::slice::from_raw_parts_mut(buffer.cast::<u8>(), len as usize) };
    probe.execute(|client| fresh.read(client, page, bytes));
    state.recovery_pages.fetch_add(1, Relaxed);
    if state.checkpoint_pages.fetch_add(1, Relaxed) == 0 {
        log!(
            "pg_wspd startup reading fresh checkpoint {} over IPC",
            format_lsn(fresh.stage.checkpoint)
        );
    }
    len
}

#[pg_guard]
unsafe extern "C-unwind" fn release(_code: i32, _arg: pg_sys::Datum) {
    drop(CLIENT.take());
}

#[pg_extern]
fn pg_wspd_ipc_status() -> TableIterator<
    'static,
    (
        name!(server_id, String),
        name!(start_lsn, String),
        name!(written_end, String),
        name!(durable_end, String),
    ),
> {
    let Some(probe) = &shared().probe else {
        error!("pg_wspd IPC probe is disabled");
    };
    let progress = probe.execute(Client::status);
    TableIterator::once((
        probe.server.to_string(),
        format_lsn(progress.start_lsn),
        format_lsn(progress.written_end),
        format_lsn(progress.durable_end),
    ))
}
