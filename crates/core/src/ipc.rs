//! Opt-in lifecycle probe. The native WAL callbacks never use this client.

use std::{
    cell::Cell,
    ffi::{CString, OsStr},
    io,
    os::unix::ffi::OsStrExt,
    path::PathBuf,
    sync::atomic::{AtomicBool, Ordering::SeqCst},
    time::Duration,
};

use super::{format_lsn, shared};
use pg_wspd_protocol::{Client, Identity, MAX_CLIENTS};
use pgrx::{
    guc::{GucContext, GucFlags, GucRegistry, GucSetting, PostgresGucEnum},
    prelude::*,
};

const TIMEOUT: Duration = Duration::from_secs(2);
#[derive(Copy, Clone, Eq, PartialEq, PostgresGucEnum)]
enum ServiceMode {
    External,
    Managed,
}

static SERVICE_MODE: GucSetting<ServiceMode> =
    GucSetting::<ServiceMode>::new(ServiceMode::External);
static STORAGE: GucSetting<Option<CString>> = GucSetting::<Option<CString>>::new(None);
static CAPACITY: GucSetting<Option<CString>> = GucSetting::<Option<CString>>::new(None);
static BOOTSTRAP: GucSetting<bool> = GucSetting::<bool>::new(false);
static DIRECTORY: GucSetting<Option<CString>> = GucSetting::<Option<CString>>::new(None);
static STORE_ID: GucSetting<Option<CString>> = GucSetting::<Option<CString>>::new(None);
static GENERATION: GucSetting<Option<CString>> = GucSetting::<Option<CString>>::new(None);

pub(super) struct Probe {
    identity: Identity,
    server: u128,
    fenced: AtomicBool,
}

thread_local! {
    // The postmaster retains only the pin across shared-memory recreation.
    static PIN: Cell<Option<u128>> = const { Cell::new(None) };
    static CLIENT: Cell<Option<Client>> = const { Cell::new(None) };
}

pub(super) fn register_settings() {
    GucRegistry::define_enum_guc(
        c"pg_wspd.service_mode",
        c"Who launches the WAL service.",
        c"Managed mode starts a required child for bootstrap staging.",
        &SERVICE_MODE,
        GucContext::Postmaster,
        GucFlags::default(),
    );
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
            c"pg_wspd.storage_directory",
            c"Absolute path to the managed staging target.",
            &STORAGE,
        ),
        (
            c"pg_wspd.capacity_bytes",
            c"Managed staging target capacity in bytes.",
            &CAPACITY,
        ),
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
            c"Managed bootstrap requires storage directory and capacity instead of a generation.",
            setting,
            GucContext::Postmaster,
            GucFlags::default(),
        );
    }
    if SERVICE_MODE.get() == ServiceMode::Managed {
        if !BOOTSTRAP.get() {
            pg_sys::FATAL!("pg_wspd.service_mode=managed requires pg_wspd.bootstrap=on");
        }
        super::managed::register();
    } else if STORAGE.get().is_some() || CAPACITY.get().is_some() {
        pg_sys::FATAL!("pg_wspd.storage_directory and pg_wspd.capacity_bytes require managed mode");
    }
}

fn directory() -> PathBuf {
    let path = DIRECTORY
        .get()
        .unwrap_or_else(|| pg_sys::FATAL!("pg_wspd.ipc_directory is required"));
    PathBuf::from(OsStr::from_bytes(path.as_bytes()))
}

fn id(setting: &GucSetting<Option<CString>>, name: &str) -> u64 {
    setting
        .get()
        .and_then(|v| v.to_str().ok()?.parse().ok())
        .filter(|&v| v != 0)
        .unwrap_or_else(|| pg_sys::FATAL!("pg_wspd.{name} must be a nonzero unsigned integer"))
}

pub(super) fn init_probe() -> Option<Probe> {
    let bootstrap = BOOTSTRAP.get();
    if !bootstrap
        && DIRECTORY.get().is_none()
        && STORE_ID.get().is_none()
        && GENERATION.get().is_none()
    {
        return None;
    }
    if bootstrap && GENERATION.get().is_some() {
        pg_sys::FATAL!("pg_wspd.generation cannot be set during bootstrap");
    }
    if !unsafe { pg_sys::IsPostmasterEnvironment } {
        pg_sys::FATAL!("pg_wspd IPC probe requires a postmaster");
    }
    let slots = unsafe { pg_sys::MaxBackends } as usize + pg_sys::NUM_AUXILIARY_PROCS as usize;
    if slots > MAX_CLIENTS {
        pg_sys::FATAL!("pg_wspd IPC probe needs {slots} clients; service limit is {MAX_CLIENTS}");
    }
    let identity = Identity {
        store_id: id(&STORE_ID, "store_id"),
        system_id: unsafe { pg_sys::GetSystemIdentifier() },
        generation: if bootstrap {
            0
        } else {
            id(&GENERATION, "generation")
        },
        timeline: unsafe { pg_sys::WalStorageCheckpointTimeLine() },
        segment_size: unsafe { pg_sys::wal_segment_size } as u32,
        block_size: pg_sys::XLOG_BLCKSZ,
    };
    if SERVICE_MODE.get() == ServiceMode::Managed && PIN.get().is_none() {
        let target = STORAGE
            .get()
            .unwrap_or_else(|| pg_sys::FATAL!("pg_wspd.storage_directory is required"));
        let server = super::managed::launch(
            OsStr::from_bytes(target.as_bytes()).as_ref(),
            &directory(),
            identity.store_id,
            id(&CAPACITY, "capacity_bytes"),
            TIMEOUT,
        )
        .unwrap_or_else(|e| pg_sys::FATAL!("pg_wspd managed service startup failed: {e}"));
        PIN.set(Some(server));
    }
    let client = if bootstrap {
        super::bootstrap::stage(identity, |stage, mode| {
            Client::stage(directory(), stage, mode, TIMEOUT, PIN.get(), wait)
        })
        .unwrap_or_else(|e| pg_sys::FATAL!("pg_wspd bootstrap failed: {e}"))
    } else {
        Client::connect_with_wait(directory(), identity, TIMEOUT, PIN.get(), wait)
            .unwrap_or_else(|e| pg_sys::FATAL!("pg_wspd IPC startup failed: {e}"))
    };
    let server = client.server_id();
    drop(client);
    PIN.set(Some(server));
    Some(Probe {
        identity,
        server,
        fenced: AtomicBool::new(false),
    })
}

fn wait(remaining: Duration) -> io::Result<()> {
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
    pub(super) fn fence(&self) {
        self.fenced.store(true, SeqCst);
    }

    fn check(&self) {
        if self.fenced.load(SeqCst) {
            pg_sys::FATAL!("pg_wspd IPC probe is fenced");
        }
    }

    fn fail(&self, error: io::Error) -> ! {
        self.fence();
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
    probe.check();
    let Some(mut client) = CLIENT.take() else {
        error!("pg_wspd IPC client unavailable; start a new session");
    };
    let progress = match client.status() {
        Ok(progress) => progress,
        Err(e) => {
            drop(client);
            probe.fail(e)
        }
    };
    CLIENT.set(Some(client));
    probe.check();
    TableIterator::once((
        probe.server.to_string(),
        format_lsn(progress.start_lsn),
        format_lsn(progress.written_end),
        format_lsn(progress.durable_end),
    ))
}
