use std::ffi::c_void;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering::Relaxed};

use pgrx::{PgMemoryContexts, prelude::*};

mod bootstrap;
#[cfg(feature = "recovery-test")]
mod external;
mod ipc;
mod reader;

pgrx::pg_module_magic!(name, version);

const _: () = assert!(pg_sys::WAL_STORAGE_API_VERSION == 3);

#[derive(Default)]
struct SharedState {
    probe: Option<ipc::Probe>,
    #[cfg(feature = "recovery-test")]
    external: Option<external::State>,
    writes: AtomicI64,
    logical_bytes: AtomicI64,
    physical_bytes: AtomicI64,
    flushes: AtomicI64,
    segment_flushes: AtomicI64,
    recovery_pages: AtomicI64,
    checkpoint_pages: AtomicI64,
    record_end: AtomicU64,
    insert_lsn: AtomicU64,
    aborted_record: AtomicU64,
    missing_continuation: AtomicU64,
}

// PostgreSQL sets this process-local pointer before initializing or attaching.
static mut STATE: *mut SharedState = std::ptr::null_mut();

#[pg_guard]
unsafe extern "C-unwind" fn request_shared(_arg: *mut c_void) {
    let options = pg_sys::ShmemStructOpts {
        name: c"pg_wspd WAL state".as_ptr(),
        size: size_of::<SharedState>()
            .try_into()
            .expect("shared state size overflow"),
        alignment: align_of::<SharedState>(),
        ptr: (&raw mut STATE).cast(),
    };
    unsafe { pg_sys::ShmemRequestStructWithOpts(&options) };
}

#[pg_guard]
unsafe extern "C-unwind" fn init_shared(_arg: *mut c_void) {
    #[cfg(feature = "recovery-test")]
    if unsafe { pg_sys::WalStorageExternalActive() } {
        let state = SharedState {
            external: Some(external::init()),
            ..Default::default()
        };
        unsafe { STATE.write(state) };
        return;
    }
    let state = SharedState {
        probe: ipc::init_probe(),
        ..Default::default()
    };
    unsafe { STATE.write(state) };
}

fn shared() -> &'static SharedState {
    // Shared memory lives for this process's lifetime; mutable fields are atomic.
    unsafe { STATE.as_ref() }.expect("pg_wspd shared state is not initialized")
}

fn format_lsn(pos: u64) -> String {
    format!("{:X}/{:08X}", pos >> 32, pos as u32)
}

#[pg_guard]
unsafe extern "C-unwind" fn write_wal(request: *const pg_sys::WalStorageWrite) {
    unsafe { pg_sys::WalStorageNativeWrite(request) };
    // Only the LSN range is new WAL. Do not read or retain the page buffer.
    let batch = unsafe { &*request };
    let stats = shared();
    stats.writes.fetch_add(1, Relaxed);
    stats
        .logical_bytes
        .fetch_add((batch.end_lsn - batch.start_lsn) as i64, Relaxed);
    stats.physical_bytes.fetch_add(batch.nbytes as i64, Relaxed);
}

#[pg_guard]
unsafe extern "C-unwind" fn flush_wal(tli: pg_sys::TimeLineID, end_lsn: pg_sys::XLogRecPtr) {
    unsafe { pg_sys::WalStorageNativeFlush(tli, end_lsn) };
    #[cfg(feature = "recovery-test")]
    external::after_startup_io("flush");
    let stats = shared();
    stats.flushes.fetch_add(1, Relaxed);
    if end_lsn.is_multiple_of(unsafe { pg_sys::wal_segment_size } as u64) {
        stats.segment_flushes.fetch_add(1, Relaxed);
    }
}

#[pg_guard]
unsafe extern "C-unwind" fn read_wal(request: *const pg_sys::WalStorageRead) {
    let nread = unsafe { pg_sys::WalStorageNativeRead(request) };
    if nread == pg_sys::XLOG_BLCKSZ as i32 {
        let stats = shared();
        stats.recovery_pages.fetch_add(1, Relaxed);
        if unsafe { (*request).fetching_checkpoint } {
            stats.checkpoint_pages.fetch_add(1, Relaxed);
        }
    }
}

#[pg_guard]
unsafe extern "C-unwind" fn finish_recovery(result: *const pg_sys::WalStorageRecovery) {
    let result = unsafe { &*result };
    let stats = shared();
    if let Some(probe) = &stats.probe {
        probe.finish_recovery(result);
    }
    stats.record_end.store(result.record_end, Relaxed);
    stats.insert_lsn.store(result.insert_lsn, Relaxed);
    stats.aborted_record.store(result.aborted_record, Relaxed);
    stats
        .missing_continuation
        .store(result.missing_continuation, Relaxed);
}

#[pg_guard]
pub extern "C-unwind" fn _PG_init() {
    if !unsafe { pg_sys::process_shared_preload_libraries_in_progress } {
        error!("pg_wspd must be loaded via shared_preload_libraries");
    }

    ipc::register_settings();
    #[cfg(feature = "recovery-test")]
    external::init_startup_fault();
    #[cfg(feature = "recovery-test")]
    if external::owner_test() || std::env::var_os("PG_WSPD_TEST_HANDOFF").is_some() {
        external::register();
        register_shared();
        return;
    }
    let provider = pg_sys::WalStorageProvider {
        api_version: pg_sys::WAL_STORAGE_API_VERSION,
        init_process: Some(ipc::init_process),
        write: Some(write_wal),
        flush: Some(flush_wal),
        read: Some(read_wal),
        finish_recovery: Some(finish_recovery),
    };
    unsafe { pg_sys::RegisterWalStorageProvider(&provider) };
    register_shared();
}

fn register_shared() {
    unsafe {
        // The provider table is copied, but PG19 retains the shmem callbacks.
        let callbacks =
            PgMemoryContexts::TopMemoryContext.palloc_struct::<pg_sys::ShmemCallbacks>();
        callbacks.write(pg_sys::ShmemCallbacks {
            request_fn: Some(request_shared),
            init_fn: Some(init_shared),
            ..Default::default()
        });
        pg_sys::RegisterShmemCallbacks(callbacks);
    }
}

#[pg_extern]
fn pg_wspd_wal_stats() -> TableIterator<
    'static,
    (
        name!(writes, i64),
        name!(logical_bytes, i64),
        name!(physical_bytes, i64),
        name!(flushes, i64),
        name!(segment_flushes, i64),
    ),
> {
    let stats = shared();
    TableIterator::once((
        stats.writes.load(Relaxed),
        stats.logical_bytes.load(Relaxed),
        stats.physical_bytes.load(Relaxed),
        stats.flushes.load(Relaxed),
        stats.segment_flushes.load(Relaxed),
    ))
}

#[pg_extern]
#[allow(
    clippy::type_complexity,
    reason = "pgrx needs the SQL column names and types in the function signature"
)]
fn pg_wspd_recovery_stats() -> TableIterator<
    'static,
    (
        name!(pages, i64),
        name!(checkpoint_pages, i64),
        name!(record_end, Option<String>),
        name!(insert_lsn, Option<String>),
        name!(aborted_record, Option<String>),
        name!(missing_continuation, Option<String>),
    ),
> {
    let stats = shared();
    let lsn = |value: &AtomicU64| {
        let pos = value.load(Relaxed);
        (pos != u64::from(pg_sys::InvalidXLogRecPtr)).then(|| format_lsn(pos))
    };
    TableIterator::once((
        stats.recovery_pages.load(Relaxed),
        stats.checkpoint_pages.load(Relaxed),
        lsn(&stats.record_end),
        lsn(&stats.insert_lsn),
        lsn(&stats.aborted_record),
        lsn(&stats.missing_continuation),
    ))
}
