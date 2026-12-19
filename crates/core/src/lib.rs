use std::ffi::c_void;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering::Relaxed};

use pgrx::{PgMemoryContexts, prelude::*};

pgrx::pg_module_magic!(name, version);

const _: () = assert!(pg_sys::WAL_STORAGE_API_VERSION == 2);

#[derive(Default)]
struct Counters {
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
static mut COUNTERS: *mut Counters = std::ptr::null_mut();

#[pg_guard]
unsafe extern "C-unwind" fn request_shared(_arg: *mut c_void) {
    let options = pg_sys::ShmemStructOpts {
        name: c"pg_wspd WAL counters".as_ptr(),
        size: size_of::<Counters>()
            .try_into()
            .expect("counter size overflow"),
        alignment: align_of::<Counters>(),
        ptr: (&raw mut COUNTERS).cast(),
    };
    unsafe { pg_sys::ShmemRequestStructWithOpts(&options) };
}

#[pg_guard]
unsafe extern "C-unwind" fn init_shared(_arg: *mut c_void) {
    unsafe { COUNTERS.write(Counters::default()) };
}

fn counters() -> &'static Counters {
    // Shared memory lives for this process's lifetime; all fields are atomic.
    unsafe { COUNTERS.as_ref() }.expect("pg_wspd shared counters are not initialized")
}

#[pg_guard]
unsafe extern "C-unwind" fn write_wal(request: *const pg_sys::WalStorageWrite) {
    unsafe { pg_sys::WalStorageNativeWrite(request) };
    // Only the LSN range is new WAL. Do not read or retain the page buffer.
    let batch = unsafe { &*request };
    let stats = counters();
    stats.writes.fetch_add(1, Relaxed);
    stats
        .logical_bytes
        .fetch_add((batch.end_lsn - batch.start_lsn) as i64, Relaxed);
    stats.physical_bytes.fetch_add(batch.nbytes as i64, Relaxed);
}

#[pg_guard]
unsafe extern "C-unwind" fn flush_wal(tli: pg_sys::TimeLineID, end_lsn: pg_sys::XLogRecPtr) {
    unsafe { pg_sys::WalStorageNativeFlush(tli, end_lsn) };
    let stats = counters();
    stats.flushes.fetch_add(1, Relaxed);
    if end_lsn.is_multiple_of(unsafe { pg_sys::wal_segment_size } as u64) {
        stats.segment_flushes.fetch_add(1, Relaxed);
    }
}

#[pg_guard]
unsafe extern "C-unwind" fn read_wal(request: *const pg_sys::WalStorageRead) {
    let nread = unsafe { pg_sys::WalStorageNativeRead(request) };
    if nread == pg_sys::XLOG_BLCKSZ as i32 {
        let stats = counters();
        stats.recovery_pages.fetch_add(1, Relaxed);
        if unsafe { (*request).fetching_checkpoint } {
            stats.checkpoint_pages.fetch_add(1, Relaxed);
        }
    }
}

#[pg_guard]
unsafe extern "C-unwind" fn finish_recovery(result: *const pg_sys::WalStorageRecovery) {
    let result = unsafe { &*result };
    let stats = counters();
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

    let provider = pg_sys::WalStorageProvider {
        api_version: pg_sys::WAL_STORAGE_API_VERSION,
        write: Some(write_wal),
        flush: Some(flush_wal),
        read: Some(read_wal),
        finish_recovery: Some(finish_recovery),
    };
    unsafe {
        // The provider table is copied, but PG19 retains the shmem callbacks.
        pg_sys::RegisterWalStorageProvider(&provider);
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
    let stats = counters();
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
    let stats = counters();
    let lsn = |value: &AtomicU64| {
        let pos = value.load(Relaxed);
        (pos != u64::from(pg_sys::InvalidXLogRecPtr))
            .then(|| format!("{:X}/{:08X}", pos >> 32, pos as u32))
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
