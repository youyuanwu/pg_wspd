//! Test-only adapter. Postmaster reservations and synthetic live handoffs
//! are mutually exclusive. A pending reservation cannot enter recovery.

use std::{
    alloc::{GlobalAlloc, Layout, System},
    cell::Cell,
    ffi::{CStr, c_char, c_int},
    fs, io,
    io::Write,
    os::{
        fd::{AsRawFd, BorrowedFd},
        unix::fs::MetadataExt,
    },
    path::{Path, PathBuf},
    ptr::null_mut,
    sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering::SeqCst},
    time::{Duration, Instant},
};

use pg_wspd_protocol::{
    MAX_CLIENTS, MAX_PAYLOAD,
    external::{Binding, Client, Handoff, RECHECK},
    load_record,
};
use pgrx::prelude::*;

use super::{format_lsn, ipc, shared};

const _: () = assert!(pg_sys::WAL_STORAGE_RECOVERY_API_VERSION == 2);
const _: () = assert!(pg_sys::WAL_STORAGE_WRITER_API_VERSION == 2);
const _: () = assert!(MAX_PAYLOAD.is_multiple_of(pg_sys::XLOG_BLCKSZ as usize));
const _: () = assert!((pg_sys::WalSegMinSize as usize).is_multiple_of(MAX_PAYLOAD));

pub(super) struct State {
    handoff: Handoff,
    crash_replay_at: Option<u64>,
    writable: AtomicBool,
    fenced: AtomicBool,
    io: WriteStats,
}

#[derive(Default)]
struct WriteStats {
    rewrites: AtomicI64,
    split_batches: AtomicI64,
    backend_end: AtomicU64,
    writer_barriers: AtomicI64,
}

#[pg_extern]
fn pg_wspd_test_background_flush() -> bool {
    unsafe { pg_sys::XLogBackgroundFlush() }
}

// In a second backend, stop the switch inserter from recycling more buffers
// after its first eviction. The WAL writer can still acquire WALWriteLock
// and flush the completed pages. Never wait indefinitely if the fault misses.
#[pg_extern]
fn pg_wspd_test_hold_switch(after: i64) {
    let after = u64::try_from(after).expect("invalid switch position");
    let fenced = &state().fenced;
    // The PG macro naming this lock isn't exported by bindgen. Individual
    // locks have the same index in MainLWLockArray and the wait-event table.
    let index = (0..pg_sys::NUM_INDIVIDUAL_LWLOCKS)
        .find(|&id| unsafe {
            let name = pg_sys::GetLWLockIdentifier(pg_sys::PG_WAIT_LWLOCK, id as u16);
            !name.is_null() && CStr::from_ptr(name) == c"WALBufMapping"
        })
        .expect("missing WAL buffer mapping lock");
    let lock = unsafe { &raw mut (*pg_sys::MainLWLockArray.add(index as usize)).lock };
    let deadline = Instant::now() + Duration::from_secs(3);
    while unsafe { pg_sys::GetXLogWriteRecPtr() } <= after {
        pgrx::check_for_interrupts();
        if Instant::now() >= deadline {
            error!("timed out waiting for switch padding");
        }
        unsafe { pg_sys::pg_usleep(1000) };
    }
    unsafe { pg_sys::LWLockAcquire(lock, pg_sys::LWLockMode::LW_SHARED) };
    while !fenced.load(SeqCst) && Instant::now() < deadline {
        unsafe { pg_sys::pg_usleep(1000) };
    }
    unsafe { pg_sys::LWLockRelease(lock) };
    if !fenced.load(SeqCst) {
        error!("timed out waiting for the switch padding flush");
    }
}

#[pg_extern]
fn pg_wspd_test_io_unwind() {
    // Exercise the Rust failure path outside a PG critical section so a
    // second backend can observe the fence before core terminates the cluster.
    critical::<()>("unwind", |_| panic!("test unwind during external WAL I/O"));
}

#[derive(Clone, Copy, PartialEq)]
enum Loan {
    Write,
    Split,
    Flush,
}

#[global_allocator]
static ALLOCATOR: TestAllocator = TestAllocator;

struct TestAllocator;

thread_local! {
    static FAULT: Cell<Option<(Loan, usize)>> = const { Cell::new(None) };
    static FAIL_NTH: Cell<usize> = const { Cell::new(0) };
}

// Only the armed backend's selected IPC call can fail. Never allocate, log
// or unwind inside the allocator; let Rust's real OOM handler abort it.
unsafe impl GlobalAlloc for TestAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let n = FAIL_NTH.get();
        if n != 0 {
            FAIL_NTH.set(n - 1);
            if n == 1 {
                return std::ptr::null_mut();
            }
        }
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) }
    }
}

#[pg_extern]
fn pg_wspd_test_fail_alloc(point: &str) {
    if !cutover() {
        error!("allocation faults require the cutover adapter");
    }
    FAULT.set(Some(match point {
        "write" => (Loan::Write, 1),
        "split" => (Loan::Split, 1),
        "flush" => (Loan::Flush, 1),
        // Allow the loan's Rc, then fail constructing the lost-reply error.
        "flush_error" => (Loan::Flush, 2),
        _ => error!("unknown external WAL allocation fault"),
    }));
}

fn with_alloc_fault<T>(loan: Loan, request: impl FnOnce() -> T) -> T {
    let Some((target, n)) = FAULT.get() else {
        return request();
    };
    if target != loan {
        return request();
    }
    FAULT.set(None);
    FAIL_NTH.set(n);
    let result = request();
    FAIL_NTH.set(0);
    result
}

#[pg_extern]
fn pg_wspd_test_io() -> TableIterator<
    'static,
    (
        name!(rewrites, i64),
        name!(split_batches, i64),
        name!(writer_barriers, i64),
    ),
> {
    let io = &state().io;
    TableIterator::once((
        io.rewrites.load(SeqCst),
        io.split_batches.load(SeqCst),
        io.writer_barriers.load(SeqCst),
    ))
}

fn state() -> &'static State {
    shared()
        .external
        .as_ref()
        .expect("missing external WAL state")
}

struct RecoveryBatch {
    start: Option<u64>,
    data: Vec<u8>,
    coverage: Vec<u8>,
    reads: u64,
}

thread_local! {
    static CLIENT: Cell<Option<Client>> = const { Cell::new(None) };
    static WAIT_SET: Cell<*mut pg_sys::WaitEventSet> = const { Cell::new(null_mut()) };
    static RECOVERY_BATCH: Cell<Option<RecoveryBatch>> = const { Cell::new(None) };
    static CRASH_STARTUP_IO: Cell<Option<&'static str>> = const { Cell::new(None) };
}

pub(super) fn init_startup_fault() {
    if let Some(point) = std::env::var_os("PG_WSPD_TEST_CRASH_STARTUP_IO") {
        CRASH_STARTUP_IO.set(Some(match point.to_str() {
            Some("write") => "write",
            Some("flush") => "flush",
            _ => pg_sys::FATAL!("invalid startup WAL fault"),
        }));
    }
}

pub(super) fn after_startup_io(point: &str) {
    if unsafe { pg_sys::MyBackendType } == pg_sys::BackendType::B_STARTUP
        && CRASH_STARTUP_IO.get() == Some(point)
    {
        unsafe { libc::_exit(86) };
    }
}

pub(super) fn owner_test() -> bool {
    matches!(
        std::env::var("PG_WSPD_TEST_OWNER").as_deref(),
        Ok("1" | "cutover")
    )
}

fn cutover() -> bool {
    std::env::var_os("PG_WSPD_TEST_OWNER").as_deref() == Some(std::ffi::OsStr::new("cutover"))
}

pub(super) fn register() {
    if owner_test()
        && (std::env::var_os("PG_WSPD_TEST_HANDOFF").is_some()
            || std::env::var_os("PG_WSPD_TEST_LIVE").is_some())
    {
        pg_sys::FATAL!("external WAL reservation cannot use a test handoff or writer");
    }
    let incompatible = std::env::var("PG_WSPD_TEST_BAD_API");
    let provider = pg_sys::WalStorageRecoveryProvider {
        api_version: pg_sys::WAL_STORAGE_RECOVERY_API_VERSION
            + u32::from(incompatible.as_deref() == Ok("recovery")),
        require_binding: owner_test(),
        startup: Some(startup),
        read_page: Some(read_page),
        resume: Some(resume),
    };
    unsafe { pg_sys::RegisterWalStorageRecoveryProvider(&provider) };
    if cutover()
        || std::env::var_os("PG_WSPD_TEST_LIVE").as_deref() == Some(std::ffi::OsStr::new("1"))
    {
        let writer = pg_sys::WalStorageWriter {
            api_version: pg_sys::WAL_STORAGE_WRITER_API_VERSION
                + u32::from(incompatible.as_deref() == Ok("writer")),
            init_process: Some(init_process),
            write: Some(write),
            flush: Some(flush),
            oldest: Some(oldest),
            remove: Some(remove),
        };
        unsafe { pg_sys::RegisterWalStorageWriter(&writer) };
    }
}

pub(super) fn init() -> State {
    let crash_replay_at = std::env::var_os("PG_WSPD_TEST_CRASH_REPLAY_AT").map(|value| {
        value
            .to_str()
            .and_then(|s| s.parse().ok())
            .filter(|&lsn| lsn != 0)
            .unwrap_or_else(|| pg_sys::FATAL!("invalid crash replay position"))
    });
    let slots = unsafe { pg_sys::MaxBackends } as usize + pg_sys::NUM_AUXILIARY_PROCS as usize;
    if slots > MAX_CLIENTS {
        pg_sys::FATAL!(
            "pg_wspd needs {slots} external WAL clients; service limit is {MAX_CLIENTS}"
        );
    }
    let handoff = if owner_test() {
        ipc::start_external(cutover())
            .unwrap_or_else(|e| pg_sys::FATAL!("pg_wspd external WAL import: {e}"))
    } else {
        handoff().unwrap_or_else(|e| pg_sys::FATAL!("pg_wspd external startup: {e}"))
    };
    State {
        handoff,
        crash_replay_at,
        writable: AtomicBool::new(false),
        fenced: AtomicBool::new(false),
        io: WriteStats::default(),
    }
}

fn handoff() -> io::Result<Handoff> {
    if Binding::load_import(Path::new("."))?.is_some() {
        return Err(io::Error::other(
            "cannot use a test handoff with reserved WAL",
        ));
    }
    let path = PathBuf::from(
        std::env::var_os("PG_WSPD_TEST_HANDOFF")
            .ok_or_else(|| io::Error::other("missing recovery test handoff path"))?,
    );
    let (device, inode, handoff): (u64, u64, Handoff) =
        load_record(&path)?.ok_or_else(|| io::Error::other("missing recovery test handoff"))?;
    let data = fs::metadata(".")?;
    let id = handoff.binding.identity;
    let snap = handoff.snapshot;
    let size = u64::from(id.segment_size);
    handoff.binding.validate()?;
    if handoff.binding.pending.is_some()
        || (device, inode) != (data.dev(), data.ino())
        || id.system_id != unsafe { pg_sys::GetSystemIdentifier() }
        || id.segment_size != unsafe { pg_sys::wal_segment_size } as u32
        || id.block_size != pg_sys::XLOG_BLCKSZ
        || id.timeline != 1
        || snap.first_segno < handoff.binding.start_lsn / size
        || snap.first_segno >= snap.next_segno
        || snap.next_segno.checked_mul(size).is_none()
    {
        return Err(io::Error::other(
            "external WAL snapshot does not match PGDATA",
        ));
    }
    Ok(handoff)
}

fn prepare_wait(fd: BorrowedFd<'_>) {
    if !WAIT_SET.get().is_null() {
        return;
    }
    unsafe {
        let set = pg_sys::CreateWaitEventSet(null_mut(), 3);
        pg_sys::AddWaitEventToSet(
            set,
            pg_sys::WL_LATCH_SET,
            pg_sys::PGINVALID_SOCKET,
            pg_sys::MyLatch,
            null_mut(),
        );
        pg_sys::AddWaitEventToSet(
            set,
            pg_sys::WL_POSTMASTER_DEATH,
            pg_sys::PGINVALID_SOCKET,
            null_mut(),
            null_mut(),
        );
        pg_sys::AddWaitEventToSet(
            set,
            pg_sys::WL_SOCKET_READABLE,
            fd.as_raw_fd(),
            null_mut(),
            null_mut(),
        );
        WAIT_SET.set(set);
    }
}

fn wait(fd: BorrowedFd<'_>, remaining: Duration) -> io::Result<()> {
    let critical = unsafe { std::ptr::read_volatile(&raw const pg_sys::CritSectionCount) } != 0;
    if WAIT_SET.get().is_null() {
        // The initial attachment itself can need a wait.
        if critical {
            return Err(io::ErrorKind::NotConnected.into());
        }
        prepare_wait(fd);
    }
    let set = WAIT_SET.get();
    // Never reset the latch or process interrupts under WALWriteLock or
    // during retirement. As in WaitLatch, disable the latch for this wait.
    let latch =
        if critical || unsafe { pg_sys::MyBackendType } == pg_sys::BackendType::B_CHECKPOINTER {
            null_mut()
        } else {
            unsafe { pg_sys::ResetLatch(pg_sys::MyLatch) };
            pgrx::check_for_interrupts();
            unsafe { pg_sys::MyLatch }
        };
    let mut event = pg_sys::WaitEvent::default();
    let count = unsafe {
        pg_sys::ModifyWaitEvent(set, 0, pg_sys::WL_LATCH_SET, latch);
        pg_sys::WaitEventSetWait(
            set,
            remaining.min(RECHECK).as_millis() as _,
            &mut event,
            1,
            pg_sys::PG_WAIT_EXTENSION,
        )
    };
    if count > 0 && event.events & pg_sys::WL_POSTMASTER_DEATH != 0 {
        return Err(io::ErrorKind::BrokenPipe.into());
    }
    Ok(())
}

fn attach() {
    if unsafe { std::ptr::read_volatile(&raw const pg_sys::CritSectionCount) } != 0 {
        pg_sys::FATAL!("external WAL attachment inside a critical section");
    }
    let state = state();
    if state.fenced.load(SeqCst) {
        pg_sys::FATAL!("external WAL generation is fenced");
    }
    let kind = unsafe { pg_sys::MyBackendType };
    let role = unsafe { CStr::from_ptr(pg_sys::GetBackendTypeDesc(kind)) }.to_string_lossy();
    let mut handoff = state.handoff;
    let trace = std::env::var_os("PG_WSPD_TEST_ATTACH");
    if let Some(path) = &trace {
        let reject = fs::read_to_string(path)
            .unwrap_or_else(|e| pg_sys::FATAL!("cannot read external WAL attach fault: {e}"));
        if reject == role {
            // Send a stale claim over the real port without changing shared state.
            if handoff.binding.identity.generation <= 1 {
                pg_sys::FATAL!("external WAL attach fault requires a previous generation");
            }
            handoff.binding.identity.generation -= 1;
        }
    }
    let directory = ipc::directory();
    let client = match kind {
        pg_sys::BackendType::B_STARTUP => Client::startup(&directory, handoff, wait),
        pg_sys::BackendType::B_CHECKPOINTER => Client::checkpointer(&directory, handoff, wait),
        _ => Client::connect(&directory, handoff.binding.identity, handoff.server, wait),
    }
    .unwrap_or_else(|e| pg_sys::FATAL!("pg_wspd external WAL attach failed for {role}: {e}"));
    unsafe { pg_sys::before_shmem_exit(Some(release), 0.into()) };
    prepare_wait(client.notification_fd());
    CLIENT.set(Some(client));
    if trace.is_some() {
        log!(
            "pg_wspd external WAL ready for {role} pid {} generation {}",
            std::process::id(),
            handoff.binding.identity.generation
        );
    }
}

#[pg_guard]
unsafe extern "C-unwind" fn init_process() {
    // The startup port pins the ticket after core has checked the local inventory.
    if unsafe { pg_sys::MyBackendType } != pg_sys::BackendType::B_STARTUP {
        attach();
    }
}

#[pg_guard]
unsafe extern "C-unwind" fn startup(snapshot: *mut pg_sys::WalStorageSnapshot) -> bool {
    let handoff = state().handoff;
    let id = handoff.binding.identity;
    let snap = handoff.snapshot;
    attach();
    RECOVERY_BATCH.set(Some(RecoveryBatch {
        start: None,
        data: vec![0; MAX_PAYLOAD],
        coverage: vec![0; MAX_PAYLOAD / 8],
        reads: 0,
    }));
    let pinned = pg_sys::WalStorageSnapshot {
        id: snap.id,
        system_id: id.system_id,
        first: snap.first_segno * u64::from(id.segment_size),
        limit: snap.next_segno * u64::from(id.segment_size),
        through: snap.through,
    };
    unsafe { snapshot.write(pinned) };
    log!(
        "pg_wspd pinned external WAL snapshot {} through {} on server {}",
        pinned.id,
        format_lsn(pinned.through),
        handoff.server
    );
    true
}

#[pg_guard]
unsafe extern "C-unwind" fn read_page(page: u64, data: *mut c_char, coverage: *mut u8) -> c_int {
    // Page requests also occur during the coverage scan and prefetch. Only
    // completed redo, not the requested page address, can trigger this fault.
    if let Some(target) = state().crash_replay_at {
        let replayed = unsafe { pg_sys::GetXLogReplayRecPtr(std::ptr::null_mut()) };
        if replayed >= target {
            log!(
                "pg_wspd crashing startup after replay through {}",
                format_lsn(replayed)
            );
            unsafe { libc::_exit(86) };
        }
    }
    let len = pg_sys::XLOG_BLCKSZ as usize;
    // Every supported segment is a power of two >= 1 MiB. An aligned
    // batch fits in one segment, even for the last page of the snapshot.
    let offset = (page % MAX_PAYLOAD as u64) as usize;
    let start = page - offset as u64;
    let mut batch = RECOVERY_BATCH
        .take()
        .expect("external recovery batch missing");
    if batch.start != Some(start) {
        let size = unsafe { pg_sys::wal_segment_size } as u64;
        let mut client = CLIENT.take().expect("external recovery client missing");
        client
            .read(
                start / size,
                (start % size) as u32,
                &mut batch.data,
                &mut batch.coverage,
            )
            .unwrap_or_else(|e| {
                pg_sys::FATAL!("pg_wspd external WAL read at {}: {e}", format_lsn(start))
            });
        CLIENT.set(Some(client));
        batch.start = Some(start);
        batch.reads += 1;
    }
    let bytes = &batch.data[offset..offset + len];
    let bits = &batch.coverage[offset / 8..(offset + len) / 8];
    unsafe {
        data.cast::<u8>()
            .copy_from_nonoverlapping(bytes.as_ptr(), bytes.len());
        coverage.copy_from_nonoverlapping(bits.as_ptr(), bits.len());
    }
    RECOVERY_BATCH.set(Some(batch));
    len as c_int
}

#[pg_guard]
unsafe extern "C-unwind" fn resume(
    snapshot: u64,
    result: *const pg_sys::WalStorageRecovery,
) -> bool {
    let result = unsafe { &*result };
    let reads = RECOVERY_BATCH
        .take()
        .expect("external recovery batch missing")
        .reads;
    let mut client = CLIENT.take().expect("external recovery client missing");
    client
        .resume(result.insert_lsn)
        .unwrap_or_else(|e| pg_sys::FATAL!("pg_wspd external WAL resume failed: {e}"));
    CLIENT.set(Some(client));
    state().writable.store(true, SeqCst);
    log!(
        "pg_wspd resumed external snapshot {snapshot}: record {}, insert {}, aborted {}, missing {}, read batches {reads}",
        format_lsn(result.record_end),
        format_lsn(result.insert_lsn),
        format_lsn(result.aborted_record),
        format_lsn(result.missing_continuation)
    );
    true
}

struct FenceOnFailure(&'static AtomicBool);

impl Drop for FenceOnFailure {
    fn drop(&mut self) {
        self.0.store(true, SeqCst);
    }
}

// PostgreSQL owns the PANIC. After fencing, emit one bounded diagnostic
// without entering its error machinery or allocating a formatted String.
#[cold]
fn report_failure(op: &str, reason: std::fmt::Arguments<'_>) {
    let mut line = [0u8; 512];
    let mut out = &mut line[..511];
    let _ = write!(
        out,
        "pg_wspd[{}] external WAL {op}: {reason}",
        std::process::id()
    );
    let len = 511 - out.len();
    for byte in &mut line[..len] {
        if byte.is_ascii_control() {
            *byte = b' ';
        }
    }
    line[len] = b'\n';
    // Best effort only; a logging failure cannot change the callback result.
    unsafe { libc::write(libc::STDERR_FILENO, line.as_ptr().cast(), len + 1) };
}

// Fence even on Rust unwinding, before pg_guard converts a panic into a
// PostgreSQL error. Ordinary failures return zero to core without a retry.
fn critical<T>(
    op: &'static str,
    operation: impl FnOnce(&mut Client) -> io::Result<T>,
) -> Option<T> {
    let state = state();
    let guard = FenceOnFailure(&state.fenced);
    let reason = if !state.writable.load(SeqCst) {
        "generation not writable"
    } else if state.fenced.load(SeqCst) {
        "generation already fenced"
    } else if let Some(mut client) = CLIENT.take() {
        let result = operation(&mut client);
        CLIENT.set(Some(client));
        match result {
            Ok(value) if !state.fenced.load(SeqCst) => {
                std::mem::forget(guard);
                return Some(value);
            }
            Ok(_) => "generation fenced during request",
            Err(error) => {
                drop(guard);
                if let Some(errno) = error.raw_os_error() {
                    report_failure(op, format_args!("{:?} errno={errno}", error.kind()));
                } else {
                    report_failure(op, format_args!("{:?}: {error}", error.kind()));
                }
                return None;
            }
        }
    } else {
        "missing client"
    };
    drop(guard);
    report_failure(op, format_args!("{reason}"));
    None
}

#[pg_guard]
unsafe extern "C-unwind" fn write(request: *const pg_sys::WalStorageWrite, stable: usize) -> usize {
    let request = unsafe { &*request };
    // Core verified the stable prefix; never borrow the unfinished suffix.
    let image = unsafe { std::slice::from_raw_parts(request.pages.cast::<u8>(), stable) };
    critical("write", |client| {
        let mut offset = request.offset;
        for part in image.chunks(MAX_PAYLOAD) {
            // Checkpoint cleanup can fence us while an earlier chunk is in flight.
            if state().fenced.load(SeqCst) {
                return Err(io::ErrorKind::NotConnected.into());
            }
            let suffix = if part.len() < MAX_PAYLOAD {
                (request.nbytes - stable) as u32
            } else {
                0
            };
            let loan = if offset == request.offset {
                Loan::Write
            } else {
                Loan::Split
            };
            with_alloc_fault(loan, || client.write(request.segno, offset, part, suffix))?;
            offset += part.len() as u32;
        }
        after_startup_io("write");
        let io = &state().io;
        if request.start_lsn > request.end_lsn - stable as u64 {
            io.rewrites.fetch_add(1, SeqCst);
        }
        if stable > MAX_PAYLOAD {
            io.split_batches.fetch_add(1, SeqCst);
        }
        // WALWriteLock serializes these callbacks. Any intervening write
        // by the WAL writer itself disqualifies a flush-only observation.
        let backend = unsafe { pg_sys::MyBackendType } == pg_sys::BackendType::B_BACKEND;
        io.backend_end
            .store(if backend { request.end_lsn } else { 0 }, SeqCst);
        Ok(stable)
    })
    .unwrap_or(0)
}

#[pg_guard]
unsafe extern "C-unwind" fn flush(_tli: pg_sys::TimeLineID, through: u64) -> u64 {
    critical("flush", |client| {
        with_alloc_fault(Loan::Flush, || client.flush(through))
    })
    .map_or(0, |snapshot| {
        after_startup_io("flush");
        let io = &state().io;
        if io.backend_end.swap(0, SeqCst) == snapshot.through
            && unsafe { pg_sys::MyBackendType } == pg_sys::BackendType::B_WAL_WRITER
        {
            io.writer_barriers.fetch_add(1, SeqCst);
        }
        snapshot.through
    })
}

#[pg_guard]
unsafe extern "C-unwind" fn oldest(_tli: pg_sys::TimeLineID) -> u64 {
    critical("oldest", Client::status).map_or(0, |snapshot| snapshot.first_segno)
}

#[pg_guard]
unsafe extern "C-unwind" fn remove(_tli: pg_sys::TimeLineID, segno: u64) -> u64 {
    critical("remove", |client| client.remove(segno)).unwrap_or(0)
}

#[pg_guard]
unsafe extern "C-unwind" fn release(_code: i32, _arg: pg_sys::Datum) {
    let set = WAIT_SET.replace(null_mut());
    if !set.is_null() {
        unsafe { pg_sys::FreeWaitEventSet(set) };
    }
    drop(RECOVERY_BATCH.take());
    drop(CLIENT.take());
}
