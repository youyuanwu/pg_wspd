//! Recovery-only adapter. The test coordinator owns the generation and
//! supplies a one-shot handoff for a disposable, segment-free PGDATA.

use std::{
    cell::Cell,
    ffi::{c_char, c_int},
    fs, io,
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
};

use pg_wspd_protocol::{
    external::{Client, Handoff},
    load_record,
};
use pgrx::prelude::*;

use super::{format_lsn, ipc};

const _: () = assert!(pg_sys::WAL_STORAGE_RECOVERY_API_VERSION == 1);

thread_local! {
    static CLIENT: Cell<Option<Client>> = const { Cell::new(None) };
}

pub(super) fn register() {
    let provider = pg_sys::WalStorageRecoveryProvider {
        api_version: pg_sys::WAL_STORAGE_RECOVERY_API_VERSION,
        startup: Some(startup),
        read_page: Some(read_page),
        resume: Some(resume),
    };
    unsafe { pg_sys::RegisterWalStorageRecoveryProvider(&provider) };
}

fn attach() -> io::Result<(Client, pg_sys::WalStorageSnapshot)> {
    for marker in [
        pg_wspd_protocol::Binding::PENDING,
        pg_wspd_protocol::Binding::COMPLETED,
    ] {
        if Path::new(marker).try_exists()? {
            return Err(io::Error::other(
                "cannot recover a staged cluster as external WAL",
            ));
        }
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
    if (device, inode) != (data.dev(), data.ino())
        || id.system_id != unsafe { pg_sys::GetSystemIdentifier() }
        || id.segment_size != unsafe { pg_sys::wal_segment_size } as u32
        || id.block_size != pg_sys::XLOG_BLCKSZ
        || id.timeline != 1
        || snap.first_segno.checked_mul(size) != Some(handoff.binding.start_lsn)
    {
        return Err(io::Error::other(
            "external WAL snapshot does not match PGDATA",
        ));
    }
    let snapshot = pg_sys::WalStorageSnapshot {
        id: snap.id,
        system_id: id.system_id,
        first: handoff.binding.start_lsn,
        limit: snap
            .next_segno
            .checked_mul(size)
            .ok_or_else(|| io::Error::other("invalid external WAL bounds"))?,
        through: snap.through,
    };
    Ok((
        Client::startup(&ipc::directory(), handoff, ipc::wait)?,
        snapshot,
    ))
}

#[pg_guard]
unsafe extern "C-unwind" fn startup(snapshot: *mut pg_sys::WalStorageSnapshot) -> bool {
    let (client, pinned) =
        attach().unwrap_or_else(|e| pg_sys::FATAL!("pg_wspd external startup: {e}"));
    unsafe {
        pg_sys::before_shmem_exit(Some(release), 0.into());
        snapshot.write(pinned);
    }
    CLIENT.set(Some(client));
    log!(
        "pg_wspd pinned external WAL snapshot {} through {}",
        pinned.id,
        format_lsn(pinned.through)
    );
    true
}

#[pg_guard]
unsafe extern "C-unwind" fn read_page(page: u64, data: *mut c_char, coverage: *mut u8) -> c_int {
    let len = pg_sys::XLOG_BLCKSZ as usize;
    let size = unsafe { pg_sys::wal_segment_size } as u64;
    let mut client = CLIENT.take().expect("external recovery client missing");
    unsafe {
        data.write_bytes(0, len);
        coverage.write_bytes(0, len / 8);
        client.read(
            page / size,
            (page % size) as u32,
            std::slice::from_raw_parts_mut(data.cast(), len),
            std::slice::from_raw_parts_mut(coverage, len / 8),
        )
    }
    .unwrap_or_else(|e| pg_sys::FATAL!("pg_wspd external WAL read at {}: {e}", format_lsn(page)));
    CLIENT.set(Some(client));
    len as c_int
}

#[pg_guard]
unsafe extern "C-unwind" fn resume(
    snapshot: u64,
    result: *const pg_sys::WalStorageRecovery,
) -> bool {
    let result = unsafe { &*result };
    let mut client = CLIENT.take().expect("external recovery client missing");
    client
        .resume(result.insert_lsn)
        .unwrap_or_else(|e| pg_sys::FATAL!("pg_wspd external WAL resume failed: {e}"));
    log!(
        "pg_wspd resumed external snapshot {snapshot}: record {}, insert {}, aborted {}, missing {}",
        format_lsn(result.record_end),
        format_lsn(result.insert_lsn),
        format_lsn(result.aborted_record),
        format_lsn(result.missing_continuation)
    );
    true
}

#[pg_guard]
unsafe extern "C-unwind" fn release(_code: i32, _arg: pg_sys::Datum) {
    drop(CLIENT.take());
}
