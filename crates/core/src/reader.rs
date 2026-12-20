//! Validate a fixed bootstrap snapshot with PG19's record decoder, not startup redo.

use std::{
    ffi::{CStr, c_char, c_int},
    io::{self, ErrorKind},
    ptr,
};

use pg_wspd_protocol::{Client, Stage};
use pgrx::prelude::*;

use super::format_lsn;

type ReadRange<'a> = dyn FnMut(u64, &mut [u8]) -> io::Result<()> + 'a;

struct Source<'a> {
    read_range: &'a mut ReadRange<'a>,
    stage: Stage,
    failure: Option<io::Error>,
}

impl Source<'_> {
    fn read(&mut self, page: u64, required: c_int, buffer: &mut [u8]) -> io::Result<c_int> {
        let available = self.stage.end.saturating_sub(page).min(buffer.len() as u64);
        if !page.is_multiple_of(u64::from(pg_sys::XLOG_BLCKSZ))
            || page < self.stage.start()
            || required <= 0
            || available < required as u64
        {
            return Err(io::Error::new(
                ErrorKind::UnexpectedEof,
                format!("requested page {} outside bootstrap WAL", format_lsn(page)),
            ));
        }
        (self.read_range)(page, &mut buffer[..available as usize])?;
        let header = buffer.as_ptr().cast::<pg_sys::XLogPageHeaderData>();
        if unsafe { (&raw const (*header).xlp_tli).read_unaligned() }
            != self.stage.identity.timeline
        {
            return Err(io::Error::new(
                ErrorKind::InvalidData,
                "unexpected bootstrap WAL timeline",
            ));
        }
        // Only the bytes supplied by the service count towards PG's readLen.
        Ok(available as c_int)
    }
}

#[pg_guard]
unsafe extern "C-unwind" fn read_page(
    reader: *mut pg_sys::XLogReaderState,
    page: pg_sys::XLogRecPtr,
    required: c_int,
    _record: pg_sys::XLogRecPtr,
    buffer: *mut c_char,
) -> c_int {
    // PG owns an initially uninitialized XLOG_BLCKSZ buffer. Initialize it
    // before making a Rust slice and clear any previous final-page suffix.
    let len = pg_sys::XLOG_BLCKSZ as usize;
    let (source, bytes) = unsafe {
        let source = &mut *(*reader).private_data.cast::<Source<'_>>();
        (*reader).seg.ws_tli = source.stage.identity.timeline;
        buffer.write_bytes(0, len);
        (
            source,
            std::slice::from_raw_parts_mut(buffer.cast::<u8>(), len),
        )
    };
    match source.read(page, required, bytes) {
        Ok(n) => n,
        Err(error) => {
            source.failure = Some(error);
            pg_sys::XLogPageReadResult::XLREAD_FAIL
        }
    }
}

struct Reader(*mut pg_sys::XLogReaderState);

impl Drop for Reader {
    fn drop(&mut self) {
        unsafe { pg_sys::XLogReaderFree(self.0) };
    }
}

pub(super) fn validate(client: &mut Client, stage: Stage) -> io::Result<()> {
    validate_from(stage, "staged", |page, bytes| {
        client.read_staged(&stage, page, bytes)
    })
}

pub(super) fn validate_from(
    stage: Stage,
    kind: &str,
    mut read_range: impl FnMut(u64, &mut [u8]) -> io::Result<()>,
) -> io::Result<()> {
    let mut source = Source {
        read_range: &mut read_range,
        stage,
        failure: None,
    };
    let mut routine = pg_sys::XLogReaderRoutine {
        page_read: Some(read_page),
        ..Default::default()
    };
    // The reader borrows source only for synchronous callbacks, and is freed
    // before source goes out of scope. There are no segment file callbacks.
    let state = unsafe {
        pg_sys::XLogReaderAllocate(
            stage.identity.segment_size as c_int,
            ptr::null(),
            &mut routine,
            (&raw mut source).cast(),
        )
    };
    if state.is_null() {
        return Err(io::Error::other("cannot allocate bootstrap WAL reader"));
    }
    let _reader = Reader(state);
    unsafe { (*state).system_identifier = stage.identity.system_id };
    let mut message = ptr::null_mut();
    // The retained segment may begin with a continuation from a recycled file.
    let first = unsafe { pg_sys::XLogFindNextRecord(state, stage.start(), &mut message) };
    let mut records = 0u64;
    if first != u64::from(pg_sys::InvalidXLogRecPtr) {
        loop {
            let record = unsafe { pg_sys::XLogReadRecord(state, &mut message) };
            if record.is_null() || source.failure.is_some() {
                break;
            }
            records += 1;
            let (lsn, end) = unsafe { ((*state).ReadRecPtr, (*state).EndRecPtr) };
            if lsn < stage.checkpoint && end <= stage.checkpoint {
                continue;
            }
            if lsn != stage.checkpoint
                || end != stage.end
                || !unsafe { shutdown_checkpoint((*state).record, stage) }
            {
                return Err(io::Error::new(
                    ErrorKind::InvalidData,
                    format!("{kind} WAL does not match the bound shutdown checkpoint and end"),
                ));
            }
            log!(
                "pg_wspd decoded {records} {kind} WAL records over IPC through shutdown checkpoint {} ending at {}",
                format_lsn(lsn),
                format_lsn(end)
            );
            return Ok(());
        }
    }
    if let Some(error) = source.failure {
        return Err(error);
    }
    // PG owns this message until the next read or XLogReaderFree.
    let detail = if message.is_null() {
        "missing complete record".into()
    } else {
        unsafe { CStr::from_ptr(message) }.to_string_lossy()
    };
    Err(io::Error::new(
        ErrorKind::InvalidData,
        format!("invalid {kind} WAL: {detail}"),
    ))
}

unsafe fn shutdown_checkpoint(record: *const pg_sys::DecodedXLogRecord, stage: Stage) -> bool {
    let record = unsafe { &*record };
    let expected_len = size_of::<pg_sys::XLogRecord>()
        + size_of::<pg_sys::XLogRecordDataHeaderShort>()
        + size_of::<pg_sys::CheckPoint>();
    if u32::from(record.header.xl_rmid) != pg_sys::RmgrIds::RM_XLOG_ID
        || u32::from(record.header.xl_info) & !pg_sys::XLR_INFO_MASK
            != pg_sys::XLOG_CHECKPOINT_SHUTDOWN
        || record.header.xl_tot_len as usize != expected_len
        || record.main_data_len as usize != size_of::<pg_sys::CheckPoint>()
        || record.main_data.is_null()
    {
        return false;
    }
    // Read just the integer fields, not an entire untrusted struct with bools.
    let checkpoint = record.main_data.cast::<pg_sys::CheckPoint>();
    unsafe {
        (&raw const (*checkpoint).redo).read_unaligned() == stage.checkpoint
            && (&raw const (*checkpoint).ThisTimeLineID).read_unaligned() == stage.identity.timeline
            && (&raw const (*checkpoint).PrevTimeLineID).read_unaligned() == stage.identity.timeline
    }
}
