use std::{
    fs,
    io::{self, ErrorKind, Write},
};

use super::{WalStore, format, open_file};

// PG19 xlog_internal.h and xlogrecord.h, with MAXALIGN=8.
const SHORT_PAGE: u64 = 24;
const LONG_PAGE: u64 = 40;
const RECORD_HEADER: u32 = 24;
const MAX_RECORD: u32 = 1020 * 1024 * 1024;
// PG19 rmgrlist.h assigns 0..=21; custom resource managers start at 128.
const RESERVED_RMGR: std::ops::Range<u8> = 22..128;

/// Evidence from the recovery reader, not a classification of arbitrary I/O
/// errors. PostgreSQL must have verified the checkpoint, complete records
/// (including alignment and switch padding) and all available page headers.
#[derive(Clone, Copy, Debug)]
pub enum Stop {
    Complete,
    /// The reader requested real bytes beyond its fixed snapshot, with no
    /// decoding error. Supply xl_tot_len whenever all four bytes are present.
    Incomplete {
        previous_record: u64,
        record_start: u64,
        total_len: Option<u32>,
        first_unavailable: u64,
    },
}

#[derive(Clone, Copy, Debug)]
pub struct Recovery {
    pub timeline: u32,
    pub expected_durable_end: u64,
    pub record_end: u64,
    pub insert_lsn: u64,
    pub aborted_record: u64,
    pub missing_continuation: u64,
    pub stop: Stop,
}

fn invalid() -> io::Error {
    io::Error::new(
        ErrorKind::InvalidInput,
        "inconsistent WAL recovery boundary",
    )
}

impl WalStore {
    /// Only the trusted recovery coordinator may issue this after fencing
    /// writers. An incomplete record is never inferred from a failed read.
    pub fn resume(&mut self, recovery: Recovery) -> io::Result<()> {
        self.check_live()?;
        self.validate_stop(recovery)?;
        let end = recovery.insert_lsn;
        let crc = self.verify_snapshot(end)?;
        if end == self.durable {
            return Ok(());
        }
        self.prepare_resume(end)?;
        self.publish_end(end, crc)?;
        self.reload()?;
        self.fenced = false;
        Ok(())
    }

    fn validate_stop(&mut self, r: Recovery) -> io::Result<()> {
        let block = u64::from(self.config.block_size);
        let offset = r.record_end % block;
        if r.timeline != self.config.timeline
            || r.expected_durable_end != self.durable
            || self.written != self.durable
            || r.record_end <= self.config.start_lsn
            || r.record_end > r.insert_lsn
            || r.insert_lsn > self.durable
            || !r.record_end.is_multiple_of(8)
            || (offset != 0 && offset <= self.page_header_size(r.record_end - offset))
        {
            return Err(invalid());
        }
        let Stop::Incomplete {
            previous_record,
            record_start,
            total_len,
            first_unavailable,
        } = r.stop
        else {
            return if r.record_end == self.durable
                && r.aborted_record == 0
                && r.missing_continuation == 0
            {
                Ok(())
            } else {
                Err(invalid())
            };
        };

        let skip = if offset == 0 {
            self.page_header_size(r.record_end)
        } else {
            0
        };
        let previous_offset = previous_record % block;
        if first_unavailable != self.durable
            || !(self.config.start_lsn..r.record_end).contains(&previous_record)
            || !previous_record.is_multiple_of(8)
            || previous_offset < self.page_header_size(previous_record - previous_offset)
            || r.record_end - previous_record < u64::from(RECORD_HEADER)
            || record_start >= self.durable
            || r.record_end.checked_add(skip) != Some(record_start)
        {
            return Err(invalid());
        }
        // Retain earlier fragments for PG's OVERWRITE_CONTRECORD.
        let page = self.durable - self.durable % block;
        let expected = if page > record_start {
            (record_start, page, page)
        } else {
            (0, 0, r.record_end)
        };
        if (r.aborted_record, r.missing_continuation, r.insert_lsn) != expected {
            return Err(invalid());
        }
        if skip != 0 {
            self.check_page(r.record_end, 0)?;
        }
        if self.durable - record_start < 4 {
            return if total_len.is_none() {
                Ok(())
            } else {
                Err(invalid())
            };
        }
        let len = total_len
            .filter(|n| (RECORD_HEADER..=MAX_RECORD).contains(n))
            .ok_or_else(invalid)?;
        let mut header = [0; RECORD_HEADER as usize];
        let mut pos = record_start;
        let mut available = 0;
        while pos < self.durable {
            if pos.is_multiple_of(block) {
                pos += self.check_page(pos, len - available)?;
            }
            let n = (block - pos % block).min(self.durable - pos) as u32;
            if n >= len - available {
                // A complete record (even one with a bad CRC) isn't a torn tail.
                return Err(invalid());
            }
            if available < RECORD_HEADER {
                let end = (available + n).min(RECORD_HEADER);
                self.read(pos, &mut header[available as usize..end as usize])?;
            }
            available += n;
            pos += u64::from(n);
        }
        // Check only the header bytes that exist, even for a split header.
        let prev_bytes = available.saturating_sub(8).min(8) as usize;
        if header[..4] != len.to_ne_bytes()
            || header[8..8 + prev_bytes] != previous_record.to_ne_bytes()[..prev_bytes]
            || (available >= 18 && RESERVED_RMGR.contains(&header[17]))
        {
            return Err(invalid());
        }
        Ok(())
    }

    fn page_header_size(&self, page: u64) -> u64 {
        if self.offset(page) == 0 {
            LONG_PAGE
        } else {
            SHORT_PAGE
        }
    }

    fn check_page(&mut self, page: u64, remaining: u32) -> io::Result<u64> {
        let size = self.page_header_size(page);
        if self.durable - page < size {
            return Err(invalid());
        }
        let mut bytes = [0; LONG_PAGE as usize];
        self.read(page, &mut bytes[..size as usize])?;
        let long = size == LONG_PAGE;
        let flags = u16::from(remaining != 0) | (u16::from(long) << 1);
        if bytes[..2] != 0xD122u16.to_ne_bytes()
            || bytes[2..4] != flags.to_ne_bytes()
            || bytes[4..8] != self.config.timeline.to_ne_bytes()
            || bytes[8..16] != page.to_ne_bytes()
            || bytes[16..20] != remaining.to_ne_bytes()
            || (long
                && (bytes[24..32] != self.config.system_id.to_ne_bytes()
                    || bytes[32..36] != self.config.segment_size.to_ne_bytes()
                    || bytes[36..40] != self.config.block_size.to_ne_bytes()))
        {
            return Err(invalid());
        }
        Ok(size)
    }

    fn verify_snapshot(&mut self, end: u64) -> io::Result<u32> {
        let mut pos = self.config.start_lsn;
        let mut buffer = vec![0; 64 * 1024];
        let mut prefix = crc32fast::Hasher::new();
        while pos < self.durable {
            let n = (self.durable - pos).min(buffer.len() as u64) as usize;
            self.read(pos, &mut buffer[..n])?;
            prefix.update(&buffer[..end.saturating_sub(pos).min(n as u64) as usize]);
            pos += n as u64;
        }
        self.fenced = true;
        let manifest = open_file(&self.root.join("manifest"), false)?;
        if format::read_manifest(&manifest, self.config)?
            != (self.durable, self.prefix.clone().finalize())
        {
            return Err(format::corrupt("WAL manifest changed during recovery"));
        }
        self.fenced = false;
        Ok(prefix.finalize())
    }

    pub(super) fn prepare_resume(&mut self, end: u64) -> io::Result<()> {
        // At most the final page is superseded. Preserve it outside pg_wal
        // before touching the manifest, even across repeated cuts at one LSN.
        let mut suffix = vec![0; (self.durable - end) as usize];
        self.read(end, &mut suffix)?;
        let mut tail = vec![0; self.tail_len(end)];
        self.read(end - tail.len() as u64, &mut tail)?;
        self.fenced = true;
        let next = self.root.join("superseded.next");
        let mut file = open_file(&next, true)?;
        file.write_all(&suffix)?;
        file.sync_all()?;
        let name = format!("superseded.{end:016X}.{:016X}", self.durable);
        for index in 0u64.. {
            match fs::hard_link(&next, self.root.join(format!("{name}.{index}"))) {
                Err(e) if e.kind() == ErrorKind::AlreadyExists => continue,
                result => result?,
            }
            break;
        }
        fs::remove_file(next)?;
        self.directory.sync_all()?;
        // The old manifest ignores this earlier journal. The new manifest
        // uses it to replace the partial segment and zero its unused suffix.
        if self.offset(end) != 0 {
            self.save_tail(end, &tail)?;
        }
        Ok(())
    }
}
