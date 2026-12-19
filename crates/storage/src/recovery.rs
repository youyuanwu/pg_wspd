use std::{
    fs::{self, File, OpenOptions},
    io::{self, ErrorKind, Read, Write},
    os::unix::fs::OpenOptionsExt,
};

use super::{WalStore, format, open_file, remove_if_present};

impl WalStore {
    pub(super) fn wal_directory(&self) -> io::Result<File> {
        OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW)
            .open(self.root.join("pg_wal"))
    }

    pub(super) fn tail_len(&self, end: u64) -> usize {
        (end % self.unit()).min(end - self.config.start_lsn) as usize
    }

    // Before extending a published segment, save the only acknowledged bytes
    // that can share a torn page/sector with an append. Even an aligned append
    // leaves a marker so recovery knows to discard the unpublished suffix.
    pub(super) fn protect_tail(&self, segment: &File) -> io::Result<()> {
        let mut bytes = vec![0; self.tail_len(self.durable)];
        if !bytes.is_empty() {
            let offset = self.offset(self.durable) - bytes.len() as u64;
            format::read_exact(segment, offset, &mut bytes)?;
            if Some(&crc32fast::hash(&bytes)) != self.blocks.last() {
                return Err(format::corrupt("invalid durable WAL tail"));
            }
        }
        self.save_tail(self.durable, &bytes)
    }

    pub(super) fn save_tail(&self, end: u64, bytes: &[u8]) -> io::Result<()> {
        let next = self.root.join("tail.next");
        let mut file = open_file(&next, true)?;
        let end = end.to_le_bytes();
        file.write_all(&end)?;
        file.write_all(&crc32fast::hash(&end).to_le_bytes())?;
        file.write_all(bytes)?;
        file.sync_all()?;
        fs::rename(next, self.root.join("tail"))?;
        self.directory.sync_all()
    }

    fn saved_tail(&self, end: u64) -> io::Result<Option<Vec<u8>>> {
        let file = match open_file(&self.root.join("tail"), false) {
            Ok(file) => file,
            Err(e) if e.kind() == ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(e),
        };
        let mut header = [0; 12];
        format::read_exact(&file, 0, &mut header)?;
        if header[8..] != crc32fast::hash(&header[..8]).to_le_bytes() {
            return Err(format::corrupt("invalid WAL tail journal end"));
        }
        let saved_end = u64::from_le_bytes(header[..8].try_into().unwrap());
        if saved_end < end {
            // A completed append or a resume not yet published.
            return Ok(None);
        }
        if saved_end != end
            || end == self.config.start_lsn
            || self.offset(end) == 0
            || file.metadata()?.len() != 12 + self.tail_len(end) as u64
        {
            return Err(format::corrupt("invalid WAL tail journal"));
        }
        let mut bytes = vec![0; self.tail_len(end)];
        format::read_exact(&file, 12, &mut bytes)?;
        Ok(Some(bytes))
    }

    pub(super) fn recover(&mut self, end: u64, expected_crc: u32) -> io::Result<()> {
        let directory = self.wal_directory()?;
        let tail = self.saved_tail(end)?;
        let disk_end = end - tail.as_ref().map_or(0, |bytes| bytes.len() as u64);
        let mut pos = self.config.start_lsn;
        let mut buffer = vec![0; 64 * 1024];
        while pos < disk_end {
            let file = self.segment(pos)?;
            let remaining = u64::from(self.config.segment_size) - self.offset(pos);
            let segment_end = pos + remaining.min(disk_end - pos);
            while pos < segment_end {
                let len = (segment_end - pos).min(buffer.len() as u64) as usize;
                format::read_exact(&file, self.offset(pos), &mut buffer[..len])?;
                self.index(pos, &buffer[..len]);
                pos += len as u64;
            }
        }
        if let Some(bytes) = &tail {
            self.index(disk_end, bytes);
        }
        if self.prefix.clone().finalize() != expected_crc {
            return Err(format::corrupt("WAL prefix does not match manifest"));
        }

        // Verify the reconstructed stream before replacing any live file.
        // Keep the journal through directory sync so recovery itself can crash.
        self.directory.sync_all()?;
        if let Some(bytes) = tail {
            let segment = self.segment(end - 1)?;
            let next = self.root.join("pg_wal/recover.next");
            remove_if_present(&next)?;
            let mut replacement = open_file(&next, true)?;
            let keep = self.offset(disk_end);
            if io::copy(&mut segment.take(keep), &mut replacement)? != keep {
                return Err(format::corrupt("short WAL segment during recovery"));
            }
            replacement.write_all(&bytes)?;
            replacement.set_len(u64::from(self.config.segment_size))?;
            replacement.sync_all()?;
            fs::rename(next, self.segment_path(end - 1))?;
        }
        self.remove_unpublished(end)?;
        directory.sync_all()
    }

    fn remove_unpublished(&self, end: u64) -> io::Result<()> {
        let start = self.config.start_lsn;
        let first = format::segment_name(self.config, start);
        let last = format::segment_name(self.config, start + self.config.capacity_bytes - 1);
        let published = (end > start).then(|| format::segment_name(self.config, end - 1));
        for entry in fs::read_dir(self.root.join("pg_wal"))? {
            let entry = entry?;
            let name = entry.file_name();
            let Some(name) = name.to_str() else { continue };
            if name.len() == 24
                && name
                    .bytes()
                    .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_lowercase())
                && u32::from_str_radix(&name[16..], 16).unwrap()
                    <= u32::MAX / self.config.segment_size
                && name >= first.as_str()
                && name <= last.as_str()
                && published.as_deref().is_none_or(|p| name > p)
            {
                fs::remove_file(entry.path())?;
            }
        }
        Ok(())
    }
}
