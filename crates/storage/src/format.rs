//! Version 1 uses little-endian integers and CRC32 for accidental corruption.

use std::{
    fs::File,
    io::{self, ErrorKind},
    os::unix::fs::FileExt,
};

use super::StoreConfig;

const MAGIC: &[u8; 8] = b"WSPD0001";
const MANIFEST_SIZE: usize = 68;
const HEADER_SIZE: usize = 16;
pub(super) const MAX_PAYLOAD: usize = 64 * 1024 - HEADER_SIZE;

fn corrupt(message: &'static str) -> io::Error {
    io::Error::new(ErrorKind::InvalidData, message)
}

fn read_exact(file: &File, offset: u64, bytes: &mut [u8]) -> io::Result<()> {
    file.read_exact_at(bytes, offset).map_err(|error| {
        if error.kind() == ErrorKind::UnexpectedEof {
            corrupt("truncated WAL store file")
        } else {
            error
        }
    })
}

pub(super) fn manifest(config: StoreConfig, end: u64, prefix_crc: u32) -> [u8; MANIFEST_SIZE] {
    let mut bytes = [0; MANIFEST_SIZE];
    bytes[..8].copy_from_slice(MAGIC);
    bytes[8..16].copy_from_slice(&config.store_id.to_le_bytes());
    bytes[16..24].copy_from_slice(&config.system_id.to_le_bytes());
    bytes[24..28].copy_from_slice(&config.timeline.to_le_bytes());
    bytes[28..32].copy_from_slice(&config.segment_size.to_le_bytes());
    bytes[32..36].copy_from_slice(&config.block_size.to_le_bytes());
    bytes[36..44].copy_from_slice(&config.start_lsn.to_le_bytes());
    bytes[44..52].copy_from_slice(&config.capacity_bytes.to_le_bytes());
    bytes[52..60].copy_from_slice(&end.to_le_bytes());
    bytes[60..64].copy_from_slice(&prefix_crc.to_le_bytes());
    let crc = crc32fast::hash(&bytes[..64]);
    bytes[64..].copy_from_slice(&crc.to_le_bytes());
    bytes
}

pub(super) fn read_manifest(file: &File, config: StoreConfig) -> io::Result<(u64, u32)> {
    if file.metadata()?.len() != MANIFEST_SIZE as u64 {
        return Err(corrupt("invalid WAL manifest size"));
    }
    let mut bytes = [0; MANIFEST_SIZE];
    read_exact(file, 0, &mut bytes)?;
    let end = u64::from_le_bytes(bytes[52..60].try_into().unwrap());
    let prefix_crc = u32::from_le_bytes(bytes[60..64].try_into().unwrap());
    if bytes != manifest(config, end, prefix_crc)
        || !(config.start_lsn..=config.start_lsn + config.capacity_bytes).contains(&end)
    {
        return Err(corrupt("invalid WAL manifest or mismatched configuration"));
    }
    Ok((end, prefix_crc))
}

pub(super) struct Frame {
    pub start: u64,
    offset: u64,
    len: u32,
    pub crc: u32,
}

impl Frame {
    pub fn end(&self) -> u64 {
        self.start + u64::from(self.len)
    }

    pub fn next_offset(&self) -> u64 {
        // Never append into the last 4 KiB sector of an acknowledged frame.
        (self.offset + HEADER_SIZE as u64 + u64::from(self.len)).next_multiple_of(4096)
    }

    fn checksum(&self, config: StoreConfig, data: &[u8]) -> u32 {
        let mut hasher = crc32fast::Hasher::new();
        hasher.update(&config.store_id.to_le_bytes());
        hasher.update(&config.system_id.to_le_bytes());
        hasher.update(&config.timeline.to_le_bytes());
        hasher.update(&self.start.to_le_bytes());
        hasher.update(&self.len.to_le_bytes());
        hasher.update(data);
        hasher.finalize()
    }

    pub fn append(
        file: &File,
        offset: u64,
        start: u64,
        config: StoreConfig,
        bytes: &[u8],
    ) -> io::Result<Self> {
        let mut frame = Self {
            start,
            offset,
            len: bytes.len() as u32,
            crc: 0,
        };
        frame.crc = frame.checksum(config, bytes);
        let mut header = [0; HEADER_SIZE];
        header[..8].copy_from_slice(&start.to_le_bytes());
        header[8..12].copy_from_slice(&frame.len.to_le_bytes());
        header[12..].copy_from_slice(&frame.crc.to_le_bytes());
        file.write_all_at(&header, offset)?;
        file.write_all_at(bytes, offset + HEADER_SIZE as u64)?;
        Ok(frame)
    }

    pub fn load(
        file: &File,
        offset: u64,
        start: u64,
        end: u64,
        config: StoreConfig,
        buffer: &mut [u8],
    ) -> io::Result<Self> {
        let mut header = [0; HEADER_SIZE];
        read_exact(file, offset, &mut header)?;
        let len = u32::from_le_bytes(header[8..12].try_into().unwrap());
        let segment = u64::from(config.segment_size);
        if header[..8] != start.to_le_bytes()
            || len == 0
            || len as usize > MAX_PAYLOAD
            || u64::from(len) > end - start
            || u64::from(len) > segment - start % segment
        {
            return Err(corrupt("invalid WAL frame range"));
        }
        let frame = Self {
            start,
            offset,
            len,
            crc: u32::from_le_bytes(header[12..].try_into().unwrap()),
        };
        frame.read(file, config, buffer)?;
        Ok(frame)
    }

    pub fn read<'a>(
        &self,
        file: &File,
        config: StoreConfig,
        buffer: &'a mut [u8],
    ) -> io::Result<&'a [u8]> {
        let data = &mut buffer[..self.len as usize];
        read_exact(file, self.offset + HEADER_SIZE as u64, data)?;
        if self.checksum(config, data) != self.crc {
            return Err(corrupt("WAL frame checksum mismatch"));
        }
        Ok(data)
    }
}
