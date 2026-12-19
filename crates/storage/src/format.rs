//! Version 2 has a separate little-endian manifest and native WAL segments.

use std::{
    fs::File,
    io::{self, ErrorKind},
    os::unix::fs::FileExt,
};

use super::StoreConfig;

const MAGIC: &[u8; 8] = b"WSPD0002";
const MANIFEST_SIZE: usize = 68;

pub(super) fn corrupt(message: &'static str) -> io::Error {
    io::Error::new(ErrorKind::InvalidData, message)
}

pub(super) fn read_exact(file: &File, offset: u64, bytes: &mut [u8]) -> io::Result<()> {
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

/// PostgreSQL XLogFileName: the segment index restarts every 4 GiB.
pub(super) fn segment_name(config: StoreConfig, lsn: u64) -> String {
    let log = lsn >> 32;
    let index = (lsn as u32) / config.segment_size;
    format!("{:08X}{log:08X}{index:08X}", config.timeline)
}
