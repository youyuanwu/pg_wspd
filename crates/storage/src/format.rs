//! Version 3 adds the upper 64 bits of the store ID before the manifest CRC.

use std::{
    fs::File,
    io::{self, ErrorKind},
    os::unix::fs::FileExt,
};

use super::StoreConfig;

const V2_SIZE: usize = 68;
const V3_SIZE: usize = 76;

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

pub(super) fn manifest(config: StoreConfig, end: u64, prefix_crc: u32) -> Vec<u8> {
    let upper = (config.store_id >> 64) as u64;
    let mut bytes = vec![0; 64];
    bytes[..8].copy_from_slice(if upper == 0 { b"WSPD0002" } else { b"WSPD0003" });
    bytes[8..16].copy_from_slice(&(config.store_id as u64).to_le_bytes());
    bytes[16..24].copy_from_slice(&config.system_id.to_le_bytes());
    bytes[24..28].copy_from_slice(&config.timeline.to_le_bytes());
    bytes[28..32].copy_from_slice(&config.segment_size.to_le_bytes());
    bytes[32..36].copy_from_slice(&config.block_size.to_le_bytes());
    bytes[36..44].copy_from_slice(&config.start_lsn.to_le_bytes());
    bytes[44..52].copy_from_slice(&config.capacity_bytes.to_le_bytes());
    bytes[52..60].copy_from_slice(&end.to_le_bytes());
    bytes[60..64].copy_from_slice(&prefix_crc.to_le_bytes());
    if upper != 0 {
        bytes.extend_from_slice(&upper.to_le_bytes());
    }
    bytes.extend_from_slice(&crc32fast::hash(&bytes).to_le_bytes());
    bytes
}

pub(super) fn read_manifest(file: &File, config: StoreConfig) -> io::Result<(u64, u32)> {
    let size = if config.store_id > u128::from(u64::MAX) {
        V3_SIZE
    } else {
        V2_SIZE
    };
    if file.metadata()?.len() != size as u64 {
        return Err(corrupt("invalid WAL manifest size"));
    }
    let mut bytes = vec![0; size];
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
