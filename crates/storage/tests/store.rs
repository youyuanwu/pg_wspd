use std::{
    fs::{self, File},
    io::ErrorKind,
    os::unix::fs::FileExt,
};

use pg_wspd_storage::{StoreConfig, WalStore};

const SEGMENT: u32 = 1 << 20;
const START: u64 = SEGMENT as u64 * 5;
const FIRST: &str = "pg_wal/000000010000000000000005";
const CONFIG: StoreConfig = StoreConfig {
    store_id: 42,
    system_id: 12345,
    timeline: 1,
    segment_size: SEGMENT,
    block_size: 8192,
    start_lsn: START,
    capacity_bytes: 2 * SEGMENT as u64,
};

fn bytes(store: &mut WalStore, lsn: u64, len: usize) -> Vec<u8> {
    let mut out = vec![0; len];
    store.read(lsn, &mut out).unwrap();
    out
}

#[test]
fn ordered_writes_and_group_flush_across_segments() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("store");
    let mut wal = WalStore::create(&path, CONFIG).unwrap();
    let boundary = START + u64::from(SEGMENT);
    let first: Vec<_> = (0..SEGMENT).map(|i| (i % 251) as u8).collect();
    wal.write(START, &first[..301]).unwrap();
    wal.flush(START + 301).unwrap();
    wal.write(START + 301, &first[301..]).unwrap();
    assert_eq!(wal.durable_end(), START + 301);
    assert_eq!(bytes(&mut wal, START, first.len()), first);
    wal.write(boundary, b"second").unwrap();
    wal.write(boundary + 6, b" segment").unwrap();
    assert_eq!(wal.flush(boundary + 6).unwrap(), boundary + 14);
    assert_eq!(wal.flush(boundary).unwrap(), boundary + 14);
    drop(wal);

    assert_eq!(fs::read(path.join(FIRST)).unwrap(), first);
    let second = fs::read(path.join("pg_wal/000000010000000000000006")).unwrap();
    assert_eq!(second.len(), SEGMENT as usize);
    assert_eq!(&second[..14], b"second segment");
    assert!(second[14..].iter().all(|&byte| byte == 0));

    let mut wal = WalStore::open(path, CONFIG).unwrap();
    let mut expected = first[299..].to_vec();
    expected.extend_from_slice(b"second seg");
    assert_eq!(bytes(&mut wal, START + 299, expected.len()), expected);
    assert_eq!(wal.written_end(), boundary + 14);
}

#[test]
fn native_names_and_offsets_roll_over_at_four_gib() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("store");
    let start = (1u64 << 32) - 2;
    let config = StoreConfig {
        timeline: 0xab,
        start_lsn: start,
        segment_size: 16 << 20,
        ..CONFIG
    };
    let mut wal = WalStore::create(&path, config).unwrap();
    wal.write(start, b"ab").unwrap();
    wal.flush(start + 2).unwrap();
    wal.write(start + 2, b"cd").unwrap();
    wal.flush(start + 4).unwrap();
    drop(wal);
    let first = File::open(path.join("pg_wal/000000AB00000000000000FF")).unwrap();
    assert_eq!(first.metadata().unwrap().len(), 16 << 20);
    let mut buf = [0; 3];
    first.read_exact_at(&mut buf, (16 << 20) - 3).unwrap();
    assert_eq!(&buf, b"\0ab");
    let second = File::open(path.join("pg_wal/000000AB0000000100000000")).unwrap();
    second.read_exact_at(&mut buf, 0).unwrap();
    assert_eq!(&buf, b"cd\0");
    let mut wal = WalStore::open(path, config).unwrap();
    assert_eq!(bytes(&mut wal, start + 1, 3), b"bcd");
}

#[test]
fn invalid_ranges_and_capacity_do_not_mutate_the_stream() {
    let temp = tempfile::tempdir().unwrap();
    let start = START - 2;
    let config = StoreConfig {
        start_lsn: start,
        capacity_bytes: 4,
        ..CONFIG
    };
    let mut wal = WalStore::create(temp.path().join("store"), config).unwrap();
    for (at, data) in [(start, &b""[..]), (start + 1, b"a"), (start, b"abc")] {
        assert_eq!(
            wal.write(at, data).unwrap_err().kind(),
            ErrorKind::InvalidInput
        );
    }
    wal.write(start, b"ab").unwrap();
    assert!(wal.write(start, b"ab").is_err());
    assert!(wal.flush(START + 1).is_err());
    assert_eq!(
        wal.write(START, b"cde").unwrap_err().kind(),
        ErrorKind::StorageFull
    );
    assert_eq!(
        wal.read(START, &mut [0]).unwrap_err().kind(),
        ErrorKind::UnexpectedEof
    );
    assert!(wal.read(u64::MAX, &mut [0]).is_err());
    assert!(wal.read(start - 1, &mut [0]).is_err());
    assert_eq!(wal.durable_end(), start);
    wal.write(START, b"cd").unwrap();
    wal.flush(START + 2).unwrap();
    assert_eq!(bytes(&mut wal, start, 4), b"abcd");
}

#[test]
fn initialization_and_reopen_require_exclusive_matching_identity() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("store");
    for config in [
        StoreConfig {
            timeline: 0,
            ..CONFIG
        },
        StoreConfig {
            segment_size: SEGMENT + 1,
            ..CONFIG
        },
        StoreConfig {
            block_size: 0,
            ..CONFIG
        },
        StoreConfig {
            start_lsn: u64::MAX,
            ..CONFIG
        },
    ] {
        assert!(WalStore::create(&path, config).is_err());
    }
    assert!(!path.exists());
    let wal = WalStore::create(&path, CONFIG).unwrap();
    assert!(WalStore::create(&path, CONFIG).is_err());
    assert!(matches!(WalStore::open(&path, CONFIG), Err(e) if e.kind() == ErrorKind::WouldBlock));
    drop(wal);
    for config in [
        StoreConfig {
            store_id: 99,
            ..CONFIG
        },
        StoreConfig {
            system_id: 99,
            ..CONFIG
        },
        StoreConfig {
            timeline: 2,
            ..CONFIG
        },
        StoreConfig {
            block_size: 4096,
            ..CONFIG
        },
        StoreConfig {
            capacity_bytes: 1,
            ..CONFIG
        },
    ] {
        assert!(WalStore::open(&path, config).is_err());
    }
    WalStore::open(&path, CONFIG).unwrap();
}

#[test]
fn manifest_checks_the_entire_128_bit_store_id() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("store");
    let mut config = StoreConfig {
        store_id: (1 << 127) | CONFIG.store_id,
        ..CONFIG
    };
    let mut store = WalStore::create(&path, config).unwrap();
    store.write(config.start_lsn, b"abc").unwrap();
    store.flush(config.start_lsn + 3).unwrap();
    drop(store);
    let mut recovered = WalStore::open(&path, config).unwrap();
    assert_eq!(bytes(&mut recovered, config.start_lsn, 3), b"abc");
    drop(recovered);
    config.store_id ^= 1 << 100;
    for wrong in [config, CONFIG] {
        assert!(
            matches!(WalStore::open(&path, wrong), Err(e) if e.kind() == ErrorKind::InvalidData)
        );
    }
}

#[test]
fn legacy_store_is_rejected_before_touching_its_data() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("store");
    drop(WalStore::create(&path, CONFIG).unwrap());
    let mut old = fs::read(path.join("manifest")).unwrap();
    old[..8].copy_from_slice(b"WSPD0001");
    let crc = crc32fast::hash(&old[..64]);
    old[64..].copy_from_slice(&crc.to_le_bytes());
    fs::write(path.join("manifest"), &old).unwrap();
    fs::write(path.join("wal"), b"legacy").unwrap();
    fs::remove_dir(path.join("pg_wal")).unwrap();
    assert!(matches!(WalStore::open(&path, CONFIG), Err(e) if e.kind() == ErrorKind::InvalidData));
    assert_eq!(fs::read(path.join("manifest")).unwrap(), old);
    assert_eq!(fs::read(path.join("wal")).unwrap(), b"legacy");
}

#[test]
fn corrupt_durable_prefix_is_not_an_end_of_wal() {
    for (name, offset) in [(FIRST, 0), (FIRST, 7), ("manifest", 52)] {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("store");
        let mut wal = WalStore::create(&path, CONFIG).unwrap();
        wal.write(START, b"first").unwrap();
        wal.flush(START + 5).unwrap();
        wal.write(START + 5, b"later").unwrap();
        wal.flush(START + 10).unwrap();
        let file = File::options()
            .read(true)
            .write(true)
            .open(path.join(name))
            .unwrap();
        let mut byte = [0];
        file.read_exact_at(&mut byte, offset).unwrap();
        file.write_all_at(&[!byte[0]], offset).unwrap();
        if name == FIRST && offset == 7 {
            assert_eq!(
                wal.read(START, &mut [0]).unwrap_err().kind(),
                ErrorKind::InvalidData
            );
            assert!(wal.write(START + 10, b"!").is_err());
        }
        drop(wal);
        let manifest = fs::read(path.join("manifest")).unwrap();
        assert!(
            matches!(WalStore::open(&path, CONFIG), Err(e) if e.kind() == ErrorKind::InvalidData)
        );
        assert_eq!(fs::read(path.join("manifest")).unwrap(), manifest);
    }
}

#[test]
fn stale_segment_cannot_replace_published_bytes() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("store");
    let mut wal = WalStore::create(&path, CONFIG).unwrap();
    wal.write(START, b"old").unwrap();
    drop(wal);
    let stale = fs::read(path.join(FIRST)).unwrap();

    let mut wal = WalStore::open(&path, CONFIG).unwrap();
    wal.write(START, b"new").unwrap();
    wal.flush(START + 3).unwrap();
    drop(wal);
    fs::write(path.join(FIRST), stale).unwrap();
    assert!(matches!(WalStore::open(path, CONFIG), Err(e) if e.kind() == ErrorKind::InvalidData));
}

#[test]
fn publication_failure_fences_until_recovery() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("store");
    let mut wal = WalStore::create(&path, CONFIG).unwrap();
    wal.write(START, b"prefix").unwrap();
    wal.flush(START + 6).unwrap();
    wal.write(START + 6, b"tail").unwrap();
    fs::write(path.join("manifest.next"), b"interrupted").unwrap();
    assert!(wal.flush(START + 10).is_err());
    assert_eq!(wal.durable_end(), START + 6);
    assert!(wal.write(START + 10, b"!").is_err());
    assert!(wal.flush(START + 6).is_err());
    drop(wal);
    let mut wal = WalStore::open(&path, CONFIG).unwrap();
    assert_eq!(wal.written_end(), START + 6);
    assert_eq!(bytes(&mut wal, START, 6), b"prefix");
    File::options()
        .write(true)
        .open(path.join(FIRST))
        .unwrap()
        .set_len(3)
        .unwrap();
    drop(wal);
    assert!(matches!(WalStore::open(path, CONFIG), Err(e) if e.kind() == ErrorKind::InvalidData));
}

#[test]
fn recovery_restores_only_the_protected_tail_and_removes_unpublished_segments() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("store");
    let mut wal = WalStore::create(&path, CONFIG).unwrap();
    let len = CONFIG.block_size as usize + 37;
    wal.write(START, &vec![11; len]).unwrap();
    wal.flush(START + len as u64).unwrap();
    wal.write(START + len as u64, &vec![22; SEGMENT as usize - len])
        .unwrap();
    wal.write(START + u64::from(SEGMENT), b"future").unwrap();
    drop(wal);
    let file = File::options().write(true).open(path.join(FIRST)).unwrap();
    file.write_all_at(&[0; 37], u64::from(CONFIG.block_size))
        .unwrap();
    file.write_all_at(&[0], 1).unwrap();
    assert!(matches!(WalStore::open(&path, CONFIG), Err(e) if e.kind() == ErrorKind::InvalidData));
    assert!(path.join("tail").exists());
    file.write_all_at(&[11], 1).unwrap();
    let mut wal = WalStore::open(&path, CONFIG).unwrap();
    assert_eq!(bytes(&mut wal, START, len), vec![11; len]);
    assert!(!path.join("pg_wal/000000010000000000000006").exists());
    assert!(!path.join("tail").exists());
    assert_eq!(fs::read_dir(path.join("pg_wal")).unwrap().count(), 1);
}
