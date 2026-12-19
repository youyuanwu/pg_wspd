use std::{env, os::unix::fs::FileExt, process::Command};

use super::*;

const SEGMENT: u32 = 1 << 20;
const START: u64 = SEGMENT as u64 * 5;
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
    wal.flush(boundary).unwrap();
    wal.write(boundary, b"second").unwrap();
    wal.write(boundary + 6, b" segment").unwrap();
    assert_eq!(wal.flush(boundary + 6).unwrap(), boundary + 14);
    assert_eq!(wal.flush(boundary).unwrap(), boundary + 14);
    drop(wal);

    let mut wal = WalStore::open(path, CONFIG).unwrap();
    let mut expected = first[299..].to_vec();
    expected.extend_from_slice(b"second seg");
    assert_eq!(bytes(&mut wal, START + 299, expected.len()), expected);
    assert_eq!(wal.written_end(), boundary + 14);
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
fn corrupt_durable_prefix_is_not_an_end_of_wal() {
    for (name, offset) in [("wal", 0), ("wal", 17), ("manifest", 52)] {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("store");
        let mut wal = WalStore::create(&path, CONFIG).unwrap();
        wal.write(START, b"first").unwrap();
        wal.flush(START + 5).unwrap();
        wal.write(START + 5, b"later").unwrap();
        wal.flush(START + 10).unwrap();
        let file = open_file(&path.join(name), false).unwrap();
        let mut byte = [0];
        file.read_exact_at(&mut byte, offset).unwrap();
        file.write_all_at(&[!byte[0]], offset).unwrap();
        if name == "wal" && offset == 17 {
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
fn stale_but_internally_valid_frame_cannot_replace_published_bytes() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("store");
    let mut wal = WalStore::create(&path, CONFIG).unwrap();
    wal.write(START, b"old").unwrap();
    drop(wal);
    let stale = fs::read(path.join("wal")).unwrap();

    let mut wal = WalStore::open(&path, CONFIG).unwrap();
    wal.write(START, b"new").unwrap();
    wal.flush(START + 3).unwrap();
    drop(wal);
    fs::write(path.join("wal"), stale).unwrap();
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
    wal.data.set_len(3).unwrap();
    drop(wal);
    assert!(matches!(WalStore::open(path, CONFIG), Err(e) if e.kind() == ErrorKind::InvalidData));
}

#[test]
fn crash_at_publication_boundary() {
    const CHILD: &str = "PG_WSPD_STORAGE_CRASH_CHILD";
    if let Some(stage) = env::var_os(CHILD) {
        let mut wal = WalStore::open("store", CONFIG).unwrap();
        wal.write(START + 3, b"tail").unwrap();
        if stage == "staged" {
            wal.data.sync_all().unwrap();
            wal.stage_manifest().unwrap();
        } else if stage == "published" {
            wal.flush(START + 7).unwrap();
        }
        // No destructor, clean shutdown or reply to the parent.
        std::process::exit(42);
    }

    for stage in ["written", "staged", "published"] {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("store");
        let mut wal = WalStore::create(&path, CONFIG).unwrap();
        wal.write(START, b"abc").unwrap();
        wal.flush(START + 3).unwrap();
        drop(wal);
        let status = Command::new(env::current_exe().unwrap())
            .args(["--exact", "tests::crash_at_publication_boundary"])
            .current_dir(temp.path())
            .env(CHILD, stage)
            .status()
            .unwrap();
        assert_eq!(status.code(), Some(42));
        let expected = if stage == "published" {
            &b"abctail"[..]
        } else {
            b"abc"
        };
        let mut wal = WalStore::open(&path, CONFIG).unwrap();
        let end = START + expected.len() as u64;
        assert_eq!(wal.durable_end(), end);
        assert_eq!(bytes(&mut wal, START, expected.len()), expected);
        assert_eq!(
            wal.read(end, &mut [0]).unwrap_err().kind(),
            ErrorKind::UnexpectedEof
        );
        wal.write(end, b"!").unwrap();
        wal.flush(end + 1).unwrap();
        drop(wal);
        let mut wal = WalStore::open(&path, CONFIG).unwrap();
        assert_eq!(
            bytes(&mut wal, START, expected.len() + 1),
            [expected, b"!"].concat()
        );
    }
}
