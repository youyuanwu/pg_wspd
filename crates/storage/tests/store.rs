use std::{
    fs::{self, File},
    io::ErrorKind,
    os::unix::fs::{FileExt, MetadataExt},
};

use pg_wspd_storage::{Recovery, SegmentStore, Stop, StoreConfig, WalStore};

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
fn offset_images_match_native_files_and_distinguish_written_zeros() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("store");
    let native = File::create_new(temp.path().join("native")).unwrap();
    native.set_len(SEGMENT.into()).unwrap();
    let mut store = SegmentStore::create(&path, CONFIG).unwrap();
    let empty = store.snapshot().unwrap();
    assert!(SegmentStore::open(&path, CONFIG).is_err());
    assert!(store.write(5, 0, b"x", 0).is_err());
    assert!(store.resume(empty.id + 1, START).is_err());
    assert!(store.resume(empty.id, START + 1).is_err());
    store.resume(empty.id, START).unwrap();
    assert!(store.resume(empty.id, START).is_err());
    assert_eq!(
        store.read(5, 0, &mut [0]).unwrap_err().kind(),
        ErrorKind::NotFound
    );
    assert!(store.write(6, 0, b"x", 0).is_err());
    assert!(store.write(5, SEGMENT - 1, b"xx", 0).is_err());
    assert!(store.write(5, 0, b"x", u32::MAX).is_err());
    assert!(!path.join(FIRST).exists());

    for (offset, data) in [
        (8190, &b"abcdef"[..]),
        (8, b"\0\0"),
        (8191, b"xyz"),
        (6, b"ab"),
    ] {
        native.write_all_at(data, offset.into()).unwrap();
        store.write(5, offset, data, 0).unwrap();
    }
    let mut expected = vec![0; SEGMENT as usize];
    native.read_exact_at(&mut expected, 0).unwrap();
    let mut out = vec![1; expected.len()];
    assert_eq!(store.read(5, 0, &mut out).unwrap(), [6..10, 8190..8196]);
    assert_eq!(out, expected);
    assert!(store.read(5, 1, &mut out).is_err());
    assert!(store.flush(START + 11).is_err());
    let first = store.flush(START + 10).unwrap();
    assert_eq!(first.through, Some(START + 10));
    assert_eq!(first.next_segno, 6);
    assert!(store.write(5, 8, b"xx", 0).is_err());
    store.write(5, 8191, b"123", 0).unwrap();
    native.write_all_at(b"123", 8191).unwrap();
    let second = store.flush(START + 10).unwrap();
    assert!(second.id > first.id);
    assert_eq!(second.through, first.through);
    drop(store);
    assert!(WalStore::open(&path, CONFIG).is_err());
    assert!(
        SegmentStore::open(
            &path,
            StoreConfig {
                store_id: 99,
                ..CONFIG
            }
        )
        .is_err()
    );
    let mut store = SegmentStore::open(&path, CONFIG).unwrap();
    assert_eq!(store.snapshot().unwrap(), second);
    assert_eq!(
        store.read(5, 9, &mut out[..8192]).unwrap(),
        [9..10, 8190..8196]
    );
    native.read_exact_at(&mut expected, 0).unwrap();
    assert_eq!(fs::read(path.join(FIRST)).unwrap(), expected);
    assert_eq!(&out[..8192], &expected[9..8201]);
}

#[test]
fn resume_changes_neither_snapshot_nor_files_and_allows_both_sides_of_flush() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("store");
    let mut store = SegmentStore::create(&path, CONFIG).unwrap();
    store.resume(store.snapshot().unwrap().id, START).unwrap();
    store.write(5, 0, &[1; 9000], 0).unwrap();
    let snapshot = store.flush(START + 9000).unwrap();
    drop(store);

    let mut store = SegmentStore::open(&path, CONFIG).unwrap();
    let manifest = fs::read(path.join("segments")).unwrap();
    let original = fs::read(path.join(FIRST)).unwrap();
    store.resume(snapshot.id, START + 300).unwrap();
    assert_eq!(store.snapshot().unwrap(), snapshot);
    assert_eq!(fs::read(path.join("segments")).unwrap(), manifest);
    assert_eq!(fs::read(path.join(FIRST)).unwrap(), original);
    assert!(store.write(5, 0, &[1; 299], 8192 - 299).is_err());
    let mut page = [1; 500];
    page[299..].fill(2);
    assert!(store.write(5, 0, &page, 8192 - 500).is_err());
    page[299] = 1;
    store.write(5, 0, &page, 8192 - 500).unwrap();
    assert!(store.flush(START + 600).is_err());
    let rewritten = store.flush(START + 500).unwrap();
    drop(store);

    let mut store = SegmentStore::open(&path, CONFIG).unwrap();
    let mut bytes = [0; 9000];
    assert_eq!(store.read(5, 0, &mut bytes).unwrap(), [0..500, 8192..9000]);
    assert_eq!(&bytes[..500], &page);
    assert_eq!(&bytes[500..8192], &[0; 8192 - 500]);
    assert_eq!(&bytes[8192..], &[1; 808]);
    let next = START + u64::from(SEGMENT);
    store.resume(rewritten.id, next).unwrap();
    assert_eq!(store.snapshot().unwrap().through, Some(START + 500));
    assert!(store.write(5, SEGMENT - 1, b"x", 0).is_err());
    store.write(6, 0, b"next", 0).unwrap();
    assert_eq!(
        store.write(7, 0, b"y", 0).unwrap_err().kind(),
        ErrorKind::StorageFull
    );
    assert_eq!(store.flush(next + 4).unwrap().next_segno, 7);
}

#[test]
fn surviving_engine_recovers_under_lock_and_fences_failed_publication() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("store");
    let config = StoreConfig {
        block_size: 1024,
        ..CONFIG
    };
    let mut store = SegmentStore::create(&path, config).unwrap();
    store.resume(store.snapshot().unwrap().id, START).unwrap();
    store.write(5, 0, &[7; 4096], 0).unwrap();
    let published = store.flush(START + 512).unwrap();
    store.write(5, 1024, b"abc", 1021).unwrap();
    store.write(5, 2048, b"def", 1021).unwrap();
    store.write(6, 17, b"pending", 0).unwrap();
    assert_eq!(store.recover().unwrap(), published);
    assert!(SegmentStore::open(&path, config).is_err());
    assert!(store.write(5, 1024, b"x", 0).is_err());
    let mut buf = [0; 4096];
    store.read(5, 0, &mut buf).unwrap();
    assert_eq!(buf, [7; 4096]);
    assert_eq!(
        store.read(6, 0, &mut buf).unwrap_err().kind(),
        ErrorKind::NotFound
    );

    store.resume(published.id, START + 512).unwrap();
    store.write(5, 512, b"tail", 508).unwrap();
    fs::rename(path.join("segments"), path.join("held")).unwrap();
    assert!(store.flush(START + 516).is_err());
    assert!(store.snapshot().is_err());
    assert!(store.recover().is_err());
    drop(store);
    fs::rename(path.join("held"), path.join("segments")).unwrap();
    let mut store = SegmentStore::open(&path, config).unwrap();
    assert_eq!(store.snapshot().unwrap(), published);
    store.read(5, 0, &mut buf).unwrap();
    assert_eq!(buf, [7; 4096]);
}

#[test]
fn legacy_segment_manifest_is_rejected_before_reconciliation() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("store");
    fs::create_dir(&path).unwrap();
    fs::create_dir(path.join("undo")).unwrap();
    fs::write(path.join("undo/next"), b"pending").unwrap();
    for magic in ["WSPDSEG2", "WSPDSEG3", "WSPDSEG4"] {
        let mut bytes = magic.as_bytes().to_vec();
        bytes.extend_from_slice(b"{}");
        bytes.extend_from_slice(&crc32fast::hash(&bytes).to_le_bytes());
        fs::write(path.join("segments"), bytes).unwrap();
        let error = SegmentStore::open(&path, CONFIG).err().unwrap();
        assert_eq!(error.kind(), ErrorKind::InvalidData);
        assert!(error.to_string().contains(magic));
    }
    assert_eq!(fs::read(path.join("undo/next")).unwrap(), b"pending");
}

#[test]
fn damaged_published_slot_cannot_roll_back_an_acknowledged_flush() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("store");
    let mut store = SegmentStore::create(&path, CONFIG).unwrap();
    store.resume(store.snapshot().unwrap().id, START).unwrap();
    store.write(5, 0, b"wal", 0).unwrap();
    store.flush(START + 3).unwrap();
    store.write(5, 3, b"ack", 0).unwrap();
    let ack = store.flush(START + 6).unwrap();
    drop(store);

    // The prior manifest and undo would reconstruct a valid but stale image.
    let active = path.join(format!("segments.{}", ack.id % 2));
    File::options()
        .write(true)
        .open(active)
        .unwrap()
        .write_all_at(b"damaged", 16)
        .unwrap();
    assert_eq!(
        SegmentStore::open(&path, CONFIG).err().unwrap().kind(),
        ErrorKind::InvalidData
    );
    let mut bytes = [0; 6];
    File::open(path.join(FIRST))
        .unwrap()
        .read_exact_at(&mut bytes, 0)
        .unwrap();
    assert_eq!(&bytes, b"walack");
}

#[test]
fn stale_publication_record_cannot_authorize_unrelated_slots() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("store");
    let mut store = SegmentStore::create(&path, CONFIG).unwrap();
    let first = fs::read(path.join("segments")).unwrap();
    store.resume(store.snapshot().unwrap().id, START).unwrap();
    store.write(5, 0, b"wal", 0).unwrap();
    store.flush(START + 1).unwrap();
    store.flush(START + 3).unwrap();
    drop(store);
    // Both slots are intact, but neither corresponds to the valid old seal.
    fs::write(path.join("segments"), &first).unwrap();
    assert_eq!(
        SegmentStore::open(&path, CONFIG).err().unwrap().kind(),
        ErrorKind::InvalidData
    );
    assert_eq!(fs::read(path.join("segments")).unwrap(), first);
}

#[test]
fn both_manifest_slots_grow_in_place_and_survive_reuse() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("store");
    let size = 32 << 20;
    let config = StoreConfig {
        segment_size: size as u32,
        block_size: 4096,
        start_lsn: size,
        capacity_bytes: size,
        ..CONFIG
    };
    let mut store = SegmentStore::create(&path, config).unwrap();
    let slots = || ["segments.0", "segments.1"].map(|name| fs::metadata(path.join(name)).unwrap());
    let initial = slots();
    store.resume(store.snapshot().unwrap().id, size).unwrap();
    for offset in 0..3 {
        store.write(1, offset, b"x", 0).unwrap();
        store.flush(size + u64::from(offset) + 1).unwrap();
    }
    for (before, after) in initial.iter().zip(slots()) {
        assert_eq!(before.ino(), after.ino());
        assert!(after.len() > before.len());
    }
    drop(store);
    let mut store = SegmentStore::open(&path, config).unwrap();
    let mut data = [0; 3];
    store.read(1, 0, &mut data).unwrap();
    assert_eq!(&data, b"xxx");
}

#[test]
fn undo_slots_survive_receipt_only_barriers_retirement_and_reuse() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("store");
    let mut store = SegmentStore::create(&path, CONFIG).unwrap();
    let undo = path.join("undo");
    let original = fs::metadata(&undo).unwrap();
    assert!(original.is_file() && original.blocks() > 0);
    store.resume(store.snapshot().unwrap().id, START).unwrap();
    store.write(5, 0, b"old", 0).unwrap();
    store.write(6, 0, b"next", 0).unwrap();
    let next = START + u64::from(SEGMENT);
    store.flush(next + 1).unwrap();
    let published = store.flush(next + 4).unwrap();
    assert!(store.remove(5).unwrap());
    // Both creation intents are stale, including one below the retention bound.
    assert_eq!(store.recover().unwrap().first_segno, 6);
    store.resume(published.id, next + 4).unwrap();
    store.write(6, 4, b"tail", 0).unwrap();
    assert_eq!(fs::metadata(&undo).unwrap().ino(), original.ino());
    assert_eq!(fs::metadata(&undo).unwrap().len(), original.len());
    drop(store);
    let mut store = SegmentStore::open(&path, CONFIG).unwrap();
    let mut bytes = [1; 8];
    store.read(6, 0, &mut bytes).unwrap();
    assert_eq!(&bytes, b"next\0\0\0\0");
    assert!(!path.join(FIRST).exists());
}

#[test]
fn undo_grows_and_restarts_at_slot_zero_after_same_snapshot_rollback() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("store");
    let mut store = SegmentStore::create(&path, CONFIG).unwrap();
    store.resume(store.snapshot().unwrap().id, START).unwrap();
    store.write(5, 0, b"x", 0).unwrap();
    let published = store.flush(START + 1).unwrap();
    let undo = path.join("undo");
    let initial = fs::metadata(&undo).unwrap().len();
    store
        .write(5, 1, &vec![7; SEGMENT as usize - 1], 0)
        .unwrap();
    store.write(6, 0, b"new", 0).unwrap();
    assert!(fs::metadata(&undo).unwrap().len() > initial);
    assert_eq!(store.recover().unwrap(), published);
    store.resume(published.id, START + 1).unwrap();
    // The shorter new prefix must not replay old same-version slots.
    store.write(5, 8192, b"later", 0).unwrap();
    drop(store);
    let mut store = SegmentStore::open(&path, CONFIG).unwrap();
    assert_eq!(store.snapshot().unwrap(), published);
    let mut buf = vec![1; SEGMENT as usize];
    store.read(5, 0, &mut buf).unwrap();
    assert_eq!(buf[0], b'x');
    assert!(buf[1..].iter().all(|&b| b == 0));
    assert_eq!(
        store.read(6, 0, &mut [0]).unwrap_err().kind(),
        ErrorKind::NotFound
    );
}

#[test]
#[ignore = "fixed-work release benchmark; set TMPDIR to a disk-backed directory"]
fn segment_write_batches() {
    const SIZE: u32 = 16 << 20;
    const BATCH: usize = 64 << 10;
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("store");
    let config = StoreConfig {
        segment_size: SIZE,
        start_lsn: SIZE.into(),
        capacity_bytes: SIZE.into(),
        ..CONFIG
    };
    let mut store = SegmentStore::create(&path, config).unwrap();
    store
        .resume(store.snapshot().unwrap().id, config.start_lsn)
        .unwrap();
    store.write(1, 0, b"x", 0).unwrap();
    store.flush(config.start_lsn + 1).unwrap();
    let mut expected = vec![0; SIZE as usize];
    expected[0] = b'x';
    for (i, chunk) in expected.chunks_mut(BATCH).enumerate().skip(1) {
        chunk.fill(i as u8);
    }
    let start = std::time::Instant::now();
    for (i, chunk) in expected.chunks(BATCH).enumerate().skip(1) {
        store.write(1, (i * BATCH) as u32, chunk, 0).unwrap();
        store
            .flush(config.start_lsn + ((i + 1) * BATCH) as u64)
            .unwrap();
    }
    let elapsed = start.elapsed();
    drop(store);
    let mut store = SegmentStore::open(&path, config).unwrap();
    let mut actual = vec![0; expected.len()];
    let spans = store.read(1, 0, &mut actual).unwrap();
    assert_eq!(spans, [0..1, BATCH as u32..SIZE]);
    assert!(actual == expected);
    println!("255 x 64 KiB write + flush: {elapsed:?}");
}

#[test]
fn retirement_slides_capacity_without_committing_dirty_images() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("store");
    let mut store = SegmentStore::create(&path, CONFIG).unwrap();
    store.resume(store.snapshot().unwrap().id, START).unwrap();
    store.write(5, 0, b"initial", 0).unwrap();
    for oldest in 5..15 {
        let next = oldest + 1;
        let end = next * u64::from(SEGMENT) + 3;
        store.write(next, 0, b"wal", 0).unwrap();
        let published = store.flush(end).unwrap();
        assert!(store.remove(next).is_err());
        assert_eq!(
            store.write(next + 1, 0, b"x", 0).unwrap_err().kind(),
            ErrorKind::StorageFull
        );
        store.write(next, 3, b"dirty", 0).unwrap();
        let manifest = fs::read(path.join("segments")).unwrap();
        assert!(store.remove(oldest).unwrap());
        assert_eq!(fs::read(path.join("segments")).unwrap(), manifest);
        assert!(store.remove(oldest).is_err());
        assert!(store.remove(next).is_err());
        assert!(store.write(oldest, 0, b"x", 0).is_err());
        assert!(store.read(oldest, 0, &mut [0]).is_err());
        assert_eq!(fs::read_dir(path.join("pg_wal")).unwrap().count(), 1);
        store.write(next + 1, 0, b"pending", 0).unwrap();
        let retained = store.recover().unwrap();
        assert_eq!(retained.first_segno, next);
        assert_eq!(retained.id, published.id);
        assert_eq!(retained.through, published.through);
        assert!(store.remove(next).is_err());
        assert!(store.resume(retained.id, START).is_err());
        let mut image = [1; 8];
        store.read(next, 0, &mut image).unwrap();
        assert_eq!(&image, b"wal\0\0\0\0\0");
        store.resume(retained.id, end).unwrap();
    }
    drop(store);
    let store = SegmentStore::open(&path, CONFIG).unwrap();
    assert_eq!(store.snapshot().unwrap().first_segno, 15);
    drop(store);
    fs::remove_file(path.join("pg_wal/00000001000000000000000F")).unwrap();
    assert!(SegmentStore::open(&path, CONFIG).is_err());
}

#[test]
fn retirement_requires_a_writable_clean_protected_prefix() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("store");
    let mut store = SegmentStore::create(&path, CONFIG).unwrap();
    store.resume(store.snapshot().unwrap().id, START).unwrap();
    store.write(5, 0, b"wal", 0).unwrap();
    store.write(6, 0, b"next", 0).unwrap();
    let end = START + u64::from(SEGMENT) + 4;
    let snap = store.flush(end).unwrap();
    store.recover().unwrap();
    assert!(store.remove(5).is_err());
    store.resume(snap.id, START + 3).unwrap();
    assert!(store.remove(5).is_err());
    store.write(5, 3, b"dirty", 0).unwrap();
    assert!(!store.remove(5).unwrap());
    assert_eq!(store.snapshot().unwrap(), snap);
    store.recover().unwrap();
    store.resume(snap.id, end).unwrap();
    fs::write(path.join("next"), "block retirement").unwrap();
    assert!(store.remove(5).is_err());
    assert!(store.snapshot().is_err());
    assert!(path.join(FIRST).exists());
    drop(store);
    assert_eq!(
        SegmentStore::open(&path, CONFIG)
            .unwrap()
            .snapshot()
            .unwrap(),
        snap
    );
}

#[test]
fn segment_integrity_failures_never_become_unallocated_or_initialized_space() {
    for damage in [
        "missing",
        "short",
        "zero-space",
        "replacement",
        "extra",
        "manifest",
        "retention",
        "missing-retention",
        "undo",
        "replaced-undo",
        "short-undo",
    ] {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("store");
        let mut store = SegmentStore::create(&path, CONFIG).unwrap();
        store.resume(store.snapshot().unwrap().id, START).unwrap();
        store.write(5, 0, b"wal", 0).unwrap();
        store.flush(START + 3).unwrap();
        let file = path.join(FIRST);
        match damage {
            "missing" => fs::remove_file(&file).unwrap(),
            "short" => File::options()
                .write(true)
                .open(&file)
                .unwrap()
                .set_len(64)
                .unwrap(),
            "zero-space" => File::options()
                .write(true)
                .open(&file)
                .unwrap()
                .write_all_at(b"x", 8192)
                .unwrap(),
            "replacement" => {
                fs::rename(&file, path.join("old")).unwrap();
                fs::copy(path.join("old"), &file).unwrap();
            }
            "extra" => fs::write(path.join("pg_wal/000000010000000000000006"), b"unknown").unwrap(),
            "manifest" => fs::write(path.join("segments"), b"corrupt").unwrap(),
            "retention" => fs::write(path.join("retention"), b"corrupt").unwrap(),
            "missing-retention" => fs::remove_file(path.join("retention")).unwrap(),
            "undo" => {
                store.write(5, 3, b"new", 0).unwrap();
                File::options()
                    .write(true)
                    .open(path.join("undo"))
                    .unwrap()
                    .write_all_at(b"corrupt", 0)
                    .unwrap();
            }
            "replaced-undo" => {
                fs::rename(path.join("undo"), path.join("previous")).unwrap();
                fs::copy(path.join("previous"), path.join("undo")).unwrap();
                assert!(store.write(5, 3, b"new", 0).is_err());
                assert!(store.snapshot().is_err());
            }
            "short-undo" => fs::write(path.join("undo"), b"short").unwrap(),
            _ => unreachable!(),
        }
        if matches!(damage, "missing" | "short" | "zero-space" | "replacement") {
            assert_eq!(
                store.read(5, 8192, &mut [0]).unwrap_err().kind(),
                ErrorKind::InvalidData
            );
            assert!(store.snapshot().is_err());
            assert!(store.flush(START + 3).is_err());
        }
        drop(store);
        assert!(SegmentStore::open(&path, CONFIG).is_err(), "{damage}");
    }
}

#[test]
fn resume_requires_evidence_and_an_unchanged_durable_snapshot() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("store");
    let mut wal = WalStore::create(&path, CONFIG).unwrap();
    let end = START + 64;
    let durable = end + 32;
    wal.write(START, &[1; 64]).unwrap();
    wal.write(end, &32u32.to_ne_bytes()).unwrap();
    wal.write(end + 4, &[2; 28]).unwrap();
    wal.flush(durable).unwrap();
    let manifest = fs::read(path.join("manifest")).unwrap();
    let complete = Recovery {
        timeline: 1,
        expected_durable_end: durable,
        record_end: durable,
        insert_lsn: durable,
        aborted_record: 0,
        missing_continuation: 0,
        stop: Stop::Complete,
    };
    wal.resume(complete).unwrap();
    let shorter = Recovery {
        record_end: end,
        insert_lsn: end,
        ..complete
    };
    for request in [
        shorter,
        Recovery {
            timeline: 2,
            ..complete
        },
        Recovery {
            expected_durable_end: durable - 1,
            ..complete
        },
        Recovery {
            insert_lsn: durable + 1,
            ..complete
        },
        Recovery {
            missing_continuation: durable,
            ..complete
        },
        // A bad CRC on a complete record is not a missing suffix.
        Recovery {
            stop: Stop::Incomplete {
                previous_record: START + 40,
                record_start: end,
                total_len: Some(32),
                first_unavailable: durable,
            },
            ..shorter
        },
        Recovery {
            stop: Stop::Incomplete {
                previous_record: START + 40,
                record_start: end,
                total_len: Some(33),
                first_unavailable: durable,
            },
            ..shorter
        },
    ] {
        assert_eq!(
            wal.resume(request).unwrap_err().kind(),
            ErrorKind::InvalidInput
        );
    }
    wal.write(durable, b"pending").unwrap();
    assert!(wal.resume(complete).is_err());
    drop(wal);
    let mut wal = WalStore::open(&path, CONFIG).unwrap();
    File::options()
        .write(true)
        .open(path.join(FIRST))
        .unwrap()
        .write_all_at(b"!", 1)
        .unwrap();
    assert_eq!(
        wal.resume(complete).unwrap_err().kind(),
        ErrorKind::InvalidData
    );
    assert!(wal.check_live().is_err());
    assert_eq!(fs::read(path.join("manifest")).unwrap(), manifest);
}

#[test]
fn resume_preserves_only_the_valid_prefix_and_archives_each_partial_header() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("store");
    let mut wal = WalStore::create(&path, CONFIG).unwrap();
    let end = START + 80;
    wal.write(START, &[1; 80]).unwrap();
    for (index, suffix) in [b"ab", b"cd"].into_iter().enumerate() {
        wal.write(end, suffix).unwrap();
        wal.flush(end + 2).unwrap();
        let mut recovery = Recovery {
            timeline: 1,
            expected_durable_end: end + 2,
            record_end: end,
            insert_lsn: end,
            aborted_record: 0,
            missing_continuation: 0,
            stop: Stop::Incomplete {
                previous_record: START + 40,
                record_start: end,
                total_len: None,
                first_unavailable: end + 1,
            },
        };
        assert!(wal.resume(recovery).is_err());
        recovery.stop = Stop::Incomplete {
            previous_record: START + 40,
            record_start: end,
            total_len: None,
            first_unavailable: end + 2,
        };
        wal.resume(recovery).unwrap();
        assert_eq!((wal.written_end(), wal.durable_end()), (end, end));
        assert_eq!(bytes(&mut wal, START, 80), [1; 80]);
        assert!(
            fs::read(path.join(FIRST)).unwrap()[80..]
                .iter()
                .all(|&b| b == 0)
        );
        let archive = path.join(format!("superseded.{end:016X}.{:016X}.{index}", end + 2));
        assert_eq!(fs::read(archive).unwrap(), suffix);
    }
}

#[test]
fn resume_keeps_aborted_record_until_the_missing_continuation_page() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("store");
    let boundary = START + u64::from(SEGMENT);
    let record = boundary - 32;
    let mut wal = WalStore::create(&path, CONFIG).unwrap();
    wal.write(START, &vec![1; SEGMENT as usize - 32]).unwrap();
    let previous = record - 24;
    let mut fragment = [0; 32];
    fragment[..4].copy_from_slice(&64u32.to_ne_bytes());
    fragment[8..16].copy_from_slice(&previous.to_ne_bytes());
    wal.write(record, &fragment).unwrap();
    // The long page header is not part of xl_tot_len.
    let mut page = [0; 48];
    page[..2].copy_from_slice(&0xD122u16.to_ne_bytes());
    page[2..4].copy_from_slice(&3u16.to_ne_bytes());
    page[4..8].copy_from_slice(&CONFIG.timeline.to_ne_bytes());
    page[8..16].copy_from_slice(&boundary.to_ne_bytes());
    page[16..20].copy_from_slice(&32u32.to_ne_bytes());
    page[24..32].copy_from_slice(&CONFIG.system_id.to_ne_bytes());
    page[32..36].copy_from_slice(&SEGMENT.to_ne_bytes());
    page[36..40].copy_from_slice(&CONFIG.block_size.to_ne_bytes());
    wal.write(boundary, &page).unwrap();
    let durable = boundary + 48;
    wal.flush(durable).unwrap();
    let recovery = Recovery {
        timeline: 1,
        expected_durable_end: durable,
        record_end: record,
        insert_lsn: boundary,
        aborted_record: record,
        missing_continuation: boundary,
        stop: Stop::Incomplete {
            previous_record: previous,
            record_start: record,
            total_len: Some(64),
            first_unavailable: durable,
        },
    };
    assert!(
        wal.resume(Recovery {
            insert_lsn: record,
            ..recovery
        })
        .is_err()
    );
    assert!(
        wal.resume(Recovery {
            aborted_record: 0,
            ..recovery
        })
        .is_err()
    );
    wal.resume(recovery).unwrap();
    assert_eq!(bytes(&mut wal, record, 32), fragment);
    assert!(!path.join("pg_wal/000000010000000000000006").exists());
    page[16..20].copy_from_slice(&31u32.to_ne_bytes());
    wal.write(boundary, &page).unwrap();
    wal.flush(durable).unwrap();
    drop(wal);
    let mut wal = WalStore::open(path, CONFIG).unwrap();
    assert!(wal.resume(recovery).is_err());
    assert_eq!(bytes(&mut wal, boundary, 48), page);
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
