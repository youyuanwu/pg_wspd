use std::{fs, process::Command};

use pg_wspd_storage::{Recovery, SegmentStore, Stop, StoreConfig, WalStore};

fn run(command: &mut Command) -> String {
    let result = command.env("LC_ALL", "C").output().unwrap();
    assert!(
        result.status.success(),
        "{command:?}: {}",
        String::from_utf8_lossy(&result.stderr)
    );
    String::from_utf8(result.stdout).unwrap()
}

#[test]
#[ignore = "requires PG19 binaries on PATH; run just storage-pg-test"]
fn postgres_reads_the_raw_checkpoint_segment() {
    let work = tempfile::tempdir().unwrap();
    let data = work.path().join("data");
    let root = work.path().join("store");
    run(Command::new("initdb")
        .args(["--no-sync", "--no-locale", "--wal-segsize=1", "-D"])
        .arg(&data));
    let control = run(Command::new("pg_controldata").arg(&data));
    let field = |name: &str| {
        control
            .lines()
            .find_map(|line| line.strip_prefix(name))
            .unwrap()
            .trim()
    };
    let checkpoint = field("Latest checkpoint location:");
    let filename = field("Latest checkpoint's REDO WAL file:");
    let original = fs::read(data.join("pg_wal").join(filename)).unwrap();
    let size = original.len() as u64;
    let (hi, lo) = checkpoint.split_once('/').unwrap();
    let lsn = (u64::from_str_radix(hi, 16).unwrap() << 32) | u64::from_str_radix(lo, 16).unwrap();
    let start = lsn - lsn % size;
    let config = StoreConfig {
        store_id: 1,
        system_id: field("Database system identifier:").parse().unwrap(),
        timeline: field("Latest checkpoint's TimeLineID:").parse().unwrap(),
        segment_size: size as u32,
        block_size: field("WAL block size:").parse().unwrap(),
        start_lsn: start,
        capacity_bytes: size,
    };
    let mut store = WalStore::create(&root, config).unwrap();
    store.write(start, &original[..301]).unwrap();
    store.flush(start + 301).unwrap();
    store.write(start + 301, &original[301..]).unwrap();
    store.flush(start + size).unwrap();
    drop(store);
    assert_eq!(
        fs::read(root.join("pg_wal").join(filename)).unwrap(),
        original
    );
    let dump = run(Command::new("pg_waldump")
        .arg("-p")
        .arg(&root)
        .args(["-s", checkpoint, "-n", "1", filename]));
    assert!(dump.contains("CHECKPOINT_SHUTDOWN"), "{dump}");

    // Keep the real shutdown record, then simulate a partial next record.
    let offset = (lsn - start) as usize;
    let len = u32::from_ne_bytes(original[offset..offset + 4].try_into().unwrap());
    let block = u64::from(config.block_size);
    let mut end = lsn + u64::from(len).next_multiple_of(8);
    if end > lsn.next_multiple_of(block) {
        end += 24;
    }
    let retained = (end - start) as usize;
    let images = work.path().join("images");
    let mut store = SegmentStore::create(&images, config).unwrap();
    store.resume(store.snapshot().unwrap().id, start).unwrap();
    store
        .write(start / size, 0, &original[..retained], 0)
        .unwrap();
    store.flush(end).unwrap();
    drop(store);
    drop(SegmentStore::open(&images, config).unwrap());
    let external = run(Command::new("pg_waldump")
        .arg("-p")
        .arg(&images)
        .args(["-s", checkpoint, "-n", "1", filename]));
    assert_eq!(external, dump);

    let root = work.path().join("interrupted");
    let mut store = WalStore::create(&root, config).unwrap();
    store.write(start, &original[..retained]).unwrap();
    let mut partial = original[offset..offset + 24].to_vec();
    partial[8..16].copy_from_slice(&lsn.to_ne_bytes());
    let durable = end + partial.len() as u64;
    store.write(end, &partial).unwrap();
    store.flush(durable).unwrap();
    store
        .resume(Recovery {
            timeline: config.timeline,
            expected_durable_end: durable,
            record_end: end,
            insert_lsn: end,
            aborted_record: 0,
            missing_continuation: 0,
            stop: Stop::Incomplete {
                previous_record: lsn,
                record_start: end,
                total_len: Some(len),
                first_unavailable: durable,
            },
        })
        .unwrap();
    drop(store);
    let resumed = run(Command::new("pg_waldump")
        .arg("-p")
        .arg(&root)
        .args(["-s", checkpoint, "-n", "1", filename]));
    assert_eq!(resumed, dump);
}
