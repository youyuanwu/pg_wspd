use std::{fs, process::Command};

use pg_wspd_storage::{StoreConfig, WalStore};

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
}
