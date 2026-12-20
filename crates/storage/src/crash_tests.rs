use std::{env, process::Command};

use super::*;

// Keep subprocesses out of the parallel store tests: between fork and exec
// a child may inherit an unrelated test's exclusive directory lock.
pub(crate) static CRASH_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

#[test]
fn crash_at_publication_boundary() {
    let _guard = CRASH_LOCK.lock().unwrap();
    const CHILD: &str = "PG_WSPD_STORAGE_CRASH_CHILD";
    let config = StoreConfig {
        store_id: 42,
        system_id: 12345,
        timeline: 1,
        segment_size: 1 << 20,
        block_size: 8192,
        start_lsn: 1 << 20,
        capacity_bytes: 1024,
    };
    let start = config.start_lsn;
    if let Some(stage) = env::var_os(CHILD) {
        let mut wal = WalStore::open("store", config).unwrap();
        if stage == "before-cut" || stage == "after-cut" {
            wal.prepare_resume(start + 64).unwrap();
            if stage == "after-cut" {
                wal.publish_end(start + 64, crc32fast::hash(&[1; 64]))
                    .unwrap();
            }
            std::process::exit(42);
        }
        wal.write(start + 3, b"tail").unwrap();
        if stage == "torn" {
            wal.active
                .as_ref()
                .unwrap()
                .write_all_at(b"XXX", 0)
                .unwrap();
        } else if stage == "staged" {
            wal.sync_segments().unwrap();
            wal.stage_manifest(wal.written, wal.prefix.clone().finalize())
                .unwrap();
        } else if stage == "renamed" {
            wal.sync_segments().unwrap();
            wal.publish().unwrap();
        } else if stage == "published" {
            wal.flush(start + 7).unwrap();
        }
        // No destructor, clean shutdown or reply to the parent.
        std::process::exit(42);
    }

    let crash = |dir: &Path, stage: &str| {
        let status = Command::new(env::current_exe().unwrap())
            .args(["--exact", "crash_tests::crash_at_publication_boundary"])
            .current_dir(dir)
            .env(CHILD, stage)
            .status()
            .unwrap();
        assert_eq!(status.code(), Some(42));
    };
    for stage in ["written", "torn", "staged", "renamed", "published"] {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("store");
        let mut wal = WalStore::create(&path, config).unwrap();
        wal.write(start, b"abc").unwrap();
        wal.flush(start + 3).unwrap();
        drop(wal);
        crash(temp.path(), stage);
        let expected = if matches!(stage, "renamed" | "published") {
            &b"abctail"[..]
        } else {
            b"abc"
        };
        let mut wal = WalStore::open(&path, config).unwrap();
        let end = start + expected.len() as u64;
        assert_eq!(wal.durable_end(), end);
        let raw = fs::read(wal.segment_path(start)).unwrap();
        assert_eq!(&raw[..expected.len()], expected);
        assert!(raw[expected.len()..].iter().all(|&byte| byte == 0));
        assert_eq!(
            wal.read(end, &mut [0]).unwrap_err().kind(),
            ErrorKind::UnexpectedEof
        );
        wal.write(end, b"!").unwrap();
        wal.flush(end + 1).unwrap();
        drop(wal);
        let mut wal = WalStore::open(&path, config).unwrap();
        let mut bytes = vec![0; expected.len() + 1];
        wal.read(start, &mut bytes).unwrap();
        assert_eq!(bytes, [expected, b"!"].concat());
    }

    for stage in ["before-cut", "after-cut"] {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("store");
        let mut wal = WalStore::create(&path, config).unwrap();
        wal.write(start, &[1; 64]).unwrap();
        wal.write(start + 64, &48u32.to_ne_bytes()).unwrap();
        wal.flush(start + 68).unwrap();
        drop(wal);
        crash(temp.path(), stage);
        let mut wal = WalStore::open(&path, config).unwrap();
        let raw = fs::read(wal.segment_path(start)).unwrap();
        assert_eq!(&raw[..64], &[1; 64]);
        let end = if stage == "before-cut" {
            assert_eq!(&raw[64..68], &48u32.to_ne_bytes());
            start + 68
        } else {
            assert!(raw[64..].iter().all(|&b| b == 0));
            start + 64
        };
        assert_eq!(wal.durable_end(), end);
        wal.write(end, b"new").unwrap();
        wal.flush(end + 3).unwrap();
        drop(wal);
        let mut wal = WalStore::open(&path, config).unwrap();
        let mut data = [0; 3];
        wal.read(end, &mut data).unwrap();
        assert_eq!(data, *b"new");
        let archive = path.join(format!(
            "superseded.{:016X}.{:016X}.0",
            start + 64,
            start + 68
        ));
        assert_eq!(fs::read(archive).unwrap(), 48u32.to_ne_bytes());
    }
}
