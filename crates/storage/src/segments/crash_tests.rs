use std::{env, process::Command};

use super::*;

const CHILD: &str = "PG_WSPD_SEGMENT_CRASH_CHILD";
const SIZE: u64 = 1 << 20;
const CONFIG: StoreConfig = StoreConfig {
    store_id: u128::MAX,
    system_id: 12345,
    timeline: 1,
    segment_size: SIZE as u32,
    block_size: 8192,
    start_lsn: SIZE,
    capacity_bytes: 3 * SIZE,
};

#[test]
fn interrupted_slot_cannot_hide_a_later_preimage() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("store");
    let mut store = SegmentStore::create(&path, CONFIG).unwrap();
    store.resume(store.snapshot().unwrap().id, SIZE).unwrap();
    store.write(1, 0, b"x", 0).unwrap();
    store.flush(SIZE + 1).unwrap();
    // Both writes leave the actual segment intact, so only the journal
    // ordering check can distinguish this hole from an interrupted append.
    store.write(1, 1, &[0], 0).unwrap();
    store.write(1, 8192, &[0], 0).unwrap();
    let file = store.undo_file().unwrap();
    file.write_all_at(b"partial", 0).unwrap();
    assert_eq!(store.recover().unwrap_err().kind(), ErrorKind::InvalidData);
    assert!(store.snapshot().is_err());
}

fn child(stage: &str) -> ! {
    if stage == "restore" {
        let (root, directory) = lock_directory(Path::new("store")).unwrap();
        let manifest = journal::load_manifest(&root, CONFIG).unwrap();
        let store = SegmentStore::new(root, directory, manifest);
        assert!(store.restore_undo(&store.undo_file().unwrap()).unwrap());
        // Die with a creation already removed and a torn recovery write.
        // The undo records must still exist until verification and sync.
        store.file(2).unwrap().write_all_at(b"torn", 0).unwrap();
        std::process::exit(42);
    }

    let mut store = SegmentStore::open("store", CONFIG).unwrap();
    let snapshot = store.snapshot().unwrap();
    if stage.starts_with("retire-") {
        store
            .resume(snapshot.id, snapshot.through.unwrap())
            .unwrap();
        store.write(2, 3, b"dirty", 0).unwrap();
        if stage == "retire-before" {
            fs::write(store.root.join("next"), b"partial").unwrap();
        } else {
            store.publish_retention(2).unwrap();
            if stage == "retire-unlinked" {
                fs::remove_file(store.path(1)).unwrap();
            }
        }
        std::process::exit(42);
    }
    store.resume(snapshot.id, SIZE + 4).unwrap();
    store.write(1, 4, &[2; 9000], 0).unwrap();
    if stage == "torn-undo" {
        // The next preimage never reached its barrier or its segment.
        let file = store.undo_file().unwrap();
        file.write_all_at(b"partial", 2 * undo::stride(CONFIG))
            .unwrap();
        std::process::exit(42);
    }
    if stage == "between" {
        std::process::exit(42);
    }
    store.write(1, 4, &[3; 9000], 0).unwrap();
    store.write(2, 0, b"new", 0).unwrap();
    store.write(3, 0, b"created", 0).unwrap();
    if stage == "torn" {
        store.file(1).unwrap().write_all_at(b"torn", 0).unwrap();
    } else {
        store.sync_dirty().unwrap();
        if stage == "slot-torn" {
            let inactive = (snapshot.id + 1) % 2;
            let file = open_file(&store.root.join(format!("segments.{inactive}")), false).unwrap();
            file.write_all_at(b"partial", 16).unwrap();
        } else if matches!(stage, "slot-synced" | "seal-torn") {
            store.advance(snapshot.through.unwrap()).unwrap();
            let seal = store.write_slot().unwrap();
            if stage == "seal-torn" {
                let file = open_file(&store.root.join("segments"), false).unwrap();
                file.write_all_at(&seal[..32], 0).unwrap();
            }
        } else if stage == "published" {
            // Same logical receipt, new images. Lose the reply and leave
            // every old undo record in place.
            store.advance(snapshot.through.unwrap()).unwrap();
            store.publish().unwrap();
        }
    }
    std::process::exit(42);
}

#[test]
fn interrupted_barrier_and_repeated_undo() {
    let _guard = crate::crash_tests::CRASH_LOCK.lock().unwrap();
    if let Ok(stage) = env::var(CHILD) {
        child(&stage);
    }
    for stage in [
        "between",
        "torn-undo",
        "torn",
        "synced",
        "slot-torn",
        "slot-synced",
        "seal-torn",
        "published",
        "retire-before",
        "retire-published",
        "retire-unlinked",
    ] {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("store");
        let mut store = SegmentStore::create(&path, CONFIG).unwrap();
        store.resume(store.snapshot().unwrap().id, SIZE).unwrap();
        store.write(1, 0, &[1; 9004], 0).unwrap();
        store.write(2, 0, b"old", 0).unwrap();
        let original = store.flush(2 * SIZE + 3).unwrap();
        drop(store);

        let crash = |point| {
            let status = Command::new(env::current_exe().unwrap())
                .args([
                    "--exact",
                    "segments::crash_tests::interrupted_barrier_and_repeated_undo",
                ])
                .current_dir(temp.path())
                .env(CHILD, point)
                .status()
                .unwrap();
            assert_eq!(status.code(), Some(42));
        };
        crash(stage);
        if stage == "torn" {
            crash("restore");
        }
        for _ in 0..2 {
            let mut store = SegmentStore::open(&path, CONFIG).unwrap();
            let snapshot = store.snapshot().unwrap();
            assert_eq!(snapshot.through, original.through);
            let mut data = [0; 9004];
            let mut second = [0; 3];
            if stage.starts_with("retire-") {
                let retired = stage != "retire-before";
                assert_eq!(snapshot.first_segno, if retired { 2 } else { 1 });
                assert_eq!(snapshot.id, original.id);
                assert_eq!(store.path(1).exists(), !retired);
                let mut image = [1; 8];
                store.read(2, 0, &mut image).unwrap();
                assert_eq!(&image, b"old\0\0\0\0\0");
                continue;
            }
            store.read(1, 0, &mut data).unwrap();
            store.read(2, 0, &mut second).unwrap();
            assert_eq!(&data[..4], &[1; 4]);
            if matches!(stage, "slot-synced" | "seal-torn" | "published") {
                assert_eq!(snapshot.id, original.id + 1);
                let seal = fs::read(path.join("segments")).unwrap();
                assert_eq!(seal[24..32], snapshot.id.to_le_bytes());
                assert_eq!(seal[36..], crc32fast::hash(&seal[..36]).to_le_bytes());
                assert_eq!(&data[4..], &[3; 9000]);
                assert_eq!(&second, b"new");
                let mut third = [0; 7];
                store.read(3, 0, &mut third).unwrap();
                assert_eq!(&third, b"created");
            } else {
                assert_eq!(snapshot, original);
                assert_eq!(data, [1; 9004]);
                assert_eq!(&second, b"old");
                assert!(!store.path(3).exists());
            }
            assert!(path.join("undo").is_file());
        }
    }
}
