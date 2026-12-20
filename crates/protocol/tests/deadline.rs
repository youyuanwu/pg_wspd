use std::{
    fs,
    io::ErrorKind,
    os::unix::fs::PermissionsExt,
    thread,
    time::{Duration, Instant},
};

use pg_wspd_protocol::{Client, Identity, Operation, Progress, Server};

#[test]
#[ignore = "real 45s recovery, 5s flush and 30s unanswered request"]
fn external_per_exchange_deadlines() {
    use pg_wspd_protocol::{
        Grant,
        external::{Binding, Client, Completion, Operation, Server, Snapshot, Start},
    };
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    fs::set_permissions(root, fs::Permissions::from_mode(0o700)).unwrap();
    let mut server = Server::bind(root).unwrap();
    let start = Start {
        binding: Binding {
            identity: Identity {
                system_id: 42,
                timeline: 1,
                block_size: 8192,
                segment_size: 1 << 20,
                ..Default::default()
            },
            device: 1,
            inode: 1,
            conversion_id: 1,
            start_lsn: 1 << 20,
            transition: 0,
            pending: None,
        },
        pid: std::process::id(),
        reset: false,
    };
    let wait = |remaining: Duration| {
        thread::sleep(remaining.min(Duration::from_millis(10)));
        Ok(())
    };
    thread::scope(|scope| {
        let client = scope.spawn(|| {
            let grant = Client::start(
                root,
                start,
                None,
                |remaining| {
                    assert!(
                        remaining > Duration::from_secs(240)
                            && remaining <= Duration::from_secs(300)
                    );
                    thread::sleep(Duration::from_millis(10));
                    Ok(())
                },
                |_| Ok(()),
            )
            .unwrap();
            let mut writer =
                Client::connect(root, grant.binding.identity, grant.server, wait).unwrap();
            let before = Instant::now();
            writer.flush((1 << 20) + 4).unwrap();
            assert!(before.elapsed() >= Duration::from_secs(5));
            let before = Instant::now();
            assert_eq!(writer.status().unwrap_err().kind(), ErrorKind::TimedOut);
            assert!((30..33).contains(&before.elapsed().as_secs()));
            assert_eq!(writer.status().unwrap_err().kind(), ErrorKind::NotConnected);
        });
        let mut snapshot = Snapshot {
            id: 1,
            first_segno: 1,
            next_segno: 1,
            through: 0,
        };
        let limit = Instant::now() + Duration::from_secs(65);
        let mut flushed = false;
        while !flushed {
            assert!(Instant::now() < limit);
            if !server
                .serve_one(|_, op| {
                    let mut result = Completion {
                        snapshot,
                        ..Default::default()
                    };
                    match op {
                        Operation::Start(_) => {
                            thread::sleep(Duration::from_secs(45));
                            result.grant = Grant {
                                store_id: 7,
                                generation: 1,
                                transition: 1,
                            };
                        }
                        Operation::Confirm { .. } => {
                            result.ticket = 7;
                            result.checkpointer_ticket = 8;
                        }
                        Operation::Attach => (),
                        Operation::Flush { through } => {
                            thread::sleep(Duration::from_secs(5));
                            snapshot.id += 1;
                            snapshot.next_segno += 1;
                            snapshot.through = through;
                            result.snapshot = snapshot;
                            flushed = true;
                        }
                        _ => unreachable!(),
                    }
                    Ok(result)
                })
                .unwrap()
            {
                thread::sleep(Duration::from_millis(1));
            }
        }
        client.join().unwrap();
    });
    drop(server);
    let config = pg_wspd_protocol::endpoint_config(root).unwrap();
    // The private fixture has no remaining clients or servers.
    unsafe {
        iceoryx2::testing::remove_global_mgmt_segment::<iceoryx2::prelude::ipc::Service>(&config)
    }
    .unwrap();
}

#[test]
fn connected_but_unresponsive_owner_fences_the_client() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    fs::set_permissions(root, fs::Permissions::from_mode(0o700)).unwrap();
    let identity = Identity {
        store_id: 42,
        system_id: 123,
        generation: 1,
        timeline: 1,
        block_size: 8192,
        segment_size: 1 << 20,
    };
    let mut server = Server::bind(root, identity).unwrap();
    thread::scope(|scope| {
        let worker = scope.spawn(|| {
            let mut client = Client::connect(root, identity, Duration::from_millis(250)).unwrap();
            let start = Instant::now();
            assert_eq!(
                client.write(0, b"x").unwrap_err().kind(),
                ErrorKind::TimedOut
            );
            assert!(start.elapsed() < Duration::from_secs(2));
            assert_eq!(client.status().unwrap_err().kind(), ErrorKind::NotConnected);
        });
        let deadline = Instant::now() + Duration::from_secs(2);
        while !server
            .serve_one(|op| {
                assert!(matches!(op, Operation::Attach));
                Ok(Progress::default())
            })
            .unwrap()
        {
            assert!(Instant::now() < deadline);
            thread::sleep(Duration::from_millis(1));
        }
        // Keep the original port alive without processing the submitted write.
        worker.join().unwrap();
    });
    drop(server);
    let config = pg_wspd_protocol::endpoint_config(root).unwrap();
    // The private fixture has no remaining clients or servers.
    unsafe {
        iceoryx2::testing::remove_global_mgmt_segment::<iceoryx2::prelude::ipc::Service>(&config)
    }
    .unwrap();
}
