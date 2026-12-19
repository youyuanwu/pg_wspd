use std::{
    fs,
    io::ErrorKind,
    os::unix::fs::PermissionsExt,
    thread,
    time::{Duration, Instant},
};

use pg_wspd_protocol::{Client, Identity, Operation, Progress, Server};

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
