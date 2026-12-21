use std::{
    fs::{self, DirBuilder},
    io::ErrorKind,
    os::unix::fs::DirBuilderExt,
    path::{Path, PathBuf},
    process::{Child, Command},
    thread,
    time::{Duration, Instant},
};

use pg_wspd_protocol::{
    Binding, Client, Identity, MAX_CLIENTS, MAX_PAYLOAD, Stage, StageMode, Start, publish_record,
};

#[path = "service/external.rs"]
mod external;
#[path = "service/postgres.rs"]
mod postgres;

const ID: Identity = Identity {
    store_id: 41,
    system_id: 57,
    generation: 12,
    timeline: 1,
    block_size: 8192,
    segment_size: 1 << 20,
};
const START: u64 = (2 << 20) - 3;
const TIMEOUT: Duration = Duration::from_secs(2);

#[test]
fn competing_owners_and_lost_confirmation() {
    use std::{env, io, os::unix::fs::MetadataExt};

    // Each claimant needs its own PID and a common, isolated working directory.
    const CHILD: &str = "PG_WSPD_TEST_CLAIMANT";
    const TEST: &str = "competing_owners_and_lost_confirmation";
    if let Ok(role) = env::var(CHILD) {
        let pid = std::process::id();
        let data = fs::metadata(".").unwrap();
        let marker = Path::new("./pg_wspd.binding.pending");
        let previous = Binding::load(marker).unwrap();
        let binding = previous.unwrap_or(Binding {
            stage: Stage {
                identity: Identity {
                    store_id: 0,
                    generation: 0,
                    ..ID
                },
                device: data.dev(),
                inode: data.ino(),
                token: 123,
                checkpoint: u64::from(ID.segment_size) + 40,
                end: u64::from(ID.segment_size) + 160,
                checksum: 42,
            },
            transition: 0,
        });
        fs::write("postmaster.pid", pid.to_string()).unwrap();
        let start = Start {
            binding,
            mode: if previous.is_some() {
                StageMode::Continue
            } else {
                StageMode::Create
            },
            pid,
            reset: false,
        };
        let ipc = env::current_dir().unwrap().join("ipc");
        let result = Client::stage(
            &ipc,
            start,
            TIMEOUT,
            None,
            |_| {
                thread::sleep(Duration::from_millis(1));
                Ok(())
            },
            |next| {
                publish_record(marker, &next)?;
                if role == "interrupt" {
                    return Err(io::Error::other("lost confirmation"));
                }
                Ok(())
            },
        );
        match role.as_str() {
            "interrupt" => {
                assert!(matches!(result, Err(e) if e.to_string() == "lost confirmation"))
            }
            "compete" => {
                assert!(matches!(result, Err(e) if e.to_string().contains("live postmaster")))
            }
            "own" => {
                let (mut client, _, next) = result.unwrap();
                assert_eq!(next.stage.identity.generation, 2);
                assert!(
                    Command::new(env::current_exe().unwrap())
                        .args(["--exact", TEST])
                        .env(CHILD, "compete")
                        .status()
                        .unwrap()
                        .success()
                );
                assert_eq!(Binding::load(marker).unwrap(), Some(next));
                client.write(next.stage.start(), b"prefix").unwrap();
                assert_eq!(client.status().unwrap().written_end, next.stage.start() + 6);
                let stage = next.stage;
                let attach = || Client::connect(&ipc, stage.identity, TIMEOUT).unwrap();
                assert!(attach().prepare_resume(&stage, 123).is_err());
                client.write(stage.start() + 6, &[0; 154]).unwrap();
                client.flush(stage.end).unwrap();
                client.prepare_resume(&stage, 123).unwrap();
                assert!(attach().resume_checkpoint(&stage, 124).is_err());
                let wrong = Stage {
                    end: stage.end - 8,
                    ..stage
                };
                assert!(attach().resume_checkpoint(&wrong, 123).is_err());
                assert!(client.resume_checkpoint(&stage, 123).is_err());
                let mut startup = attach();
                startup.resume_checkpoint(&stage, 123).unwrap();
                assert!(startup.resume_checkpoint(&stage, 123).is_err());
                assert_eq!(attach().status().unwrap().durable_end, stage.end);
            }
            _ => panic!("unexpected claimant"),
        }
        return;
    }

    let root = Fixture::new();
    fs::create_dir(root.path().join("target")).unwrap();
    for role in ["interrupt", "own"] {
        let _service = postgres::staging_service(root.path());
        assert!(
            Command::new(env::current_exe().unwrap())
                .args(["--exact", TEST])
                .env(CHILD, role)
                .current_dir(root.path())
                .status()
                .unwrap()
                .success()
        );
    }
}

struct Fixture(tempfile::TempDir);

impl Fixture {
    fn new() -> Self {
        let root = Self(tempfile::tempdir().unwrap());
        DirBuilder::new()
            .mode(0o700)
            .create(root.path().join("ipc"))
            .unwrap();
        root
    }

    fn path(&self) -> &Path {
        self.0.path()
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        use iceoryx2::prelude::{CallbackProgression, Node, NodeState, ipc};

        let config = pg_wspd_protocol::endpoint_config(&self.path().join("ipc")).unwrap();
        // Neither side can clean up after a joint service and PostgreSQL crash.
        Node::<ipc::Service>::list(&config, |node| {
            if let NodeState::Dead(view) = node {
                // Another cleaner may have finished since this node was listed.
                view.blocking_remove_stale_resources(TIMEOUT).unwrap();
            }
            CallbackProgression::Continue
        })
        .unwrap();
        // The fixture owns the namespace. All clients, threads and the child
        // service are gone before the temporary directory is released.
        unsafe { iceoryx2::testing::remove_global_mgmt_segment::<ipc::Service>(&config) }.unwrap();
    }
}

struct Service {
    child: Child,
    ipc: PathBuf,
    identity: Identity,
}

fn command(root: &Path, action: &str, system_id: u64) -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_pg_wspd_io"));
    cmd.arg(action).arg(root.join("store")).args([
        "--store-id",
        "41",
        "--system-id",
        &system_id.to_string(),
        "--start-lsn",
        &START.to_string(),
        "--segment-size",
        &ID.segment_size.to_string(),
        "--capacity-bytes",
        "65544",
    ]);
    cmd
}

impl Service {
    fn start(root: &Path, init: bool) -> Self {
        Self::start_for(root, init, ID.system_id)
    }

    fn start_for(root: &Path, init: bool, system_id: u64) -> Self {
        let ipc = root.join("ipc");
        let identity = Identity { system_id, ..ID };
        if init {
            assert!(command(root, "init", system_id).status().unwrap().success());
        }
        let child = command(root, "serve", system_id)
            .arg("--ipc-dir")
            .arg(&ipc)
            .args(["--generation", "12"])
            .spawn()
            .unwrap();
        let mut service = Self {
            child,
            ipc,
            identity,
        };
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            assert!(
                service.child.try_wait().unwrap().is_none(),
                "service exited at startup"
            );
            match Client::connect(&service.ipc, identity, TIMEOUT) {
                Ok(_) => return service,
                Err(error)
                    if matches!(
                        error.kind(),
                        ErrorKind::ConnectionRefused | ErrorKind::NotConnected
                    ) && Instant::now() < deadline =>
                {
                    thread::sleep(Duration::from_millis(10))
                }
                Err(error) => panic!("service did not become ready: {error}"),
            }
        }
    }

    fn client(&self) -> Client {
        Client::connect(&self.ipc, self.identity, TIMEOUT).unwrap()
    }

    fn crash(mut self) {
        self.child.kill().unwrap();
        self.child.wait().unwrap();
    }
}

impl Drop for Service {
    fn drop(&mut self) {
        if self.child.try_wait().unwrap().is_none() {
            // Only signal the child owned by this fixture.
            if unsafe { libc::kill(self.child.id() as i32, libc::SIGTERM) } != 0 {
                eprintln!("SIGTERM failed: {}", std::io::Error::last_os_error());
            }
            let deadline = Instant::now() + TIMEOUT;
            while self.child.try_wait().unwrap().is_none() && Instant::now() < deadline {
                thread::sleep(Duration::from_millis(5));
            }
            if self.child.try_wait().unwrap().is_none() {
                self.child.kill().unwrap();
            }
            let status = self.child.wait().unwrap();
            if !thread::panicking() {
                assert!(status.success(), "unclean service shutdown: {status}");
            }
        }
    }
}

#[test]
fn cross_client_flush_survives_service_loss_without_rebinding_old_clients() {
    let root = Fixture::new();
    let service = Service::start(root.path(), true);
    let mut writer = service.client();
    let mut other = service.client();
    let payload: Vec<_> = (0..MAX_PAYLOAD).map(|n| (n % 251) as u8).collect();
    writer.write(START, b"abc").unwrap();
    writer.write(START + 3, &payload).unwrap();
    let end = START + 3 + MAX_PAYLOAD as u64;
    let status = other.status().unwrap();
    assert_eq!((status.written_end, status.durable_end), (end, START));
    let mut cross = [0; 5];
    other.read(START + 1, &mut cross).unwrap();
    assert_eq!(cross, [b'b', b'c', 0, 1, 2]);
    assert_eq!(other.flush(end).unwrap(), end);
    writer.write(end, b"tail").unwrap();
    service.crash();
    let started = Instant::now();
    assert!(other.status().is_err());
    assert!(started.elapsed() < TIMEOUT + Duration::from_secs(1));
    assert_eq!(other.status().unwrap_err().kind(), ErrorKind::NotConnected);

    // Same namespace, identity and generation, but a different server port.
    let service = Service::start(root.path(), false);
    assert_eq!(
        writer.write(end, b"bad").unwrap_err().kind(),
        ErrorKind::NotConnected
    );
    assert_eq!(writer.status().unwrap_err().kind(), ErrorKind::NotConnected);
    let mut reader = service.client();
    let recovered = reader.status().unwrap();
    assert_eq!((recovered.written_end, recovered.durable_end), (end, end));
    let mut actual = vec![0; MAX_PAYLOAD];
    reader.read(START + 3, &mut actual).unwrap();
    assert_eq!(actual, payload);
    assert_eq!(
        reader.read(end, &mut [0]).unwrap_err().kind(),
        ErrorKind::UnexpectedEof
    );
    assert_eq!(reader.flush(end).unwrap(), end);
    let raw = fs::read(root.path().join("store/pg_wal/000000010000000000000002")).unwrap();
    assert_eq!(&raw[..MAX_PAYLOAD], payload);
    assert!(raw[MAX_PAYLOAD..].iter().all(|&byte| byte == 0));
}

#[test]
fn identity_bounds_and_concurrent_appends() {
    let root = Fixture::new();
    let service = Service::start(root.path(), true);
    for wrong in [
        Identity {
            generation: 11,
            ..ID
        },
        Identity { store_id: 17, ..ID },
        Identity {
            block_size: 4096,
            ..ID
        },
    ] {
        assert!(
            matches!(Client::connect(&service.ipc, wrong, TIMEOUT), Err(e) if e.kind() == ErrorKind::NotConnected)
        );
    }
    let mut observer = service.client();
    assert_eq!(
        observer.write(START, b"cross").unwrap_err().kind(),
        ErrorKind::InvalidInput
    );
    assert_eq!(
        observer
            .write(START, &vec![0; MAX_PAYLOAD + 1])
            .unwrap_err()
            .kind(),
        ErrorKind::InvalidInput
    );
    let ipc = &service.ipc;
    let ready = &std::sync::Barrier::new(2);
    let winners = thread::scope(|scope| {
        let handles = (*b"ab").map(|value| {
            scope.spawn(move || {
                let client = Client::connect(ipc, ID, TIMEOUT);
                ready.wait();
                let mut client = client.unwrap();
                match client.write(START, &[value; 3]) {
                    Ok(()) => Some(value),
                    Err(error) if error.kind() == ErrorKind::InvalidInput => None,
                    Err(error) => panic!("unexpected append error: {error}"),
                }
            })
        });
        handles
            .into_iter()
            .filter_map(|h| h.join().unwrap())
            .collect::<Vec<_>>()
    });
    assert_eq!(winners.len(), 1);
    let mut data = [0; 3];
    observer.read(START, &mut data).unwrap();
    assert_eq!(data, [winners[0]; 3]);
    observer.write(START + 3, &vec![42; MAX_PAYLOAD]).unwrap();
    let end = START + 3 + MAX_PAYLOAD as u64;
    assert_eq!(
        observer.write(end, b"beyond").unwrap_err().kind(),
        ErrorKind::StorageFull
    );
    assert_eq!(observer.flush(end).unwrap(), end);
}

#[test]
fn client_admission_is_bounded_and_releases_dropped_ports() {
    let root = Fixture::new();
    let service = Service::start(root.path(), true);
    let mut clients: Vec<_> = (0..MAX_CLIENTS).map(|_| service.client()).collect();
    assert!(
        matches!(Client::connect(&service.ipc, ID, TIMEOUT), Err(e) if e.kind() == ErrorKind::WouldBlock)
    );
    clients.pop();
    assert_eq!(service.client().status().unwrap().written_end, START);
}

#[test]
fn failed_barrier_fences_all_clients() {
    let root = Fixture::new();
    let service = Service::start(root.path(), true);
    let mut a = service.client();
    let mut b = service.client();
    a.write(START, b"abc").unwrap();
    fs::write(root.path().join("store/manifest.next"), b"blocked").unwrap();
    assert!(b.flush(START + 3).is_err());
    assert!(a.status().is_err());
    assert!(Client::connect(&service.ipc, ID, TIMEOUT).is_err());
}
