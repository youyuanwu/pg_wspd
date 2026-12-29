use std::{
    alloc::{GlobalAlloc, Layout, System},
    cell::Cell,
    env, io,
    os::unix::fs::MetadataExt,
};

use pg_wspd_protocol::{
    external::{Binding, Client, Handoff, Start, wait},
    load_record,
};

#[path = "recovery.rs"]
mod recovery;

use super::{
    Command, Duration, ErrorKind, Fixture, ID, Identity, Instant, MAX_PAYLOAD, Path, Service, fs,
    publish_record, thread,
};

const BASE: u64 = 1 << 20;
const CHILD: &str = "PG_WSPD_SEGMENT_OWNER";

#[global_allocator]
static ALLOCATOR: CountAllocations = CountAllocations;

struct CountAllocations;

thread_local! {
    static ALLOCATIONS: Cell<usize> = const { Cell::new(0) };
}

// Count only the requesting thread, not the harness or service process.
unsafe impl GlobalAlloc for CountAllocations {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        ALLOCATIONS.set(ALLOCATIONS.get().wrapping_add(1));
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) }
    }
}

fn persist(binding: Binding) -> io::Result<()> {
    publish_record(Path::new("./external.binding"), &binding)
}

fn claim(role: &str) {
    let root = env::current_dir().unwrap();
    let ipc = root.join("ipc");
    let data = fs::metadata(".").unwrap();
    let pid = std::process::id();
    fs::write("postmaster.pid", pid.to_string()).unwrap();
    let start = Start {
        binding: load_record(Path::new(Binding::FILE))
            .unwrap()
            .unwrap_or(Binding {
                identity: Identity {
                    store_id: 0,
                    generation: 0,
                    ..ID
                },
                device: data.dev(),
                inode: data.ino(),
                conversion_id: 42,
                start_lsn: BASE,
                transition: 0,
                pending: None,
            }),
        pid,
        reset: false,
    };
    if role == "reserve" {
        fs::write("PG_VERSION", "19").unwrap();
        assert!(Client::start(&ipc, start, None, wait, persist).is_err());
        fs::remove_file("PG_VERSION").unwrap();
        assert!(!root.join("target/images").exists());
    }
    if matches!(role, "reserve" | "interrupt") {
        let lost = Client::start(&ipc, start, None, wait, |_| {
            Err(io::Error::other("interrupted grant"))
        });
        assert_eq!(lost.unwrap_err().to_string(), "interrupted grant");
        return;
    }
    let grant = Client::start(&ipc, start, None, wait, persist).unwrap();
    let id = grant.binding.identity;
    let attach = || Client::connect(&ipc, id, grant.server, wait).unwrap();
    let mut early = attach();
    assert!(attach().write(1, 0, b"bad", 0).is_err());
    assert!(attach().read(1, 0, &mut [0], &mut [0]).is_err());
    assert!(
        Client::startup(
            &ipc,
            Handoff {
                ticket: grant.ticket ^ 1,
                ..grant
            },
            wait
        )
        .is_err()
    );
    let mut stale = grant;
    stale.snapshot.id += 1;
    assert!(Client::startup(&ipc, stale, wait).is_err());
    let mut startup = Client::startup(&ipc, grant, wait).unwrap();
    assert!(Client::startup(&ipc, grant, wait).is_err());
    assert!(Client::connect(&ipc, Identity { timeline: 2, ..id }, grant.server, wait).is_err());
    let mut wrong = grant;
    wrong.checkpointer_ticket = grant.ticket;
    assert!(Client::checkpointer(&ipc, wrong, wait).is_err());
    wrong = grant;
    wrong.binding.identity.timeline = 2;
    assert!(Client::checkpointer(&ipc, wrong, wait).is_err());
    let mut checkpointer = Client::checkpointer(&ipc, grant, wait).unwrap();
    assert!(Client::checkpointer(&ipc, grant, wait).is_err());
    let renew = Start {
        binding: grant.binding,
        ..start
    };
    assert!(Client::start(&ipc, renew, None, wait, persist).is_err());
    assert_eq!(early.status().unwrap(), grant.snapshot);
    match role {
        #[cfg(feature = "telemetry")]
        "telemetry" => {
            startup.resume(BASE).unwrap();
            let payload = b"private WAL payload";
            early.write(1, 0, payload, 0).unwrap();
            let through = BASE + payload.len() as u64;
            early.flush(through).unwrap();
            early.write(1, payload.len() as u32, b"tail", 0).unwrap();
            early.flush(through).unwrap();
            early.flush(through + 4).unwrap();
        }
        "first" => {
            assert_eq!(id.generation, 1);
            assert_eq!(grant.snapshot.through, 0);
            startup.resume(BASE).unwrap();
            assert!(startup.resume(BASE).is_err());
            assert!(Client::startup(&ipc, grant, wait).is_err());
            let mut writer = attach();
            assert!(writer.write(1, 0, b"bad", 3).is_err());
            assert!(writer.write(1, ID.segment_size - 1, b"bad", 0).is_err());
            assert!(writer.write(u64::MAX, 0, b"bad", 0).is_err());
            assert!(writer.write(1, 0, &[0; MAX_PAYLOAD + 1], 0).is_err());
            // Allow at most one allocation per request, independent of payload size.
            let allocations = ALLOCATIONS.get();
            writer.write(1, 0, b"wal\0", 8188).unwrap();
            writer.write(1, 8192, &[7; MAX_PAYLOAD], 0).unwrap();
            let snap = early.flush(BASE + 4).unwrap();
            let count = ALLOCATIONS.get() - allocations;
            assert!(
                count <= 3,
                "{count} allocations for three live WAL requests"
            );
            assert_eq!(snap.through, BASE + 4);
            writer.write(1, 0, b"wal\0tail", 8184).unwrap();
            writer.write(2, 0, b"new", 0).unwrap();
            let new = Client::start(
                &ipc,
                Start {
                    reset: true,
                    ..renew
                },
                Some(grant.server),
                wait,
                persist,
            )
            .unwrap();
            assert_eq!(new.snapshot, snap);
            assert_eq!(new.binding.identity.generation, 2);
            assert_eq!(
                checkpointer.remove(1).unwrap_err().kind(),
                ErrorKind::NotConnected
            );
            let mut pinned = Client::checkpointer(&ipc, new, wait).unwrap();
            assert_eq!(
                pinned.remove(1).unwrap_err().kind(),
                ErrorKind::NotConnected
            );
            assert_eq!(
                writer.flush(BASE + 8).unwrap_err().kind(),
                ErrorKind::NotConnected
            );
            assert!(early.status().is_err());
            assert!(Client::connect(&ipc, id, grant.server, wait).is_err());
            let mut recovery = Client::startup(&ipc, new, wait).unwrap();
            let mut bytes = [9; 10];
            let mut coverage = [0; 2];
            recovery.read(1, 0, &mut bytes, &mut coverage).unwrap();
            assert_eq!(bytes, *b"wal\0\0\0\0\0\0\0");
            assert_eq!(coverage, [15, 0]);
            assert_eq!(
                recovery
                    .read(2, 0, &mut bytes, &mut coverage)
                    .unwrap_err()
                    .kind(),
                ErrorKind::NotFound
            );
            let mut batch = [0; MAX_PAYLOAD];
            let mut bits = [0; MAX_PAYLOAD / 8];
            recovery.read(1, 8192, &mut batch, &mut bits).unwrap();
            assert!(batch.iter().all(|&b| b == 7) && bits.iter().all(|&b| b == 255));
            recovery.resume(BASE + 3).unwrap();
            assert!(recovery.write(1, 0, b"bad!", 0).is_err());
            recovery.write(1, 0, b"wal!", 8188).unwrap();
            let second = recovery.flush(BASE + 4).unwrap();
            assert!(second.id > snap.id);
            recovery.write(1, 4, b"unpublished", 0).unwrap();
            fs::write("server", new.server.to_string()).unwrap();
            let deadline = Instant::now() + Duration::from_secs(10);
            while !Path::new("crashed").exists() {
                assert!(Instant::now() < deadline);
                thread::sleep(Duration::from_millis(5));
            }
            let before = Instant::now();
            assert!(recovery.status().is_err());
            assert!(before.elapsed() < Duration::from_secs(2));
            assert_eq!(
                recovery.status().unwrap_err().kind(),
                ErrorKind::NotConnected
            );
        }
        "restart" => {
            assert_eq!(id.generation, 3);
            let prior = fs::read_to_string("server").unwrap().parse().unwrap();
            assert_ne!(grant.server, prior);
            assert!(Client::connect(&ipc, id, prior, wait).is_err());
            assert_eq!(grant.snapshot.through, BASE + 4);
            let mut data = [0; 8];
            startup.read(1, 0, &mut data, &mut [0]).unwrap();
            assert_eq!(&data, b"wal!\0\0\0\0");
            startup.resume(2 * BASE).unwrap();
            assert_eq!(startup.status().unwrap(), grant.snapshot);
            early.write(2, 0, b"next", 0).unwrap();
            startup.flush(2 * BASE + 4).unwrap();
            assert_eq!(
                early.write(3, 0, b"x", 0).unwrap_err().kind(),
                ErrorKind::StorageFull
            );
            early.write(2, 4, b"dirty", 0).unwrap();
            assert!(attach().remove(1).is_err());
            assert!(checkpointer.remove(2).is_err());
            assert_eq!(checkpointer.remove(1).unwrap(), 2);
            assert!(checkpointer.remove(1).is_err());
            assert!(checkpointer.remove(2).is_err());
            assert_eq!(early.status().unwrap().first_segno, 2);
            early.write(3, 0, b"reused", 0).unwrap();
            fs::rename("target/images/segments", "target/images/held").unwrap();
            assert!(early.flush(2 * BASE + 9).is_err());
            assert!(startup.status().is_err());
            fs::rename("target/images/held", "target/images/segments").unwrap();
        }
        "reclaimed" => {
            // Reopen after retirement but before a successful data barrier.
            assert_eq!(grant.snapshot.first_segno, 2);
            assert_eq!(grant.snapshot.next_segno, 3);
            let mut image = [1; 9];
            startup.read(2, 0, &mut image, &mut [0; 2]).unwrap();
            assert_eq!(&image, b"next\0\0\0\0\0");
            startup.resume(2 * BASE + 4).unwrap();
            early.write(3, 0, b"wal", 0).unwrap();
            early.flush(2 * BASE + 4).unwrap();
            early.write(2, 4, b"busy", 0).unwrap();
            assert_eq!(checkpointer.remove(2).unwrap(), 2);
            early.flush(3 * BASE + 3).unwrap();
            assert_eq!(checkpointer.remove(2).unwrap(), 3);
        }
        _ => panic!("unknown external claimant"),
    }
}

fn service(root: &Path) -> Service {
    service_with_capacity(root, 2 * BASE)
}

fn service_with_capacity(root: &Path, capacity: u64) -> Service {
    start_service(
        root,
        capacity,
        Command::new(env!("CARGO_BIN_EXE_pg_wspd_io")),
    )
}

fn start_service(root: &Path, capacity: u64, mut command: Command) -> Service {
    let ipc = root.join("ipc");
    let child = command
        .env("PG_WSPD_TEST_CRASH_AFTER", root.join("crash-after"))
        .arg("external")
        .arg(root.join("target"))
        .arg("--ipc-dir")
        .arg(&ipc)
        .args(["--capacity-bytes", &capacity.to_string()])
        .spawn()
        .unwrap();
    let mut service = Service {
        child,
        ipc,
        identity: ID,
    };
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        assert!(service.child.try_wait().unwrap().is_none());
        // A mismatched pin is rejected before sending any request.
        if matches!(Client::connect(&service.ipc, ID, 0, wait), Err(e) if e.to_string() == "WAL storage owner changed")
        {
            return service;
        }
        assert!(Instant::now() < deadline);
        thread::sleep(Duration::from_millis(10));
    }
}

#[cfg(feature = "telemetry")]
#[test]
fn otlp_export() {
    use std::{
        io::{BufRead, BufReader, Read, Write},
        net::TcpListener,
    };

    if let Ok(role) = env::var(CHILD) {
        return claim(&role);
    }
    for sampler in ["always_off", "always_on"] {
        let root = Fixture::new();
        fs::create_dir(root.path().join("target")).unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let mut command = Command::new(env!("CARGO_BIN_EXE_pg_wspd_io"));
        command
            .env_clear()
            .env(
                "OTEL_EXPORTER_OTLP_ENDPOINT",
                format!("http://{}", listener.local_addr().unwrap()),
            )
            .env("OTEL_TRACES_SAMPLER", sampler)
            .env("OTEL_BSP_SCHEDULE_DELAY", "60000");
        let service = start_service(root.path(), 2 * BASE, command);
        assert!(
            Command::new(env::current_exe().unwrap())
                .args(["--exact", "external::otlp_export"])
                .current_dir(root.path())
                .env(CHILD, "telemetry")
                .status()
                .unwrap()
                .success()
        );
        let mut exports = std::collections::BTreeMap::new();
        thread::scope(|scope| {
            let shutdown = scope.spawn(move || drop(service));
            while !shutdown.is_finished() {
                let (mut stream, _) = match listener.accept() {
                    Ok(connection) => connection,
                    Err(e) if e.kind() == ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(5));
                        continue;
                    }
                    Err(e) => panic!("OTLP receiver: {e}"),
                };
                stream.set_read_timeout(Some(super::TIMEOUT)).unwrap();
                let mut reader = BufReader::new(&stream);
                let mut headers = String::new();
                while !headers.ends_with("\r\n\r\n") {
                    assert!(reader.read_line(&mut headers).unwrap() > 0);
                }
                let path = headers.split_whitespace().nth(1).unwrap().to_owned();
                let length = headers
                    .to_ascii_lowercase()
                    .lines()
                    .find_map(|s| s.strip_prefix("content-length: "))
                    .unwrap()
                    .parse()
                    .unwrap();
                let mut body = vec![0; length];
                reader.read_exact(&mut body).unwrap();
                exports.insert(path, String::from_utf8_lossy(&body).into_owned());
                stream
                    .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                    .unwrap();
            }
        });
        let metrics = &exports["/v1/metrics"];
        for name in ["requests", "errors", "duration"] {
            assert!(metrics.contains(&format!("pg_wspd.storage.{name}")));
        }
        if sampler == "always_on" {
            let traces = &exports["/v1/traces"];
            // Creation, an existing-file rewrite and a receipt-only advance.
            // Only initial retention publication and segment creation sync directories.
            assert_eq!(traces.matches("wal.sync_dirty").count(), 3);
            assert_eq!(traces.matches("directory.sync").count(), 2);
            for name in [
                "storage.request",
                "wal.save_undo",
                "wal.publish_manifest",
                "manifest.slot_sync",
                "manifest.seal_sync",
                "wal.write_block",
            ] {
                assert!(traces.contains(name), "missing {name}");
            }
        } else {
            assert!(!exports.contains_key("/v1/traces"));
        }
        assert!(
            exports
                .values()
                .all(|data| !data.contains("private WAL payload"))
        );
    }
}

fn reject_target(path: &Path, mode: &str, target: &str, expected: &str) {
    let mut child = Command::new(env!("CARGO_BIN_EXE_pg_wspd_io"))
        .arg(mode)
        .arg(path.join(target))
        .arg("--ipc-dir")
        .arg(path.join("ipc"))
        .args(["--capacity-bytes", "2097152"])
        .stderr(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    while child.try_wait().unwrap().is_none() {
        if Instant::now() >= deadline {
            child.kill().unwrap();
            child.wait().unwrap();
            panic!("{mode} did not reject {target}");
        }
        thread::sleep(Duration::from_millis(10));
    }
    let rejected = child.wait_with_output().unwrap();
    assert!(!rejected.status.success());
    let error = String::from_utf8_lossy(&rejected.stderr);
    assert!(error.contains(expected), "{error}");
}

#[test]
fn segment_lifecycle() {
    if let Ok(role) = env::var(CHILD) {
        return claim(&role);
    }
    let root = Fixture::new();
    fs::create_dir(root.path().join("target")).unwrap();
    fs::write(root.path().join("target/owner"), "staging").unwrap();
    reject_target(
        root.path(),
        "external",
        "target",
        "not an external WAL target",
    );
    fs::remove_file(root.path().join("target/owner")).unwrap();
    let spawn = |role| {
        Command::new(env::current_exe().unwrap())
            .args(["--exact", "external::segment_lifecycle"])
            .current_dir(root.path())
            .env(CHILD, role)
            .spawn()
            .unwrap()
    };
    let reserve = service(root.path());
    assert!(spawn("reserve").wait().unwrap().success());
    drop(reserve);
    let first = service(root.path());
    assert!(pg_wspd_protocol::Client::connect(&first.ipc, ID, super::TIMEOUT).is_err());
    let mut owner = spawn("first");
    let deadline = Instant::now() + Duration::from_secs(10);
    while !root.path().join("server").exists() {
        assert!(owner.try_wait().unwrap().is_none());
        assert!(Instant::now() < deadline);
        thread::sleep(Duration::from_millis(5));
    }
    first.crash();
    fs::write(root.path().join("crashed"), "").unwrap();
    assert!(owner.wait().unwrap().success());
    let second = service(root.path());
    assert!(spawn("interrupt").wait().unwrap().success());
    assert!(spawn("restart").wait().unwrap().success());
    drop(second);
    let _third = service(root.path());
    assert!(spawn("reclaimed").wait().unwrap().success());
}
