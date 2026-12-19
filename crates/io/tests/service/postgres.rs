use std::{
    fs,
    io::{BufRead, BufReader, Write},
    path::Path,
    process::{Child, Command, Stdio},
    time::{Duration, Instant},
};

use super::{Fixture, START, Service};
use pg_wspd_protocol::{Client, Identity, Operation, Progress, Server, Stage, StageMode};

const STATUS: &str = "SELECT server_id, written_end::pg_lsn - '0/0'::pg_lsn, \
    durable_end::pg_lsn - '0/0'::pg_lsn FROM pg_wspd_ipc_status()";

fn run(cmd: &mut Command) -> String {
    let output = cmd.output().unwrap();
    assert!(
        output.status.success(),
        "{cmd:?}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).unwrap().trim().to_owned()
}

struct Postgres<'a>(&'a Path);

impl Postgres<'_> {
    fn ctl(&self) -> Command {
        let mut cmd = Command::new("pg_ctl");
        cmd.arg("-D")
            .arg(self.0.join("data"))
            .args(["-w", "-t", "15"]);
        cmd
    }

    fn start(&self, generation: u64, failure: Option<&str>) {
        self.start_with(&format!("pg_wspd.generation={generation}"), failure);
    }

    fn start_with(&self, option: &str, failure: Option<&str>) {
        let log = self.0.join("postgres.log");
        let offset = fs::metadata(&log).map_or(0, |m| m.len() as usize);
        let result = self
            .ctl()
            .arg("-l")
            .arg(&log)
            .arg("-o")
            .arg(format!("-c {option}"))
            .arg("start")
            .output()
            .unwrap();
        let text = fs::read_to_string(log).unwrap();
        let messages = &text[offset..];
        match failure {
            Some(expected) => assert!(
                !result.status.success() && messages.contains(expected),
                "{messages}"
            ),
            None => assert!(result.status.success(), "{messages}"),
        }
    }
}

fn staging_service(root: &Path) -> Service {
    let ipc = root.join("ipc");
    let child = Command::new(env!("CARGO_BIN_EXE_pg_wspd_io"))
        .arg("stage")
        .arg(root.join("target"))
        .arg("--ipc-dir")
        .arg(&ipc)
        .args(["--store-id", "41", "--capacity-bytes", "33554432"])
        .spawn()
        .unwrap();
    let identity = Identity {
        store_id: 41,
        ..Default::default()
    };
    let mut service = Service {
        child,
        ipc,
        identity,
    };
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        assert!(service.child.try_wait().unwrap().is_none());
        match Client::connect(&service.ipc, identity, super::TIMEOUT) {
            Err(e) if e.to_string() == "no bootstrap claim" => return service,
            Err(e)
                if Instant::now() < deadline
                    && matches!(
                        e.kind(),
                        std::io::ErrorKind::ConnectionRefused | std::io::ErrorKind::NotConnected
                    ) =>
            {
                std::thread::sleep(Duration::from_millis(10));
            }
            Err(e) => panic!("staging service failed: {e}"),
            Ok(_) => panic!("staging service admitted a client without a claim"),
        }
    }
}

fn init_bootstrap(root: &Path, size: u32) {
    let data = root.join("data");
    run(Command::new("initdb")
        .args([
            "--no-sync",
            "--no-locale",
            &format!("--wal-segsize={size}"),
            "-D",
        ])
        .arg(&data));
    fs::create_dir(root.join("target")).unwrap();
    writeln!(
        fs::OpenOptions::new()
            .append(true)
            .open(data.join("postgresql.conf"))
            .unwrap(),
        "listen_addresses = ''
             unix_socket_directories = '{}'
             shared_preload_libraries = 'pg_wspd'
             pg_wspd.ipc_directory = '{}/ipc'
             pg_wspd.store_id = '41'
             max_wal_senders = 0
             max_replication_slots = 0
             wal_level = minimal
             fsync = on",
        root.display(),
        root.display()
    )
    .unwrap();
}

fn crash_backend(pg: &Postgres<'_>, expected: &str) {
    let mut victim = pg.session(expected);
    writeln!(victim.stdin.as_mut().unwrap(), "SELECT pg_backend_pid();").unwrap();
    let mut pid = String::new();
    BufReader::new(victim.stdout.as_mut().unwrap())
        .read_line(&mut pid)
        .unwrap();
    let pid: i32 = pid.trim().parse().unwrap();
    assert!(pid > 1);
    let log = pg.0.join("postgres.log");
    let offset = fs::metadata(&log).unwrap().len() as usize;
    assert_eq!(unsafe { libc::kill(pid, libc::SIGKILL) }, 0);
    victim.wait().unwrap();
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let text = fs::read_to_string(&log).unwrap();
        if text[offset..].contains("database system is ready to accept connections") {
            assert!(text[offset..].contains("all server processes terminated; reinitializing"));
            break;
        }
        assert!(Instant::now() < deadline, "{text}");
        std::thread::sleep(Duration::from_millis(50));
    }
}

// Launch directly, not via pg_ctl, so we can assert the postmaster exit code.
fn start_managed(pg: &Postgres<'_>) -> (Child, i32) {
    let log = pg.0.join("postgres.log");
    let mut postmaster = Command::new("postgres")
        .env("LC_ALL", "C")
        .arg("-D")
        .arg(pg.0.join("data"))
        .stderr(fs::File::create(&log).unwrap())
        .spawn()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let text = fs::read_to_string(&log).unwrap();
        assert!(
            postmaster.try_wait().unwrap().is_none() && Instant::now() < deadline,
            "{text}"
        );
        if text.contains("database system is ready to accept connections") {
            let pid: i32 = text
                .split_once("pg_wspd started managed storage service (PID ")
                .unwrap()
                .1
                .split_once(')')
                .unwrap()
                .0
                .parse()
                .unwrap();
            assert!(pid > 1);
            let status = fs::read_to_string(format!("/proc/{pid}/status")).unwrap();
            assert!(
                status
                    .lines()
                    .any(|line| line == format!("PPid:\t{}", postmaster.id()))
            );
            return (postmaster, pid);
        }
        std::thread::sleep(Duration::from_millis(25));
    }
}

fn wait_for_exit(pg: &Postgres<'_>, mut postmaster: Child, service: i32, expected: i32) {
    let deadline = Instant::now() + Duration::from_secs(12);
    let log = pg.0.join("postgres.log");
    while postmaster.try_wait().unwrap().is_none() {
        assert!(
            Instant::now() < deadline,
            "{}",
            fs::read_to_string(&log).unwrap()
        );
        std::thread::sleep(Duration::from_millis(25));
    }
    assert_eq!(
        postmaster.wait().unwrap().code(),
        Some(expected),
        "{}",
        fs::read_to_string(log).unwrap()
    );
    assert!(!Path::new(&format!("/proc/{service}")).exists());
    assert!(!pg.0.join("data/postmaster.pid").exists());
    fs::File::open(pg.0.join("target"))
        .unwrap()
        .try_lock()
        .unwrap();
}

fn init_managed(path: &Path) -> Postgres<'_> {
    init_bootstrap(path, 1);
    writeln!(
        fs::OpenOptions::new()
            .append(true)
            .open(path.join("data/postgresql.conf"))
            .unwrap(),
        "pg_wspd.bootstrap = on
         pg_wspd.service_mode = managed
         pg_wspd.storage_directory = '{}/target'
         pg_wspd.capacity_bytes = '33554432'
         restart_after_crash = on",
        path.display()
    )
    .unwrap();
    Postgres(path)
}

#[test]
#[ignore = "requires the installed PG19 extension; run just test"]
fn managed_service_is_required_until_final_shutdown() {
    let root = Fixture::new();
    let path = root.path();
    let pg = init_managed(path);

    let mut external = staging_service(path);
    pg.start_with("fsync=on", Some("pg_wspd managed service startup failed"));
    assert!(external.child.try_wait().unwrap().is_none());
    drop(external);

    // A startup error after launch must release the target for the next start.
    pg.start_with("fsync=off", Some("bootstrap requires fsync=on"));
    fs::File::open(path.join("target"))
        .unwrap()
        .try_lock()
        .unwrap();
    let (postmaster, pid) = start_managed(&pg);
    run(pg.psql().args([
        "-c",
        "CREATE EXTENSION pg_wspd; CREATE TABLE durable AS SELECT 42 AS i;",
    ]));
    let expected = run(pg.psql().args(["-c", STATUS]));
    crash_backend(&pg, &expected);
    assert_eq!(run(pg.psql().args(["-c", STATUS])), expected);
    assert_eq!(
        fs::read_to_string(path.join("postgres.log"))
            .unwrap()
            .matches("started managed storage service")
            .count(),
        1
    );

    // The daemon handles SIGTERM and returns 0. No client request should be
    // needed to discover its exit, even with restart_after_crash enabled.
    let mut session = pg.session(&expected);
    assert_eq!(unsafe { libc::kill(pid, libc::SIGTERM) }, 0);
    wait_for_exit(&pg, postmaster, pid, 1);
    session.wait().unwrap();
    let text = fs::read_to_string(path.join("postgres.log")).unwrap();
    assert!(
        text.contains(&format!(
            "required extension child (PID {pid}) exited with exit code 0"
        )),
        "{text}"
    );

    let (postmaster, pid) = start_managed(&pg);
    assert_eq!(unsafe { libc::kill(pid, libc::SIGKILL) }, 0);
    wait_for_exit(&pg, postmaster, pid, 1);

    let (postmaster, pid) = start_managed(&pg);
    assert_eq!(unsafe { libc::kill(pid, libc::SIGSTOP) }, 0);
    run(pg.ctl().args(["-m", "immediate", "-W", "stop"]));
    wait_for_exit(&pg, postmaster, pid, 1);
    assert!(
        fs::read_to_string(path.join("postgres.log"))
            .unwrap()
            .contains("forcing shutdown of extension child")
    );

    let (postmaster, pid) = start_managed(&pg);
    assert_eq!(run(pg.psql().args(["-c", "TABLE durable"])), "42");
    run(pg.ctl().args(["-m", "fast", "-W", "stop"]));
    wait_for_exit(&pg, postmaster, pid, 0);
    let control = run(Command::new("pg_controldata")
        .env("LC_ALL", "C")
        .arg(path.join("data")));
    assert!(
        control
            .lines()
            .any(|line| line.starts_with("Database cluster state:") && line.ends_with("shut down"))
    );
}

#[test]
#[ignore = "requires the installed PG19 extension; run just test"]
fn postmaster_loss_releases_managed_store() {
    let root = Fixture::new();
    let pg = init_managed(root.path());
    let (mut postmaster, pid) = start_managed(&pg);
    // PG19's postmaster.pid line 7 contains the SysV key and segment ID.
    let shmid = fs::read_to_string(root.path().join("data/postmaster.pid"))
        .unwrap()
        .lines()
        .nth(6)
        .unwrap()
        .split_whitespace()
        .nth(1)
        .unwrap()
        .parse()
        .unwrap();
    postmaster.kill().unwrap();
    assert!(!postmaster.wait().unwrap().success());
    let deadline = Instant::now() + Duration::from_secs(5);
    // Restart the isolated cluster to recover both PostgreSQL and IPC resources.
    // Descriptor cleanup can finish after /proc/PID/exe disappears, and the
    // other children can take longer than the service to detect parent death.
    loop {
        let mut info = std::mem::MaybeUninit::<libc::shmid_ds>::uninit();
        assert_eq!(
            unsafe { libc::shmctl(shmid, libc::IPC_STAT, info.as_mut_ptr()) },
            0
        );
        if unsafe { info.assume_init() }.shm_nattch == 0
            && !Path::new(&format!("/proc/{pid}/exe")).exists()
            && fs::File::open(root.path().join("target"))
                .unwrap()
                .try_lock()
                .is_ok()
        {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "orphaned managed service or PostgreSQL children still attached"
        );
        std::thread::sleep(Duration::from_millis(25));
    }
    let (postmaster, pid) = start_managed(&pg);
    run(pg.ctl().args(["-m", "immediate", "-W", "stop"]));
    wait_for_exit(&pg, postmaster, pid, 0);
}

#[test]
#[ignore = "requires the installed PG19 extension; run just test"]
fn rejects_invalid_bootstrap_sources_and_populated_targets() {
    let root = Fixture::new();
    let path = root.path();
    init_bootstrap(path, 16);
    let data = path.join("data");
    let wal = data.join("pg_wal");
    let control = run(Command::new("pg_controldata").env("LC_ALL", "C").arg(&data));
    let field = |key| {
        control
            .lines()
            .find_map(|line| line.strip_prefix(key))
            .unwrap()
            .trim()
    };
    let file = wal.join(field("Latest checkpoint's REDO WAL file:"));
    let checkpoint = field("Latest checkpoint location:")
        .split_once('/')
        .unwrap()
        .1;
    let offset = usize::from_str_radix(checkpoint, 16).unwrap() % (16 << 20);
    let mut bytes = fs::read(&file).unwrap();
    let _service = staging_service(path);
    let pg = Postgres(path);
    let bootstrap = "pg_wspd.bootstrap=on";
    pg.start_with(
        "pg_wspd.bootstrap=on -c fsync=off",
        Some("bootstrap requires fsync=on"),
    );
    let partial = file.with_extension("partial");
    fs::write(&partial, []).unwrap();
    pg.start_with(bootstrap, Some("unexpected bootstrap WAL file"));
    fs::remove_file(partial).unwrap();
    bytes[offset + 30] ^= 1;
    fs::write(&file, &bytes).unwrap();
    pg.start_with(bootstrap, Some("invalid bootstrap WAL"));
    assert!(fs::read_dir(path.join("target")).unwrap().next().is_none());
    bytes[offset + 30] ^= 1;
    fs::write(&file, &bytes).unwrap();
    let sentinel = path.join("target/existing");
    fs::write(&sentinel, b"existing").unwrap();
    pg.start_with(bootstrap, Some("bootstrap target is not empty"));
    assert_eq!(fs::read(&sentinel).unwrap(), b"existing");
    assert_eq!(fs::read(&file).unwrap(), bytes);
    assert!(!data.join("pg_wspd.stage.pending").exists());
    fs::remove_file(sentinel).unwrap();
    pg.start_with(bootstrap, None);
    run(pg.ctl().args(["-m", "fast", "stop"]));
    fs::remove_file(data.join("pg_wspd.stage")).unwrap();
    pg.start_with(bootstrap, Some("bootstrap requires a fresh initdb cluster"));
}

#[test]
#[ignore = "requires the installed PG19 extension; run just test"]
fn only_resumes_a_matching_pending_import() {
    let root = Fixture::new();
    let path = root.path();
    init_bootstrap(path, 1);
    let bootstrap = "pg_wspd.bootstrap=on";
    let pg = Postgres(path);
    let ipc = path.join("ipc");

    // Simulate a service that accepted the reservation, then failed on the
    // first upload. No special failure path is needed in the extension.
    let mut server = Server::bind_stage(&ipc, 41).unwrap();
    let mut prefix = Vec::new();
    std::thread::scope(|scope| {
        let startup = scope.spawn(|| pg.start_with(bootstrap, Some("interrupted upload")));
        let deadline = Instant::now() + Duration::from_secs(10);
        while prefix.is_empty() {
            assert!(Instant::now() < deadline);
            if !server
                .serve_one(|request| match request {
                    Operation::Stage {
                        stage,
                        mode: StageMode::Create,
                    } => Ok(Progress {
                        start_lsn: stage.start(),
                        written_end: stage.start(),
                        durable_end: stage.start(),
                    }),
                    Operation::Write { bytes, .. } => {
                        prefix.extend_from_slice(bytes);
                        Err(std::io::Error::other("interrupted upload"))
                    }
                    _ => panic!("unexpected staging operation"),
                })
                .unwrap()
            {
                std::thread::sleep(Duration::from_millis(1));
            }
        }
        startup.join().unwrap();
    });
    drop(server);
    let pending = path.join("data/pg_wspd.stage.pending");
    let plan = Stage::load(&pending).unwrap().unwrap();
    let _service = staging_service(path);
    pg.start_with(bootstrap, Some("missing or mismatched bootstrap claim"));
    assert_eq!(Stage::load(&pending).unwrap(), Some(plan));

    // Restore the matching service-side claim with an accepted prefix.
    let (mut uploader, _) =
        Client::stage(&ipc, plan, StageMode::Create, super::TIMEOUT, None, |_| {
            std::thread::sleep(Duration::from_millis(1));
            Ok(())
        })
        .unwrap();
    uploader.write(plan.start(), &prefix).unwrap();
    pg.start_with(bootstrap, None);
    assert!(!pending.exists());
    assert_eq!(
        Stage::load(&path.join("data/pg_wspd.stage")).unwrap(),
        Some(plan)
    );
    assert_eq!(uploader.status().unwrap().durable_end, plan.end);
    assert!(uploader.flush(plan.end).is_err());
    run(pg.ctl().args(["-m", "fast", "stop"]));
}

#[test]
#[ignore = "requires the installed PG19 extension; run just test"]
fn stages_initdb_once_and_keeps_native_wal() {
    let root = Fixture::new();
    let path = root.path();
    init_bootstrap(path, 1);
    let data = path.join("data");
    let control = run(Command::new("pg_controldata").env("LC_ALL", "C").arg(&data));
    let name = control
        .lines()
        .find_map(|line| line.strip_prefix("Latest checkpoint's REDO WAL file:"))
        .unwrap()
        .trim();
    let native = data.join("pg_wal").join(name);
    let original = fs::read(&native).unwrap();
    let service = staging_service(path);
    let pg = Postgres(path);
    let bootstrap = "pg_wspd.bootstrap=on";
    let marker = data.join("pg_wspd.stage");
    pg.start_with("pg_wspd.bootstrap=off", Some("pg_wspd.generation"));
    assert!(!marker.exists() && !path.join("target/claim").exists());
    pg.start_with(bootstrap, None);
    run(pg.psql().args([
        "-c",
        "CREATE EXTENSION pg_wspd; CREATE TABLE committed AS SELECT 42 AS i;",
    ]));
    let plan = Stage::load(&marker).unwrap().unwrap();
    assert_eq!(Stage::load(&path.join("target/claim")).unwrap(), Some(plan));
    let end = (plan.end - plan.start()) as usize;
    assert!(end > 0 && end < original.len());
    let staged = path.join("target/snapshot/pg_wal");
    let bytes = fs::read(staged.join(name)).unwrap();
    assert_eq!(&bytes[..end], &original[..end]);
    assert!(bytes[end..].iter().all(|&b| b == 0));
    assert!(native.exists());
    let dump = run(Command::new("pg_waldump").arg("-p").arg(&staged).args([
        "-s",
        &format!("0/{:X}", plan.checkpoint),
        "-n",
        "1",
    ]));
    assert!(dump.contains("CHECKPOINT_SHUTDOWN"), "{dump}");
    assert_eq!(run(pg.psql().args(["-c", "SELECT record_end::pg_lsn = durable_end::pg_lsn FROM pg_wspd_recovery_stats(), pg_wspd_ipc_status()"])), "t");
    run(pg.ctl().args(["-m", "immediate", "stop"]));
    drop(service);
    let service = staging_service(path);
    pg.start_with(bootstrap, None);
    assert_eq!(run(pg.psql().args(["-c", "TABLE committed"])), "42");
    assert_eq!(Stage::load(&marker).unwrap(), Some(plan));
    assert_eq!(fs::read(staged.join(name)).unwrap(), bytes);
    run(pg.ctl().args(["-m", "fast", "stop"]));
    drop(service);
    fs::rename(path.join("target"), path.join("saved")).unwrap();
    fs::create_dir(path.join("target")).unwrap();
    let _empty = staging_service(path);
    pg.start_with(bootstrap, Some("missing or mismatched bootstrap claim"));
    assert!(fs::read_dir(path.join("target")).unwrap().next().is_none());
}

impl Postgres<'_> {
    fn psql(&self) -> Command {
        let mut cmd = Command::new("psql");
        cmd.env_remove("PGHOSTADDR")
            .env("PGOPTIONS", "-c statement_timeout=6000");
        cmd.args(["-XAtq", "-v", "ON_ERROR_STOP=1", "-d", "postgres", "-h"])
            .arg(self.0);
        cmd
    }

    fn session(&self, expected: &str) -> Child {
        let mut child = self
            .psql()
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        writeln!(child.stdin.as_mut().unwrap(), "{STATUS};").unwrap();
        let mut line = String::new();
        BufReader::new(child.stdout.as_mut().unwrap())
            .read_line(&mut line)
            .unwrap();
        assert_eq!(line.trim(), expected);
        child
    }
}

impl Drop for Postgres<'_> {
    fn drop(&mut self) {
        if self.0.join("data/postmaster.pid").exists() {
            let status = self
                .ctl()
                .args(["-m", "immediate", "stop"])
                .status()
                .unwrap();
            assert!(status.success() || std::thread::panicking());
        }
    }
}

fn rejected(mut session: Child, message: &str) {
    writeln!(session.stdin.as_mut().unwrap(), "{STATUS};").unwrap();
    let result = session.wait_with_output().unwrap();
    let error = String::from_utf8_lossy(&result.stderr);
    assert!(
        !result.status.success() && error.contains(message),
        "{error}"
    );
}

#[test]
#[ignore = "requires the installed PG19 extension; run just test"]
fn pins_service_across_backends_and_fences_on_failure() {
    let root = Fixture::new();
    let path = root.path();
    let data = path.join("data");
    run(Command::new("initdb")
        .args(["--no-sync", "--no-locale", "--wal-segsize=1", "-D"])
        .arg(&data));
    let control = run(Command::new("pg_controldata").env("LC_ALL", "C").arg(&data));
    let system_id = control
        .lines()
        .find_map(|line| line.strip_prefix("Database system identifier:"))
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    writeln!(
        fs::OpenOptions::new()
            .append(true)
            .open(data.join("postgresql.conf"))
            .unwrap(),
        "listen_addresses = ''
         unix_socket_directories = '{}'
         shared_preload_libraries = 'pg_wspd'
         pg_wspd.ipc_directory = '{}/ipc'
         pg_wspd.store_id = '41'
         autovacuum = off",
        path.display(),
        path.display()
    )
    .unwrap();
    let pg = Postgres(path);
    pg.start(12, Some("pg_wspd IPC startup failed"));
    let service = Service::start_for(path, true, system_id);
    pg.start(11, Some("wrong WAL owner, generation or store identity"));
    pg.start(12, None);
    run(pg
        .psql()
        .arg("-c")
        .arg("CREATE EXTENSION pg_wspd; CHECKPOINT;"));
    let expected = format!("{}|{START}|{START}", service.client().server_id());

    crash_backend(&pg, &expected);
    let session = pg.session(&expected);
    assert_eq!(run(pg.psql().arg("-c").arg(STATUS)), expected);

    service.crash();
    let service = Service::start_for(path, false, system_id);
    let failure = pg.psql().args(["-c", "SELECT 1"]).output().unwrap();
    assert!(!failure.status.success());
    assert!(
        fs::read_to_string(path.join("postgres.log"))
            .unwrap()
            .contains("WAL storage owner changed")
    );
    rejected(session, "IPC probe is fenced");
    run(pg.ctl().args(["-m", "fast", "stop"]));

    pg.start(12, None);
    let replacement = format!("{}|{START}|{START}", service.client().server_id());
    assert_ne!(replacement, expected);
    let session = pg.session(&replacement);
    let pid = service.child.id() as i32;
    assert_eq!(unsafe { libc::kill(pid, libc::SIGSTOP) }, 0);
    let start = Instant::now();
    rejected(session, "WAL IPC response timed out");
    assert!(start.elapsed() < Duration::from_secs(5));
    assert_eq!(unsafe { libc::kill(pid, libc::SIGCONT) }, 0);
    run(pg.ctl().args(["-m", "fast", "stop"]));
}
