use std::{
    fs,
    io::{BufRead, BufReader, Write},
    path::Path,
    process::{Child, Command, Stdio},
    time::{Duration, Instant},
};

use super::{Fixture, START, Service};
use pg_wspd_protocol::{
    Binding, Client, Grant, Identity, Operation, Progress, Server, StageMode, publish_record,
};

const STATUS: &str = "SELECT server_id, written_end::pg_lsn - '0/0'::pg_lsn, \
    durable_end::pg_lsn - '0/0'::pg_lsn FROM pg_wspd_ipc_status()";

pub(super) fn run(cmd: &mut Command) -> String {
    let output = cmd.output().unwrap();
    assert!(
        output.status.success(),
        "{cmd:?}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).unwrap().trim().to_owned()
}

pub(super) struct Postgres<'a>(pub(super) &'a Path);

impl Postgres<'_> {
    pub(super) fn ctl(&self) -> Command {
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

pub(super) fn staging_service(root: &Path) -> Service {
    let ipc = root.join("ipc");
    let child = Command::new(env!("CARGO_BIN_EXE_pg_wspd_io"))
        .arg("stage")
        .arg(root.join("target"))
        .arg("--ipc-dir")
        .arg(&ipc)
        .args(["--capacity-bytes", "33554432"])
        .spawn()
        .unwrap();
    let identity = Identity::default();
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

pub(super) fn init_primary(root: &Path, size: u32) {
    let data = root.join("data");
    run(Command::new("initdb")
        .args([
            "--no-sync",
            "--no-locale",
            &format!("--wal-segsize={size}"),
            "-D",
        ])
        .arg(&data));
    writeln!(
        fs::OpenOptions::new()
            .append(true)
            .open(data.join("postgresql.conf"))
            .unwrap(),
        "listen_addresses = ''
             unix_socket_directories = '{}'
             max_wal_senders = 0
             max_replication_slots = 0
             wal_level = minimal
             fsync = on",
        root.display()
    )
    .unwrap();
}

pub(super) fn init_bootstrap(root: &Path, size: u32) {
    init_primary(root, size);
    fs::create_dir(root.join("target")).unwrap();
    writeln!(
        fs::OpenOptions::new()
            .append(true)
            .open(root.join("data/postgresql.conf"))
            .unwrap(),
        "shared_preload_libraries = 'pg_wspd'
             pg_wspd.ipc_directory = '{}/ipc'",
        root.display()
    )
    .unwrap();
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
    assert!(!data.join("pg_wspd.binding.pending").exists());
    fs::remove_file(sentinel).unwrap();
    pg.start_with(bootstrap, None);
    run(pg.ctl().args(["-m", "fast", "stop"]));
    fs::remove_file(data.join("pg_wspd.binding")).unwrap();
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
    let mut server = Server::bind_stage(&ipc).unwrap();
    let mut prefix = Vec::new();
    let mut progress = Progress::default();
    std::thread::scope(|scope| {
        let startup = scope.spawn(|| pg.start_with(bootstrap, Some("interrupted upload")));
        let deadline = Instant::now() + Duration::from_secs(10);
        while prefix.is_empty() {
            assert!(Instant::now() < deadline);
            if !server
                .serve_one(|request| match request {
                    Operation::Stage { start, grant } => {
                        assert_eq!(start.mode, StageMode::Create);
                        *grant = Grant {
                            store_id: 41,
                            generation: 1,
                            transition: 100,
                        };
                        let lsn = start.binding.stage.start();
                        progress = Progress {
                            start_lsn: lsn,
                            written_end: lsn,
                            durable_end: lsn,
                        };
                        Ok(progress)
                    }
                    Operation::Confirm { transition: 100 } => Ok(progress),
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
    let pending = path.join("data/pg_wspd.binding.pending");
    let plan = Binding::load(&pending).unwrap().unwrap();
    assert_eq!(plan.stage.identity.generation, 1);
    // A matching pending upload must re-read the prefix, not append over it.
    progress.written_end += prefix.len() as u64;
    std::thread::scope(|scope| {
        let startup =
            scope.spawn(|| pg.start_with(bootstrap, Some("staged WAL differs from source")));
        let deadline = Instant::now() + Duration::from_secs(10);
        let mut checked = false;
        while !checked {
            assert!(Instant::now() < deadline);
            if !server
                .serve_one(|request| {
                    match request {
                        Operation::Stage { start, grant } => {
                            assert_eq!(start.mode, StageMode::Continue);
                            assert_eq!(start.binding, plan);
                            *grant = Grant {
                                store_id: 41,
                                generation: 2,
                                transition: 101,
                            };
                        }
                        Operation::Confirm { transition: 101 } => (),
                        Operation::Read { lsn, out } => {
                            assert_eq!(lsn, progress.start_lsn);
                            out.copy_from_slice(&prefix);
                            out[0] ^= 1;
                            checked = true;
                        }
                        _ => panic!("unexpected staging operation"),
                    }
                    Ok(progress)
                })
                .unwrap()
            {
                std::thread::sleep(Duration::from_millis(1));
            }
        }
        startup.join().unwrap();
    });
    drop(server);
    let updated = Binding::load(&pending).unwrap().unwrap();
    assert_eq!(updated.stage.identity.generation, 2);
    let _service = staging_service(path);
    pg.start_with(bootstrap, Some("missing or mismatched bootstrap claim"));
    assert_eq!(Binding::load(&pending).unwrap(), Some(updated));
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
    let marker = data.join("pg_wspd.binding");
    let external = "wal_storage_provider=pg_wspd -c pg_wspd.bootstrap=on";
    let incompatible = Some("native WAL storage provider cannot supply external WAL");
    pg.start_with(external, incompatible);
    assert!(!data.join("pg_wspd.binding.pending").exists());
    assert!(!path.join("target/owner").exists());
    assert_eq!(fs::read(&native).unwrap(), original);
    pg.start_with("pg_wspd.bootstrap=off", Some("pg_wspd.store_id"));
    assert!(!marker.exists() && !path.join("target/owner").exists());
    pg.start_with(bootstrap, None);
    run(pg.psql().args(["-c", "CREATE EXTENSION pg_wspd"]));
    let first = Binding::load(&marker).unwrap().unwrap();
    let plan = first.stage;
    assert_ne!(plan.identity.store_id, 0);
    assert_eq!(plan.identity.generation, 1);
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
    let decoded = format!(
        "staged WAL records over IPC through shutdown checkpoint 0/{:08X} ending at 0/{:08X}",
        plan.checkpoint, plan.end
    );
    let log = path.join("postgres.log");
    assert!(fs::read_to_string(&log).unwrap().contains(&decoded));
    let startup_read = format!(
        "pg_wspd startup reading fresh checkpoint 0/{:08X} over IPC",
        plan.checkpoint
    );
    assert!(fs::read_to_string(&log).unwrap().contains(&startup_read));
    let resumed = format!(
        "pg_wspd confirmed fresh WAL recovery end 0/{:08X} over IPC",
        plan.end
    );
    assert!(fs::read_to_string(&log).unwrap().contains(&resumed));
    assert_eq!(
        run(pg.psql().args([
            "-c",
            "SELECT checkpoint_pages > 0 FROM pg_wspd_recovery_stats()"
        ])),
        "t"
    );
    // Let PostgreSQL recycle the original segment. The bound reader must
    // still decode that checkpoint, not the newer native recovery checkpoint.
    run(pg.psql().args(["-c", "SELECT pg_switch_wal(); CHECKPOINT"]));
    assert!(!native.exists());
    run(pg
        .psql()
        .args(["-c", "CREATE TABLE committed AS SELECT 42 AS i"]));
    run(pg.ctl().args(["-m", "immediate", "stop"]));
    drop(service);
    let service = staging_service(path);
    pg.start_with(external, incompatible);
    assert_eq!(Binding::load(&marker).unwrap(), Some(first));
    let offset = fs::metadata(&log).unwrap().len() as usize;
    pg.start_with("pg_wspd.bootstrap=off", None);
    assert!(fs::read_to_string(&log).unwrap()[offset..].contains(&decoded));
    assert!(
        !fs::read_to_string(&log).unwrap()[offset..].contains("startup reading fresh checkpoint")
    );
    assert_eq!(run(pg.psql().args(["-c", "TABLE committed"])), "42");
    let second = Binding::load(&marker).unwrap().unwrap();
    assert_eq!(second.stage.identity.store_id, plan.identity.store_id);
    assert_eq!(second.stage.token, plan.token);
    assert_eq!(second.stage.identity.generation, 2);
    assert_ne!(second.transition, first.transition);
    assert_eq!(fs::read(staged.join(name)).unwrap(), bytes);
    run(pg.ctl().args(["-m", "fast", "stop"]));
    publish_record(&marker, &first).unwrap();
    pg.start_with(bootstrap, Some("stale or mismatched WAL binding"));
    publish_record(&marker, &second).unwrap();
    let offset = fs::metadata(&log).unwrap().len() as usize;
    pg.start_with(bootstrap, None);
    let restarted = fs::read_to_string(&log).unwrap();
    assert!(restarted[offset..].contains(&decoded));
    assert!(!restarted[offset..].contains("startup reading fresh checkpoint"));
    assert_eq!(restarted.matches(&resumed).count(), 1);
    assert_eq!(run(pg.psql().args(["-c", "TABLE committed"])), "42");
    run(pg.ctl().args(["-m", "fast", "stop"]));
    drop(service);
    fs::rename(path.join("target"), path.join("saved")).unwrap();
    fs::create_dir(path.join("target")).unwrap();
    let _empty = staging_service(path);
    pg.start_with(bootstrap, Some("missing or mismatched bootstrap claim"));
    assert!(fs::read_dir(path.join("target")).unwrap().next().is_none());
}

#[test]
#[ignore = "requires the installed PG19 extension; run just test"]
fn startup_reads_without_a_descriptor_but_requires_native_wal_before_writing() {
    withheld_bootstrap(
        false,
        false,
        "pg_wspd cannot resume native WAL after bootstrap",
    );
    withheld_bootstrap(
        true,
        false,
        "bootstrap insertion page differs from verified WAL",
    );
    withheld_bootstrap(false, true, "staged WAL range changed during recovery");
}

fn withheld_bootstrap(corrupt: bool, change_end: bool, expected: &str) {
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
    let hidden = path.join("withheld");
    let pg = Postgres(path);
    let mut server = Server::bind_stage(path.join("ipc")).unwrap();
    let mut wal = Vec::new();
    let mut progress = Progress::default();
    let mut last_page_reads = 0;
    let mut prepared = None;
    let mut resumed = false;
    std::thread::scope(|scope| {
        let startup = scope.spawn(|| pg.start_with("pg_wspd.bootstrap=on", Some(expected)));
        let deadline = Instant::now() + Duration::from_secs(15);
        while !startup.is_finished() {
            assert!(Instant::now() < deadline);
            if !server
                .serve_one(|request| {
                    match request {
                        Operation::Stage { start, grant } => {
                            assert_eq!(start.mode, StageMode::Create);
                            *grant = Grant {
                                store_id: 41,
                                generation: 1,
                                transition: 100,
                            };
                            let start_lsn = start.binding.stage.start();
                            progress = Progress {
                                start_lsn,
                                written_end: start_lsn,
                                durable_end: start_lsn,
                            };
                        }
                        Operation::Confirm { .. } => (),
                        Operation::Write { lsn, bytes } => {
                            assert_eq!(lsn, progress.written_end);
                            wal.extend_from_slice(bytes);
                            progress.written_end += bytes.len() as u64;
                        }
                        Operation::Flush { through } => {
                            assert_eq!(through, progress.written_end);
                            progress.durable_end = through;
                        }
                        Operation::PrepareResume { end, ticket } => {
                            assert_eq!(end, progress.durable_end);
                            prepared = Some(ticket);
                        }
                        Operation::Resume { end, ticket } => {
                            // Both startup and the independent recovery evidence
                            // reader must see the final page before handoff.
                            assert!(last_page_reads >= 2);
                            assert_eq!(prepared.take(), Some(ticket));
                            assert_eq!(end, progress.durable_end);
                            resumed = true;
                            if change_end {
                                return Ok(Progress {
                                    durable_end: end - 1,
                                    ..progress
                                });
                            }
                        }
                        Operation::Attach => {
                            // The postmaster has finished import and independent validation.
                            // Withhold only this disposable cluster's source before startup.
                            if !hidden.exists() {
                                assert!(data.join("pg_wspd.binding").exists());
                                fs::rename(&native, &hidden).unwrap();
                            }
                        }
                        Operation::Read { lsn, out } => {
                            let offset = (lsn - progress.start_lsn) as usize;
                            out.copy_from_slice(&wal[offset..offset + out.len()]);
                            if hidden.exists() && offset + out.len() == wal.len() {
                                assert!(!native.exists());
                                if corrupt {
                                    out[0] ^= 1;
                                }
                                last_page_reads += 1;
                            }
                        }
                        _ => panic!("unexpected bootstrap operation"),
                    }
                    Ok(progress)
                })
                .unwrap()
            {
                std::thread::sleep(Duration::from_micros(100));
            }
        }
        startup.join().unwrap();
    });
    assert!(last_page_reads > 0 && !native.exists());
    assert_eq!(resumed, !corrupt);
    fs::rename(hidden, native).unwrap();
}

#[test]
#[ignore = "requires the installed PG19 extension; run just test"]
fn staged_reader_rejects_invalid_ipc_pages() {
    enum Fault {
        Checksum,
        Read,
        DurableEnd,
    }
    let root = Fixture::new();
    let path = root.path();
    init_bootstrap(path, 1);
    let pg = Postgres(path);
    let service = staging_service(path);
    pg.start_with("pg_wspd.bootstrap=on", None);
    run(pg.ctl().args(["-m", "fast", "stop"]));
    drop(service);

    let marker = path.join("data/pg_wspd.binding");
    let directory = path.join("target/snapshot/pg_wal");
    let segment = fs::read_dir(directory).unwrap().next().unwrap().unwrap();
    let bytes = fs::read(segment.path()).unwrap();
    let mut server = Server::bind_stage(path.join("ipc")).unwrap();
    for (fault, expected) in [
        (Fault::Checksum, "incorrect resource manager data checksum"),
        (Fault::Read, "injected staged page failure"),
        (
            Fault::DurableEnd,
            "staged WAL range changed during recovery",
        ),
    ] {
        let binding = Binding::load(&marker).unwrap().unwrap();
        let stage = binding.stage;
        let progress = Progress {
            start_lsn: stage.start(),
            written_end: stage.end,
            durable_end: stage.end,
        };
        // Supply the original bytes to the independent range checksum pass.
        // Only the decoder's second pass sees the fault.
        let mut checksum_done = false;
        let mut injected = false;
        std::thread::scope(|scope| {
            let startup = scope.spawn(|| pg.start_with("pg_wspd.bootstrap=off", Some(expected)));
            let deadline = Instant::now() + Duration::from_secs(12);
            while !startup.is_finished() {
                assert!(Instant::now() < deadline);
                if !server
                    .serve_one(|request| {
                        match request {
                            Operation::Stage { start, grant } => {
                                assert_eq!(start.mode, StageMode::Verify);
                                assert_eq!(start.binding, binding);
                                *grant = Grant {
                                    store_id: stage.identity.store_id,
                                    generation: stage.identity.generation + 1,
                                    transition: binding.transition.checked_add(1).unwrap_or(1),
                                };
                            }
                            Operation::Confirm { .. } => (),
                            Operation::Read { lsn, out } => {
                                let end = lsn + out.len() as u64;
                                assert!(lsn >= stage.start() && end <= stage.end);
                                let offset = (lsn - stage.start()) as usize;
                                out.copy_from_slice(&bytes[offset..offset + out.len()]);
                                if checksum_done && (lsn..end).contains(&stage.checkpoint) {
                                    injected = true;
                                    match fault {
                                        Fault::Read => {
                                            return Err(std::io::Error::other(
                                                "injected staged page failure",
                                            ));
                                        }
                                        Fault::DurableEnd => {
                                            return Ok(Progress {
                                                durable_end: stage.end - 1,
                                                ..progress
                                            });
                                        }
                                        Fault::Checksum => {
                                            // Change the transaction ID without updating the record CRC.
                                            out[(stage.checkpoint - lsn) as usize + 4] ^= 1;
                                        }
                                    }
                                }
                                checksum_done |= end == stage.end;
                            }
                            _ => panic!("unexpected operation during read-only validation"),
                        }
                        Ok(progress)
                    })
                    .unwrap()
                {
                    std::thread::sleep(Duration::from_micros(100));
                }
            }
            startup.join().unwrap();
        });
        assert!(injected);
    }
}

impl Postgres<'_> {
    pub(super) fn psql(&self) -> Command {
        let mut cmd = Command::new("psql");
        cmd.env_remove("PGHOSTADDR")
            .env("PGOPTIONS", "-c statement_timeout=6000");
        cmd.args(["-XAtq", "-v", "ON_ERROR_STOP=1", "-d", "postgres", "-h"])
            .arg(self.0);
        cmd
    }

    pub(super) fn interactive(&self) -> Child {
        self.psql()
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap()
    }

    fn session(&self, expected: &str) -> Child {
        let mut child = self.interactive();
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

fn crash_backend(pg: &Postgres<'_>, expected: &str) {
    crash_session(pg, pg.session(expected));
}

pub(super) fn crash_session(pg: &Postgres<'_>, mut victim: Child) {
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
    wait_for_reset(pg, offset);
}

pub(super) fn wait_for_reset(pg: &Postgres<'_>, offset: usize) {
    let log = pg.0.join("postgres.log");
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

#[test]
#[ignore = "requires the installed PG19 extension; run just test"]
fn fences_generations_and_recovers_an_interrupted_transfer() {
    let root = Fixture::new();
    let path = root.path();
    init_bootstrap(path, 1);
    let pg = Postgres(path);
    let data = path.join("data");
    let marker = data.join("pg_wspd.binding");
    let service = staging_service(path);
    let bootstrap = "pg_wspd.bootstrap=on";
    pg.start_with(bootstrap, None);
    run(pg.psql().args(["-c", "CREATE EXTENSION pg_wspd"]));
    let first = Binding::load(&marker).unwrap().unwrap();
    let mut stale = Client::connect(&service.ipc, first.stage.identity, super::TIMEOUT).unwrap();
    assert!(stale.status().is_ok());
    let expected = run(pg.psql().args(["-c", STATUS]));
    crash_backend(&pg, &expected);
    let second = Binding::load(&marker).unwrap().unwrap();
    assert_eq!(second.stage.identity.generation, 2);
    assert_eq!(
        stale.status().unwrap_err().kind(),
        std::io::ErrorKind::NotConnected
    );
    assert!(Client::connect(&service.ipc, first.stage.identity, super::TIMEOUT).is_err());
    assert_eq!(run(pg.psql().args(["-c", STATUS])), expected);
    let mut previous =
        Client::connect(&service.ipc, second.stage.identity, super::TIMEOUT).unwrap();
    run(pg.ctl().args(["-m", "fast", "stop"]));
    assert!(previous.status().is_err(), "dead owner still served");

    // Prevent local publication after the service persists its proposal.
    let blocked = data.join("pg_wspd.binding.next");
    fs::create_dir(&blocked).unwrap();
    pg.start_with(bootstrap, Some("pg_wspd bootstrap failed"));
    assert_eq!(Binding::load(&marker).unwrap(), Some(second));
    assert!(Client::connect(&service.ipc, second.stage.identity, super::TIMEOUT).is_err());
    fs::remove_dir(blocked).unwrap();
    drop(previous);
    drop(stale);
    drop(service);
    let _service = staging_service(path);
    pg.start_with(bootstrap, None);
    let third = Binding::load(&marker).unwrap().unwrap();
    assert_eq!(third.stage.identity.generation, 3);
    assert_eq!(third.stage.identity.store_id, first.stage.identity.store_id);
    run(pg.ctl().args(["-m", "fast", "stop"]));

    let copy = path.join("copy");
    fs::create_dir(&copy).unwrap();
    run(Command::new("cp")
        .arg("-a")
        .arg(&data)
        .arg(copy.join("data")));
    Postgres(&copy).start_with(bootstrap, Some("WAL binding does not match this cluster"));
    assert_eq!(Binding::load(&marker).unwrap(), Some(third));
}
