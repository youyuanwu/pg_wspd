//! Crash and lost-completion cases on real, postmaster-owned external WAL.

use std::io::{BufRead, BufReader};

use pg_wspd_protocol::ProcessWatch;
use pg_wspd_storage::{SegmentStore, StoreConfig};

use super::*;
use crate::postgres::{init_primary, wait_for_reset};

#[path = "readiness.rs"]
mod readiness;

const SETTINGS: &str = "pg_wspd.bootstrap=on -c restart_after_crash=off -c autovacuum=off \
                        -c wal_buffers=128kB -c wal_writer_delay=10s";
const CAPACITY: u64 = 16 * BASE;
const TAIL_MESSAGE: &str =
    "SELECT pg_logical_emit_message(false, 'tail', repeat('x', 2048), true) - '0/0'";

fn start(pg: &Postgres<'_>) {
    owner_start(pg, SETTINGS, "cutover", false, None);
}

fn sql(pg: &Postgres<'_>, query: &str) -> String {
    run(pg.psql().args(["-c", query]))
}

fn connected(pg: &Postgres<'_>) -> (std::process::Child, u32) {
    let mut session = pg.interactive();
    writeln!(session.stdin.as_mut().unwrap(), "SELECT pg_backend_pid();").unwrap();
    let mut line = String::new();
    BufReader::new(session.stdout.as_mut().unwrap())
        .read_line(&mut line)
        .unwrap();
    (session, line.trim().parse().unwrap())
}

fn open_store(path: &Path, binding: Binding, capacity_bytes: u64) -> SegmentStore {
    let id = binding.identity;
    SegmentStore::open(
        path.join("target/images"),
        StoreConfig {
            store_id: id.store_id,
            system_id: id.system_id,
            timeline: id.timeline,
            segment_size: id.segment_size,
            block_size: id.block_size,
            start_lsn: binding.start_lsn,
            capacity_bytes,
        },
    )
    .unwrap()
}

fn checkpoint(pg: &Postgres<'_>) {
    sql(pg, "SELECT pg_switch_wal()");
    sql(pg, "CHECKPOINT");
    assert_eq!(
        sql(
            pg,
            "SELECT redo_lsn < checkpoint_lsn FROM pg_control_checkpoint()"
        ),
        "t"
    );
}

fn seed_commits(pg: &Postgres<'_>) {
    sql(pg, "CREATE TABLE ack (i int PRIMARY KEY)");
    checkpoint(pg);
    commit_batch(pg, 1);
}

fn insert_lsn(pg: &Postgres<'_>) -> u64 {
    sql(pg, "SELECT pg_current_wal_insert_lsn() - '0/0'")
        .parse()
        .unwrap()
}

fn check_stale_write(pg: &Postgres<'_>, stale: &mut Client) {
    let pos = insert_lsn(pg);
    assert_eq!(
        stale
            .write(pos / BASE, (pos % BASE) as u32, b"stale", 0)
            .unwrap_err()
            .to_string(),
        "stale external WAL generation or store"
    );
}

fn flush_lsn(pg: &Postgres<'_>) -> u64 {
    sql(pg, "SELECT pg_current_wal_flush_lsn() - '0/0'")
        .parse()
        .unwrap()
}

fn commit_batch(pg: &Postgres<'_>, first: i32) {
    let mut ledger = fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(pg.0.join("acknowledged"))
        .unwrap();
    thread::scope(|scope| {
        let workers: Vec<_> = (first..first + 4)
            .map(|n| {
                scope.spawn(move || sql(pg, &format!("INSERT INTO ack VALUES ({n}) RETURNING i")))
            })
            .collect();
        for worker in workers {
            writeln!(ledger, "{}", worker.join().unwrap()).unwrap();
            ledger.sync_all().unwrap();
        }
    });
    fs::File::open(pg.0).unwrap().sync_all().unwrap();
}

fn check_acks(pg: &Postgres<'_>) {
    let ledger = fs::read_to_string(pg.0.join("acknowledged")).unwrap();
    assert_eq!(
        sql(pg, "SELECT i FROM ack WHERE i > 0 ORDER BY i"),
        ledger.trim()
    );
    Binding::require_empty(&pg.0.join("data")).unwrap();
}

fn verify_second_batch_after_crash(pg: &Postgres<'_>) {
    check_acks(pg);
    commit_batch(pg, 5);
    run(pg.ctl().args(["-m", "immediate", "stop"]));
    start(pg);
    check_acks(pg);
    run(pg.ctl().args(["-m", "fast", "stop"]));
}

fn wait_until_stopped(pg: &Postgres<'_>, expected: &str) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while pg.0.join("data/postmaster.pid").exists() {
        assert!(Instant::now() < deadline, "postmaster survived {expected}");
        thread::sleep(Duration::from_millis(10));
    }
    Binding::require_empty(&pg.0.join("data")).unwrap();
}

fn wait_for_exit(pg: &Postgres<'_>, offset: usize, expected: &str) {
    wait_until_stopped(pg, expected);
    let log = fs::read_to_string(pg.0.join("postgres.log")).unwrap();
    let messages = &log[offset..];
    assert!(
        messages
            .lines()
            .any(|line| line.contains("PANIC") && line.contains(expected)),
        "{messages}"
    );
}

fn lost(mut service: Service) {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if let Some(status) = service.child.try_wait().unwrap() {
            assert_eq!(status.code(), Some(86));
            break;
        }
        assert!(Instant::now() < deadline, "service did not reach the fault");
        thread::sleep(Duration::from_millis(10));
    }
    fs::remove_file(service.ipc.with_file_name("crash-after")).unwrap();
}

fn startup_fixture(path: &Path, external: bool) -> (Option<Service>, std::path::PathBuf) {
    if external {
        init_bootstrap(path, 1);
        (
            Some(service_with_capacity(path, CAPACITY)),
            path.join("target/images/pg_wal"),
        )
    } else {
        init_primary(path, 1);
        (None, path.join("data/pg_wal"))
    }
}

fn startup_command(pg: &Postgres<'_>, external: bool, settings: &str) -> Command {
    if external {
        owner_command(pg, &format!("{SETTINGS} -c {settings}"), "cutover")
    } else {
        let mut cmd = owner_command(
            pg,
            &format!("wal_storage_provider=native -c autovacuum=off -c {settings}"),
            "1",
        );
        cmd.env_remove("PG_WSPD_TEST_OWNER");
        cmd
    }
}

fn control_field<'a>(control: &'a str, key: &str) -> &'a str {
    control
        .lines()
        .find_map(|l| l.strip_prefix(key))
        .unwrap()
        .trim()
}

#[test]
#[ignore = "requires the PG19 cutover adapter; run just recovery-test"]
fn minimal_end_of_recovery_checkpoint() {
    for external in [false, true] {
        let root = Fixture::new();
        let path = root.path();
        let (_service, _) = startup_fixture(path, external);
        let pg = Postgres(path);
        let log = path.join("postgres.log");
        run(&mut startup_command(&pg, external, "wal_level=minimal"));
        sql(&pg, "CREATE TABLE proof(i int)");
        checkpoint(&pg);
        sql(&pg, "INSERT INTO proof VALUES (42)");
        run(pg.ctl().args(["-m", "immediate", "stop"]));
        let offset = fs::metadata(&log).unwrap().len() as usize;
        // Trap startup itself: after readiness a backend or the WAL writer
        // can already have advanced the flush position past the checkpoint.
        let result = startup_command(&pg, external, "track_commit_timestamp=on")
            .env("PG_WSPD_TEST_CRASH_STARTUP_IO", "flush")
            .output()
            .unwrap();
        let text = fs::read_to_string(&log).unwrap();
        let messages = &text[offset..];
        assert!(
            result.status.success() && messages.contains("checkpoint complete: end-of-recovery"),
            "{messages}"
        );
        assert_eq!(sql(&pg, "SHOW track_commit_timestamp"), "on");
        assert_eq!(sql(&pg, "SELECT i FROM proof"), "42");
        run(pg.ctl().args(["-m", "fast", "stop"]));
    }
}

#[test]
#[ignore = "requires the PG19 cutover adapter; run just recovery-test"]
fn first_start_parameter_flush() {
    for (external, interrupt_write) in [(false, false), (true, false), (true, true)] {
        let root = Fixture::new();
        let path = root.path();
        let (_service, wal) = startup_fixture(path, external);
        let pg = Postgres(path);
        let data = path.join("data");
        let log = path.join("postgres.log");
        let control = || run(Command::new("pg_controldata").env("LC_ALL", "C").arg(&data));
        let initial = control();
        assert_eq!(control_field(&initial, "wal_level setting:"), "replica");
        let launch = || startup_command(&pg, external, "wal_level=minimal");
        let crash = |point: &str| {
            check_owner_start(
                &pg,
                launch().env("PG_WSPD_TEST_CRASH_STARTUP_IO", point),
                Some("exited with exit code 86"),
            );
        };
        if interrupt_write {
            // The unpublished write must be undone. Retry then needs the
            // parameter change *after* a new end-of-recovery checkpoint.
            crash("write");
            assert_eq!(
                control_field(&control(), "Database cluster state:"),
                "in crash recovery"
            );
        }
        crash("flush");
        let stopped = control();
        let checkpoint = control_field(&stopped, "Latest checkpoint location:");
        assert_eq!(
            checkpoint != control_field(&initial, "Latest checkpoint location:"),
            interrupt_write
        );
        assert_eq!(control_field(&stopped, "wal_level setting:"), "replica");
        let dump = run(Command::new("pg_waldump")
            .arg("-p")
            .arg(&wal)
            .args(["-s", checkpoint, "-n", "2"]));
        assert!(
            dump.contains("CHECKPOINT_SHUTDOWN")
                && dump.contains("PARAMETER_CHANGE")
                && dump.contains("wal_level=minimal"),
            "{dump}"
        );
        let offset = fs::metadata(&log).unwrap().len() as usize;
        if external {
            assert_eq!(
                control_field(&stopped, "Database cluster state:"),
                "in crash recovery"
            );
            // Keep the fault armed: replay must apply the published record,
            // not generate another parameter change on the next startup.
            run(launch().env("PG_WSPD_TEST_CRASH_STARTUP_IO", "flush"));
            Binding::require_empty(&data).unwrap();
        } else {
            assert_eq!(stopped, initial);
            run(&mut launch());
        }
        let text = fs::read_to_string(&log).unwrap();
        assert_eq!(
            text[offset..].contains("redo starts at"),
            external,
            "{}",
            &text[offset..]
        );
        assert_eq!(control_field(&control(), "wal_level setting:"), "minimal");
        sql(&pg, "CREATE TABLE proof(i int)");
        sql(&pg, "INSERT INTO proof VALUES (42)");
        run(pg.ctl().args(["-m", "immediate", "stop"]));
        run(&mut launch());
        assert_eq!(sql(&pg, "SELECT i FROM proof"), "42");
        run(pg.ctl().args(["-m", "fast", "stop"]));
    }
}

#[test]
#[ignore = "requires the cutover and fault-injection builds; run just recovery-test"]
fn lost_mutation_replies() {
    let root = Fixture::new();
    let path = root.path();
    init_bootstrap(path, 1);
    let pg = Postgres(path);
    let data = path.join("data");
    let armed = path.join("crash-after");
    let binding = || Binding::load_import(&data).unwrap().unwrap();
    let control = fs::read(data.join("global/pg_control")).unwrap();
    for (op, expected) in [
        ("chunk", "pg_wspd external WAL import:"),
        ("flush", "pg_wspd external WAL import:"),
        ("activate", "pg_wspd external WAL import:"),
        ("resume", "external WAL resume failed"),
    ] {
        let service = service_with_capacity(path, CAPACITY);
        fs::write(&armed, op).unwrap();
        owner_start(&pg, SETTINGS, "cutover", false, Some(expected));
        lost(service);
        if matches!(op, "chunk" | "flush") {
            let pending = binding();
            assert_eq!(pending.phase(&data).unwrap(), Conversion::Pending);
            assert!(!pending.retired(&data).unwrap());
            assert_eq!(fs::read(data.join("global/pg_control")).unwrap(), control);
            for file in pending.inventory(&data).unwrap().files {
                let bytes = fs::read(data.join("pg_wal").join(name(file.start))).unwrap();
                assert_eq!(crc32fast::hash(&bytes), file.checksum);
            }
            continue;
        }
        assert!(path.join("target/external.active").is_file());
        assert!(binding().retired(&data).unwrap());
        assert_eq!(
            binding().phase(&data).unwrap(),
            if op == "activate" {
                Conversion::Retiring
            } else {
                Conversion::Active
            }
        );
    }

    let mut service = service_with_capacity(path, CAPACITY);
    start(&pg);
    sql(&pg, "CREATE TABLE ack (i int PRIMARY KEY)");
    for (i, (op, statement, panic)) in [
        (
            "chunk",
            "SELECT pg_logical_emit_message(false, 'chunk', repeat('x', 350000), true)",
            "external WAL write failed",
        ),
        (
            "flush",
            "INSERT INTO ack VALUES (0)",
            "external WAL flush failed",
        ),
        ("flush", "CHECKPOINT", "external WAL flush failed"),
        ("remove", "CHECKPOINT", "external WAL removal failed"),
    ]
    .into_iter()
    .enumerate()
    {
        checkpoint(&pg);
        commit_batch(&pg, 1 + 4 * i as i32);
        let before = binding();
        let redo = sql(&pg, "SELECT redo_wal_file FROM pg_control_checkpoint()");
        let segment = path.join("target/images/pg_wal").join(&redo);
        assert!(segment.exists());
        if statement == "CHECKPOINT" {
            sql(&pg, "SELECT pg_switch_wal()");
        }
        let offset = fs::metadata(path.join("postgres.log")).unwrap().len() as usize;
        fs::write(&armed, op).unwrap();
        let result = pg.psql().args(["-c", statement]).output().unwrap();
        assert!(!result.status.success(), "acknowledged a lost {op} reply");
        wait_for_exit(&pg, offset, panic);
        lost(service);
        if statement == "CHECKPOINT" {
            // A lost checkpoint flush precedes pg_control publication.
            // A lost removal reply follows it, so only the latter can retire WAL.
            let control = run(Command::new("pg_controldata").env("LC_ALL", "C").arg(&data));
            let retained = control
                .lines()
                .find_map(|line| line.strip_prefix("Latest checkpoint's REDO WAL file:"))
                .unwrap()
                .trim();
            assert_eq!(retained == redo, op == "flush");
            assert_eq!(segment.exists(), op == "flush");
        }
        service = service_with_capacity(path, CAPACITY);
        start(&pg);
        assert_eq!(
            binding().identity.generation,
            before.identity.generation + 1
        );
        check_acks(&pg);
        // A lost barrier acknowledgement is not proof of abort.
        if op != "chunk" {
            assert_eq!(sql(&pg, "SELECT count(*) FROM ack WHERE i = 0"), "1");
        }
    }

    // Also disconnect a backend which has already attached to a live service.
    let (mut session, _) = connected(&pg);
    let offset = fs::metadata(path.join("postgres.log")).unwrap().len() as usize;
    service.crash();
    writeln!(
        session.stdin.as_mut().unwrap(),
        "INSERT INTO ack VALUES (-1);"
    )
    .unwrap();
    assert!(!session.wait_with_output().unwrap().status.success());
    wait_for_exit(&pg, offset, "external WAL write failed");
    let _replacement = service_with_capacity(path, CAPACITY);
    start(&pg);
    check_acks(&pg);
    run(pg.ctl().args(["-m", "fast", "stop"]));
}

#[test]
#[ignore = "requires the PG19 cutover adapter; run just recovery-test"]
fn cancel_during_critical_write() {
    let root = Fixture::new();
    let path = root.path();
    init_bootstrap(path, 1);
    let service = service_with_capacity(path, CAPACITY);
    let pg = Postgres(path);
    start(&pg);
    seed_commits(&pg);
    let data = path.join("data");
    let binding = Binding::load_import(&data).unwrap();
    let (mut writer, pid) = connected(&pg);
    let (mut monitor, _) = connected(&pg);
    let mut output = BufReader::new(monitor.stdout.take().unwrap());
    let service_pid = service.child.id() as i32;
    assert_eq!(unsafe { libc::kill(service_pid, libc::SIGSTOP) }, 0);
    writeln!(
        writer.stdin.as_mut().unwrap(),
        "SELECT pg_logical_emit_message(false, 'cancel', repeat('x', 350000), true), pg_sleep(5);"
    )
    .unwrap();
    // Both sessions attached before the stop. Cancel only once the writer
    // is waiting for an IPC reply, not while it is preparing the statement.
    let deadline = Instant::now() + Duration::from_secs(3);
    loop {
        writeln!(
            monitor.stdin.as_mut().unwrap(),
            "SELECT CASE WHEN wait_event_type = 'Extension' THEN pg_cancel_backend(pid) \
             ELSE false END FROM pg_stat_activity WHERE pid = {pid};"
        )
        .unwrap();
        let mut line = String::new();
        output.read_line(&mut line).unwrap();
        if line.trim() == "t" {
            break;
        }
        assert!(line.trim() == "f" && Instant::now() < deadline, "{line}");
        thread::sleep(Duration::from_millis(5));
    }
    thread::sleep(Duration::from_millis(50));
    assert!(writer.try_wait().unwrap().is_none());
    assert_eq!(unsafe { libc::kill(service_pid, libc::SIGCONT) }, 0);
    let result = writer.wait_with_output().unwrap();
    let error = String::from_utf8_lossy(&result.stderr);
    assert!(
        !result.status.success() && error.contains("due to user request"),
        "{error}"
    );
    assert!(monitor.wait().unwrap().success());
    assert_eq!(Binding::load_import(&data).unwrap(), binding);
    commit_batch(&pg, 5);
    run(pg.ctl().args(["-m", "immediate", "stop"]));
    start(&pg);
    check_acks(&pg);
    run(pg.ctl().args(["-m", "fast", "stop"]));
}

#[test]
#[ignore = "requires the cutover and fault-injection builds; run just recovery-test"]
fn allocator_abort_recovery() {
    let root = Fixture::new();
    let path = root.path();
    init_bootstrap(path, 1);
    let mut service = service_with_capacity(path, CAPACITY);
    let pg = Postgres(path);
    let data = path.join("data");
    let log = path.join("postgres.log");
    let binding = || Binding::load_import(&data).unwrap().unwrap();
    owner_start(
        &pg,
        &format!("{SETTINGS} -c restart_after_crash=on"),
        "cutover",
        false,
        None,
    );
    sql(
        &pg,
        &format!(
            "CREATE FUNCTION fail_alloc(text) RETURNS void AS '{}', \
             'pg_wspd_test_fail_alloc_wrapper' LANGUAGE C STRICT",
            test_library().display()
        ),
    );
    seed_commits(&pg);
    for (i, point) in ["write", "split", "flush", "flush_error"]
        .into_iter()
        .enumerate()
    {
        let lost_reply = point == "flush_error";
        if lost_reply {
            // The service will die too. Inspect the stopped cluster before
            // admitting a replacement service under a new postmaster.
            run(pg.ctl().args(["-m", "fast", "stop"]));
            start(&pg);
            checkpoint(&pg);
        }
        let split = if point == "split" {
            sql(&pg, "SELECT pg_switch_wal()");
            "SELECT pg_logical_emit_message(false, 'split', repeat('x', 96000), true);"
        } else {
            ""
        };
        let prior = binding();
        let server = pinned_server(&pg);
        let mut stale = Client::connect(&service.ipc, prior.identity, server, wait).unwrap();
        let snapshot = stale.status().unwrap();
        let (mut victim, pid) = connected(&pg);
        let offset = fs::metadata(&log).unwrap().len() as usize;
        if lost_reply {
            fs::write(path.join("crash-after"), "flush").unwrap();
        }
        writeln!(
            victim.stdin.as_mut().unwrap(),
            "BEGIN; INSERT INTO ack VALUES (0); SELECT fail_alloc('{point}'); {split} COMMIT;"
        )
        .unwrap();
        let result = victim.wait_with_output().unwrap();
        assert!(
            !result.status.success(),
            "acknowledged {point} allocation failure"
        );
        if lost_reply {
            lost(service);
            wait_until_stopped(&pg, point);
            service = service_with_capacity(path, CAPACITY);
            start(&pg);
        } else {
            wait_for_reset(&pg, offset);
        }
        let text = fs::read_to_string(&log).unwrap();
        let messages = &text[offset..];
        assert!(
            messages.contains("memory allocation of ")
                && messages.contains(&format!(
                    "(PID {pid}) was terminated by signal {}:",
                    libc::SIGABRT
                ))
                && messages.contains("redo starts at")
                && !messages.contains("imported WAL records"),
            "{point}: {messages}"
        );
        let next = binding();
        assert_eq!(next.identity.store_id, prior.identity.store_id);
        assert_eq!(next.identity.generation, prior.identity.generation + 1);
        let current = pinned_server(&pg);
        assert_eq!(current == server, !lost_reply);
        assert!(Client::connect(&service.ipc, prior.identity, current, wait).is_err());
        if !lost_reply {
            assert!(
                messages.contains(&format!(
                    "pinned external WAL snapshot {} through {} on server {server}",
                    snapshot.id,
                    lsn(snapshot.through)
                )),
                "{point}: {messages}"
            );
            check_stale_write(&pg, &mut stale);
        }
        // Only the lost-reply transaction reached durable publication.
        assert_eq!(
            sql(&pg, "SELECT count(*) FROM ack WHERE i = 0"),
            if lost_reply { "1" } else { "0" }
        );
        check_acks(&pg);
        commit_batch(&pg, 5 + 4 * i as i32);
    }
    run(pg.ctl().args(["-m", "immediate", "stop"]));
    start(&pg);
    check_acks(&pg);
    assert_eq!(sql(&pg, "SELECT count(*) FROM ack WHERE i = 0"), "1");
    run(pg.ctl().args(["-m", "fast", "stop"]));
}

#[test]
#[ignore = "requires the PG19 cutover adapter; run just recovery-test"]
fn rust_unwind_fences_attached_writers() {
    let root = Fixture::new();
    let path = root.path();
    init_bootstrap(path, 1);
    let _service = service_with_capacity(path, CAPACITY);
    let pg = Postgres(path);
    start(&pg);
    sql(
        &pg,
        &format!(
            "CREATE FUNCTION io_unwind() RETURNS void AS '{}', \
         'pg_wspd_test_io_unwind_wrapper' LANGUAGE C",
            test_library().display()
        ),
    );
    seed_commits(&pg);
    let (mut writer, _) = connected(&pg);
    let offset = fs::metadata(path.join("postgres.log")).unwrap().len() as usize;
    for (statement, expected) in [
        ("SELECT io_unwind()", "test unwind during external WAL I/O"),
        ("SELECT 1", "external WAL generation is fenced"),
    ] {
        let result = pg.psql().args(["-c", statement]).output().unwrap();
        let error = String::from_utf8_lossy(&result.stderr);
        assert!(
            !result.status.success() && error.contains(expected),
            "{error}"
        );
    }
    writeln!(
        writer.stdin.as_mut().unwrap(),
        "INSERT INTO ack VALUES (5);"
    )
    .unwrap();
    assert!(!writer.wait_with_output().unwrap().status.success());
    wait_for_exit(&pg, offset, "external WAL write failed");
    let log = fs::read_to_string(path.join("postgres.log")).unwrap();
    assert!(
        log[offset..].contains("external WAL write: generation already fenced"),
        "{log}"
    );
    start(&pg);
    check_acks(&pg);
    run(pg.ctl().args(["-m", "fast", "stop"]));
}

#[test]
#[ignore = "requires the PG19 cutover adapter; run just recovery-test"]
fn crash_during_redo() {
    let root = Fixture::new();
    let path = root.path();
    init_bootstrap(path, 1);
    let _service = service_with_capacity(path, CAPACITY);
    let pg = Postgres(path);
    let data = path.join("data");
    let binding = || Binding::load_import(&data).unwrap().unwrap();
    let log = path.join("postgres.log");
    start(&pg);
    seed_commits(&pg);
    let target = flush_lsn(&pg);
    // Force another page read after the first batch has been applied but
    // before replay reaches the second batch.
    sql(
        &pg,
        "SELECT pg_logical_emit_message(false, 'redo', repeat('x', 350000), true)",
    );
    commit_batch(&pg, 5);
    let before = binding();
    let server = pinned_server(&pg);
    let ipc = path.join("ipc");
    let mut stale = Client::connect(&ipc, before.identity, server, wait).unwrap();
    let snapshot = stale.status().unwrap();
    assert!(target < snapshot.through);
    let pin = format!(
        "pg_wspd pinned external WAL snapshot {} through {} on server {server}",
        snapshot.id,
        lsn(snapshot.through)
    );
    run(pg.ctl().args(["-m", "immediate", "stop"]));
    let manifest = path.join("target/images/segments");
    let original = fs::read(&manifest).unwrap();
    let offset = fs::metadata(&log).unwrap().len() as usize;
    let result = owner_command(&pg, SETTINGS, "cutover")
        .env("PG_WSPD_TEST_CRASH_REPLAY_AT", target.to_string())
        .output()
        .unwrap();
    let text = fs::read_to_string(&log).unwrap();
    let messages = &text[offset..];
    assert!(
        !result.status.success() && !data.join("postmaster.pid").exists(),
        "{messages}"
    );
    assert!(
        messages.contains(&pin)
            && messages.contains("redo starts at")
            && messages.contains(&format!(
                "crashing startup after replay through {}",
                lsn(target)
            ))
            && messages.contains("exited with exit code 86")
            && !messages.contains("redo done at")
            && !messages.contains("pg_wspd resumed"),
        "{messages}"
    );
    let interrupted = binding();
    assert_eq!(
        interrupted.identity.generation,
        before.identity.generation + 1
    );
    assert_eq!(
        stale
            .write(snapshot.next_segno, 0, b"stale", 0)
            .unwrap_err()
            .kind(),
        ErrorKind::NotConnected
    );
    assert_eq!(fs::read(&manifest).unwrap(), original);
    Binding::require_empty(&data).unwrap();

    start(&pg);
    let next = binding();
    assert_eq!(next.identity.store_id, before.identity.store_id);
    assert_eq!(
        next.identity.generation,
        interrupted.identity.generation + 1
    );
    assert!(Client::connect(&ipc, interrupted.identity, server, wait).is_err());
    let retry = fs::read_to_string(&log).unwrap();
    let messages = &retry[text.len()..];
    assert!(
        messages.contains(&pin) && messages.contains("redo done at"),
        "{messages}"
    );
    check_acks(&pg);
    run(pg.ctl().args(["-m", "fast", "stop"]));
}

#[test]
#[ignore = "requires the cutover and fault-injection builds; run just recovery-test"]
fn crash_during_overwrite_contrecord() {
    let root = Fixture::new();
    let path = root.path();
    init_bootstrap(path, 1);
    let service = service_with_capacity(path, CAPACITY);
    let pg = Postgres(path);
    let data = path.join("data");
    let binding = || Binding::load_import(&data).unwrap().unwrap();
    let log = path.join("postgres.log");
    let armed = path.join("crash-after");
    start(&pg);
    seed_commits(&pg);
    let first = binding();
    let aborted = insert_lsn(&pg);
    let missing = aborted.next_multiple_of(BASE);
    // Lose the segment-completion barrier inside a single large record.
    let offset = fs::metadata(&log).unwrap().len() as usize;
    fs::write(&armed, format!("flush:{missing}")).unwrap();
    let result = pg
        .psql()
        .args([
            "-c",
            "SELECT pg_logical_emit_message(false, 'span', repeat('x', 1200000), true)",
        ])
        .output()
        .unwrap();
    assert!(!result.status.success());
    wait_for_exit(&pg, offset, "external WAL flush failed");
    lost(service);

    let images = path.join("target/images");
    let wal = images.join("pg_wal");
    let prefix = fs::read(wal.join(name(aborted))).unwrap();
    let manifest = fs::read(images.join("segments")).unwrap();
    let overwrite = wal.join(name(missing));
    assert!(!overwrite.exists());
    let mut durable = Vec::new();
    for (i, op) in ["write", "flush"].into_iter().enumerate() {
        let service = service_with_capacity(path, CAPACITY);
        let offset = fs::metadata(&log).unwrap().len() as usize;
        fs::write(&armed, op).unwrap();
        let panic = format!("external WAL {op} failed");
        owner_start(&pg, SETTINGS, "cutover", false, Some(&panic));
        wait_for_exit(&pg, offset, &panic);
        lost(service);
        let text = fs::read_to_string(&log).unwrap();
        let messages = &text[offset..];
        assert_eq!(messages.matches("pg_wspd resumed").count(), 1, "{messages}");
        assert!(
            messages.contains(&format!(
                "insert {}, aborted {}, missing {}",
                lsn(missing),
                lsn(aborted),
                lsn(missing)
            )),
            "{messages}"
        );
        assert_eq!(
            binding().identity.generation,
            first.identity.generation + 1 + i as u64
        );
        assert!(
            fs::read(wal.join(name(aborted))).unwrap() == prefix,
            "preceding WAL changed"
        );
        let mut page = [0; 8192];
        fs::File::open(&overwrite)
            .unwrap()
            .read_exact_at(&mut page, 0)
            .unwrap();
        let end = overwrite_end(&page);
        assert!(page[end..].iter().all(|&b| b == 0));
        if op == "write" {
            // The new file exists, but the next open must undo it and
            // rediscover the same missing continuation.
            assert_eq!(fs::read(images.join("segments")).unwrap(), manifest);
        } else {
            durable.extend_from_slice(&page[..end]);
        }
    }
    let _replacement = service_with_capacity(path, CAPACITY);
    let offset = fs::metadata(&log).unwrap().len() as usize;
    start(&pg);
    let text = fs::read_to_string(&log).unwrap();
    let messages = &text[offset..];
    let end = lsn(missing + durable.len() as u64);
    assert!(
        messages.contains(&format!("through {end} on server "))
            && messages.contains(&format!(
                "successfully skipped missing contrecord at {}",
                lsn(aborted)
            ))
            && messages.contains(&format!(
                "record {end}, insert {end}, aborted 0/00000000, missing 0/00000000"
            )),
        "{messages}"
    );
    assert_eq!(binding().identity.generation, first.identity.generation + 3);
    assert_eq!(&fs::read(overwrite).unwrap()[..durable.len()], durable);
    verify_second_batch_after_crash(&pg);
}

#[test]
#[ignore = "requires the cutover and fault-injection builds; run just recovery-test"]
fn crash_inside_switch_padding() {
    const SIZE: u64 = 16 * BASE;
    const CAPACITY: u64 = 3 * SIZE;
    let root = Fixture::new();
    let path = root.path();
    init_bootstrap(path, 16);
    let service = service_with_capacity(path, CAPACITY);
    let pg = Postgres(path);
    let data = path.join("data");
    let log = path.join("postgres.log");
    let armed = path.join("crash-after");
    owner_start(
        &pg,
        &format!("{SETTINGS} -c wal_writer_delay=1ms -c wal_writer_flush_after=0"),
        "cutover",
        false,
        None,
    );
    sql(
        &pg,
        &format!(
            "CREATE FUNCTION hold_switch(bigint) RETURNS void AS '{}',
             'pg_wspd_test_hold_switch_wrapper' LANGUAGE C STRICT",
            test_library().display()
        ),
    );
    // Resolve the new pg_proc entry before CHECKPOINT so a hint-bit FPI
    // cannot displace the switch record after we sample its exact LSN.
    sql(&pg, "SELECT hold_switch(NULL)");
    let (mut gate, _) = connected(&pg);
    sql(&pg, "CREATE TABLE ack (i int PRIMARY KEY)");
    sql(&pg, "CHECKPOINT");
    let redo: u64 = sql(&pg, "SELECT redo_lsn - '0/0' FROM pg_control_checkpoint()")
        .parse()
        .unwrap();
    commit_batch(&pg, 1);
    let switch = insert_lsn(&pg);
    let segno = switch / SIZE;
    let boundary = (segno + 1) * SIZE;
    let binding = Binding::load_import(&data).unwrap().unwrap();
    let id = binding.identity;
    assert_eq!(u64::from(id.segment_size), SIZE);
    assert_eq!(sql(&pg, "SHOW wal_buffers"), "128kB");
    assert_eq!(redo / SIZE, segno);
    let offset = fs::metadata(&log).unwrap().len() as usize;
    // Without a gate, the switch backend can reacquire WALWriteLock for
    // every eviction and finish the segment before the WAL writer runs.
    fs::write(&armed, "flush").unwrap();
    writeln!(
        gate.stdin.as_mut().unwrap(),
        "SELECT hold_switch({});",
        switch + 24
    )
    .unwrap();
    let result = pg
        .psql()
        .args(["-c", "SELECT pg_switch_wal()"])
        .output()
        .unwrap();
    let gate = gate.wait_with_output().unwrap();
    let gate_error = String::from_utf8_lossy(&gate.stderr);
    assert!(!gate_error.contains("ERROR:"), "{gate_error}");
    assert!(!result.status.success());
    wait_for_exit(&pg, offset, "external WAL flush failed");
    lost(service);

    // Inspect the published image while the service is down. Written zero
    // padding and initialized space have identical bytes but different coverage.
    let mut store = open_store(path, binding, CAPACITY);
    let partial = store.snapshot().unwrap();
    let through = partial.through.unwrap();
    assert!(
        switch + 24 < through && through < boundary,
        "switch {}, flush {}, boundary {}",
        lsn(switch),
        lsn(through),
        lsn(boundary)
    );
    assert_eq!(partial.next_segno, segno + 1);
    let mut tail = vec![0; (boundary - switch) as usize];
    let offset = (switch % SIZE) as u32;
    let coverage = store.read(segno, offset, &mut tail).unwrap();
    assert_eq!(coverage.len(), 1);
    assert_eq!(coverage[0], offset..(through % SIZE) as u32);
    assert_eq!(u32::from_ne_bytes(tail[..4].try_into().unwrap()), 24);
    assert_eq!((tail[16] & 0xf0, tail[17]), (0x40, 0));
    let record = tail[..24].to_owned();
    assert!(tail[24..].iter().all(|&b| b == 0));
    drop(store);

    // Crash after the first new-segment barrier but before pg_control
    // advances. The next redo must cross the same switch into real WAL.
    let service = service_with_capacity(path, CAPACITY);
    let pos = fs::metadata(&log).unwrap().len() as usize;
    fs::write(&armed, format!("write-segment:{segno}\nflush")).unwrap();
    let panic = "external WAL flush failed";
    owner_start(&pg, SETTINGS, "cutover", false, Some(panic));
    wait_for_exit(&pg, pos, panic);
    lost(service);
    let text = fs::read_to_string(&log).unwrap();
    let messages = &text[pos..];
    assert!(
        messages.contains(&format!("through {} on server", lsn(through)))
            && messages.contains(&format!(
                "record {}, insert {}",
                lsn(boundary),
                lsn(boundary)
            )),
        "{messages}"
    );
    let mut store = open_store(path, binding, CAPACITY);
    let next = store.snapshot().unwrap();
    assert_eq!(next.id, partial.id + 1);
    assert_eq!(next.next_segno, segno + 2);
    assert!(next.through.unwrap() > boundary);
    assert_eq!(store.read(segno, offset, &mut tail).unwrap(), coverage);
    assert_eq!(&tail[..24], record);
    assert!(tail[24..].iter().all(|&b| b == 0));
    drop(store);

    let _replacement = service_with_capacity(path, CAPACITY);
    start(&pg);
    let retry = fs::read_to_string(&log).unwrap();
    let messages = &retry[text.len()..];
    let end = lsn(next.through.unwrap());
    assert!(
        messages.contains(&format!("redo starts at {}", lsn(redo)))
            && messages.contains(&format!("record {end}, insert {end}")),
        "{messages}"
    );
    verify_second_batch_after_crash(&pg);
}

#[test]
#[ignore = "requires the cutover and fault-injection builds; run just recovery-test"]
fn rewrite_incomplete_tail() {
    let root = Fixture::new();
    let path = root.path();
    init_bootstrap(path, 1);
    let service = service_with_capacity(path, CAPACITY);
    let pg = Postgres(path);
    let log = path.join("postgres.log");
    let armed = path.join("crash-after");
    start(&pg);
    seed_commits(&pg);
    let binding = Binding::load_import(&path.join("data")).unwrap().unwrap();
    let insert = insert_lsn(&pg);
    let segno = insert / BASE;
    let offset = (insert % BASE) as usize;
    let page_end = offset.next_multiple_of(8192);
    let mut fragment = [0; 1024];
    assert!(offset + fragment.len() < page_end);
    let file = path.join("target/images/pg_wal").join(name(insert));
    let original = fs::read(&file).unwrap();
    let pos = fs::metadata(&log).unwrap().len() as usize;
    fs::write(&armed, "write").unwrap();
    let result = pg.psql().args(["-c", TAIL_MESSAGE]).output().unwrap();
    assert!(!result.status.success());
    wait_for_exit(&pg, pos, "external WAL write failed");
    lost(service);

    // Capture the failed write before undo, then seed only the first KiB
    // of this PG19 record. No acknowledged WAL is shortened.
    fs::File::open(&file)
        .unwrap()
        .read_exact_at(&mut fragment, offset as u64)
        .unwrap();
    assert!(u32::from_ne_bytes(fragment[..4].try_into().unwrap()) > fragment.len() as u32);
    assert_eq!(fragment.last(), Some(&b'x'));
    let mut store = open_store(path, binding, CAPACITY);
    let prior = store.snapshot().unwrap();
    assert_eq!(prior.through, Some(insert));
    assert_eq!(prior.first_segno, segno);
    store.resume(prior.id, insert).unwrap();
    store.write(segno, offset as u32, &fragment, 0).unwrap();
    let through = insert + fragment.len() as u64;
    let partial = store.flush(through).unwrap();
    drop(store);

    // Freeze the very first published rewrite, before pg_control advances
    // or later transactions can hide an uncleared suffix.
    let service = service_with_capacity(path, CAPACITY);
    let pos = fs::metadata(&log).unwrap().len() as usize;
    fs::write(&armed, "flush").unwrap();
    let panic = "external WAL flush failed";
    owner_start(&pg, SETTINGS, "cutover", false, Some(panic));
    wait_for_exit(&pg, pos, panic);
    lost(service);
    let text = fs::read_to_string(&log).unwrap();
    let messages = &text[pos..];
    assert!(
        messages.contains(&format!("through {} on server", lsn(through)))
            && messages.contains(&format!("record {}, insert {}", lsn(insert), lsn(insert))),
        "{messages}"
    );
    let mut store = open_store(path, binding, CAPACITY);
    let rewritten = store.snapshot().unwrap();
    assert_eq!(rewritten.id, partial.id + 1);
    let end = rewritten.through.unwrap();
    assert!(insert < end && end < through);
    let mut bytes = vec![0; page_end];
    let coverage = store.read(segno, 0, &mut bytes).unwrap();
    let used = (end % BASE) as usize;
    assert!(bytes[..offset] == original[..offset], "earlier WAL changed");
    let len = u32::from_ne_bytes(bytes[offset..offset + 4].try_into().unwrap());
    assert_eq!(used, offset + (len as usize).next_multiple_of(8));
    assert!(fragment[used - offset..].iter().all(|&b| b == b'x'));
    assert!(bytes[used..].iter().all(|&b| b == 0));
    assert_eq!(coverage.len(), 1);
    assert_eq!(coverage[0], 0..used as u32);
    drop(store);

    let _replacement = service_with_capacity(path, CAPACITY);
    start(&pg);
    verify_second_batch_after_crash(&pg);
}

#[test]
#[ignore = "requires the PG19 cutover adapter; run just recovery-test"]
fn corrupt_record_before_acknowledged_commits() {
    let root = Fixture::new();
    let path = root.path();
    init_bootstrap(path, 1);
    let service = service_with_capacity(path, CAPACITY);
    let pg = Postgres(path);
    let data = path.join("data");
    start(&pg);
    seed_commits(&pg);
    let record = insert_lsn(&pg);
    let end: u64 = sql(&pg, TAIL_MESSAGE).parse().unwrap();
    commit_batch(&pg, 5);
    check_acks(&pg);
    run(pg.ctl().args(["-m", "immediate", "stop"]));
    drop(service);

    // Republish the stopped fixture with only xl_crc damaged. Storage
    // checksums must pass so PG19, not the storage engine, rejects it.
    let binding = Binding::load_import(&data).unwrap().unwrap();
    let mut store = open_store(path, binding, CAPACITY);
    let snap = store.snapshot().unwrap();
    let through = snap.through.unwrap();
    let segno = record / BASE;
    assert!(record < end && end < through);
    assert_eq!((snap.first_segno, snap.next_segno), (segno, segno + 1));
    let images = path.join("target/images");
    let file = images.join("pg_wal").join(name(record));
    let mut expected = fs::read(&file).unwrap();
    assert!(record % 8192 + 24 <= 8192);
    let crc = (record % BASE) as usize + 20;
    expected[crc] ^= 1;
    store.resume(snap.id, record).unwrap();
    store
        .write(
            segno,
            crc as u32,
            &expected[crc..(through - segno * BASE) as usize],
            0,
        )
        .unwrap();
    store.flush(through).unwrap();
    drop(store);
    let manifest = fs::read(images.join("segments")).unwrap();
    let log = path.join("postgres.log");
    let _replacement = service_with_capacity(path, CAPACITY);
    let pos = fs::metadata(&log).unwrap().len() as usize;
    owner_start(
        &pg,
        SETTINGS,
        "cutover",
        false,
        Some("not an incomplete tail"),
    );
    let text = fs::read_to_string(&log).unwrap();
    let messages = &text[pos..];
    assert!(
        messages.contains(&format!(
            "incorrect resource manager data checksum in record at {}",
            lsn(record)
        )) && !messages.contains("pg_wspd resumed"),
        "{messages}"
    );
    assert!(
        fs::read(file).unwrap() == expected,
        "failed startup changed WAL"
    );
    assert_eq!(fs::read(images.join("segments")).unwrap(), manifest);
    Binding::require_empty(&data).unwrap();
}

fn check_writer_barrier(pg: &Postgres<'_>, observer: &mut Client, method: &str) {
    let barriers = || {
        sql(pg, "SELECT writer_barriers FROM test_io()")
            .parse::<u64>()
            .unwrap()
    };
    let before = barriers();
    let initial = flush_lsn(pg);
    // PG19's first background pass flushes. In the same backend the
    // second pass is below both thresholds and only writes full pages.
    sql(
        pg,
        "SELECT pg_logical_emit_message(false, 'pass', repeat('x', 16000), false);
         SELECT background_flush();
         SELECT pg_logical_emit_message(false, 'pass', repeat('x', 16000), false);
         SELECT background_flush()",
    );
    let written: u64 = sql(pg, "SELECT pg_current_wal_lsn() - '0/0'")
        .parse()
        .unwrap();
    let pending = observer.status().unwrap();
    assert!(
        initial < pending.through && pending.through < written,
        "{method}: {pending:?}, write {written}"
    );
    assert_eq!(pending.through, flush_lsn(pg));
    assert_eq!(written, insert_lsn(pg) / 8192 * 8192);

    // SIGHUP wakes the real WAL writer. There is no later complete
    // page to write, so it must issue a flush-only request.
    sql(pg, "ALTER SYSTEM SET wal_writer_flush_after = 0");
    run(pg.ctl().arg("reload"));
    let deadline = Instant::now() + Duration::from_secs(5);
    while flush_lsn(pg) < written {
        assert!(
            Instant::now() < deadline,
            "{method}: WAL writer did not flush"
        );
        thread::sleep(Duration::from_millis(10));
    }
    let flushed = observer.status().unwrap();
    assert_eq!(flushed.through, written);
    assert_eq!(flushed.id, pending.id + 1);
    assert_eq!(barriers(), before + 1, "{method}");
    sql(pg, "ALTER SYSTEM RESET wal_writer_flush_after");
}

#[test]
#[ignore = "requires the PG19 cutover adapter; run just recovery-test"]
fn group_commit_and_flush_only_barriers() {
    let root = Fixture::new();
    let path = root.path();
    init_bootstrap(path, 1);
    let mut service = service_with_capacity(path, CAPACITY);
    let pg = Postgres(path);
    start(&pg);
    sql(&pg, "CREATE TABLE ack (i int PRIMARY KEY)");
    sql(
        &pg,
        &format!(
            "CREATE FUNCTION test_io() RETURNS TABLE
             (rewrites bigint, split_batches bigint, writer_barriers bigint)
             AS '{0}', 'pg_wspd_test_io_wrapper' LANGUAGE C STRICT;
             CREATE FUNCTION background_flush() RETURNS boolean
             AS '{0}', 'pg_wspd_test_background_flush_wrapper' LANGUAGE C STRICT",
            test_library().display()
        ),
    );
    let methods = sql(
        &pg,
        "SELECT unnest(enumvals) FROM pg_settings WHERE name = 'wal_sync_method'",
    );
    assert!(!methods.is_empty());
    run(pg.ctl().args(["-m", "fast", "stop"]));

    let count = |query| sql(&pg, query).parse::<u64>().unwrap();
    for (i, method) in methods.lines().enumerate() {
        let settings = format!(
            "{SETTINGS} -c wal_sync_method={method} -c synchronous_commit=on \
             -c commit_delay=100000 -c commit_siblings=0"
        );
        owner_start(&pg, &settings, "cutover", false, None);
        assert_eq!(sql(&pg, "SHOW wal_sync_method"), method);
        assert_eq!(sql(&pg, "SHOW synchronous_commit"), "on");
        if i > 0 {
            check_acks(&pg);
        }
        let binding = Binding::load_import(&path.join("data")).unwrap().unwrap();
        let mut observer = Client::connect(
            &path.join("ipc"),
            binding.identity,
            pinned_server(&pg),
            wait,
        )
        .unwrap();
        checkpoint(&pg);
        let rewrites = count("SELECT rewrites FROM test_io()");
        let first = 1 + 8 * i as i32;
        let prior = observer.status().unwrap();
        commit_batch(&pg, first);
        // Four independent commit records, fewer than four publications:
        // at least two commits were covered by the same service barrier.
        let group = observer.status().unwrap();
        assert!(
            (1..4).contains(&(group.id - prior.id)),
            "{method}: {prior:?} -> {group:?}"
        );
        assert_eq!(group.through, insert_lsn(&pg), "{method}");
        assert_eq!(group.through, flush_lsn(&pg), "{method}");
        assert!(
            count("SELECT rewrites FROM test_io()") > rewrites,
            "{method}"
        );
        check_writer_barrier(&pg, &mut observer, method);

        // A switch aligns the 128 KiB ring. The first batch must split at
        // 64 KiB; the next record forces eviction while insertion is active.
        sql(&pg, "SELECT pg_switch_wal()");
        let splits = count("SELECT split_batches FROM test_io()");
        sql(
            &pg,
            "SELECT pg_logical_emit_message(false, 'batch', repeat('x', 96000), true)",
        );
        assert!(
            count("SELECT split_batches FROM test_io()") > splits,
            "{method}"
        );
        let evictions = count("SELECT wal_buffers_full FROM pg_stat_wal");
        sql(
            &pg,
            "SELECT pg_logical_emit_message(false, 'batch', repeat('x', 350000), true)",
        );
        commit_batch(&pg, first + 4);
        assert!(
            count("SELECT wal_buffers_full FROM pg_stat_wal") > evictions,
            "{method}"
        );
        let durable = observer.status().unwrap();
        assert_eq!(durable.through, insert_lsn(&pg), "{method}");
        assert_eq!(durable.through, flush_lsn(&pg), "{method}");
        assert!(durable.next_segno > group.next_segno);
        run(pg.ctl().args(["-m", "immediate", "stop"]));
        drop(observer);
        service.crash();
        service = service_with_capacity(path, CAPACITY);
    }
    start(&pg);
    check_acks(&pg);
    run(pg.ctl().args(["-m", "fast", "stop"]));
}

#[test]
#[ignore = "requires the PG19 cutover adapter; run just recovery-test"]
fn no_native_segment_access_after_cutover() {
    use std::os::unix::fs::PermissionsExt;

    let root = Fixture::new();
    let path = root.path();
    init_bootstrap(path, 1);
    let _service = service_with_capacity(path, CAPACITY);
    let pg = Postgres(path);
    let data = path.join("data");
    let access =
        |mode| fs::set_permissions(data.join("pg_wal"), fs::Permissions::from_mode(mode)).unwrap();
    start(&pg);
    // Only startup needs to enumerate the local directory. Even a scan
    // for recyclable segments must not be necessary at a live checkpoint.
    access(0);
    let listing = pg
        .psql()
        .args(["-c", "SELECT * FROM pg_ls_waldir()"])
        .output()
        .unwrap();
    assert!(!listing.status.success());
    assert!(String::from_utf8_lossy(&listing.stderr).contains("Permission denied"));
    seed_commits(&pg);
    run(pg.ctl().args(["-m", "immediate", "stop"]));

    access(0o500);
    Binding::require_empty(&data).unwrap();
    let log = path.join("postgres.log");
    let offset = fs::metadata(&log).unwrap().len() as usize;
    start(&pg);
    assert!(fs::read_to_string(&log).unwrap()[offset..].contains("redo starts at"));
    check_acks(&pg);
    access(0);
    commit_batch(&pg, 5);
    run(pg.ctl().args(["-m", "fast", "stop"]));

    access(0o500);
    Binding::require_empty(&data).unwrap();
    let offset = fs::metadata(&log).unwrap().len() as usize;
    start(&pg);
    assert!(!fs::read_to_string(&log).unwrap()[offset..].contains("redo starts at"));
    check_acks(&pg);
    run(pg.ctl().args(["-m", "smart", "stop"]));
    access(0o700);
    Binding::require_empty(&data).unwrap();
}

#[test]
#[ignore = "requires the PG19 cutover adapter; run just recovery-test"]
fn competing_postmasters_and_interrupted_transfer() {
    let root = Fixture::new();
    let path = root.path();
    init_bootstrap(path, 1);
    let service = service_with_capacity(path, CAPACITY);
    let pg = Postgres(path);
    let data = path.join("data");
    let local = data.join(Binding::LOCAL);
    let binding = || Binding::load_import(&data).unwrap().unwrap();
    let record = path.join("target/external.owner");
    let owner = || load_record::<Owner>(&record).unwrap().unwrap();
    start(&pg);
    sql(&pg, "CREATE TABLE proof (i int PRIMARY KEY)");
    run(pg.ctl().args(["-m", "fast", "stop"]));
    let first = binding();

    // Copy a stopped cluster, keeping the same service but a private socket.
    let copy = path.join("copy");
    fs::create_dir(&copy).unwrap();
    let replica = copy.join("data");
    run(Command::new("cp").arg("-a").arg(&data).arg(&replica));
    start(&pg);
    let active = binding();
    let server = pinned_server(&pg);
    let mut observer = Client::connect(&service.ipc, active.identity, server, wait).unwrap();
    let before = observer.status().unwrap();
    let saved = fs::read(&record).unwrap();
    let mut writer = pg.interactive();
    let mut output = BufReader::new(writer.stdout.take().unwrap());
    let mut committed = 0;
    let mut commit = || {
        committed += 1;
        writeln!(
            writer.stdin.as_mut().unwrap(),
            "INSERT INTO proof VALUES ({committed}); SELECT {committed};"
        )
        .unwrap();
        let mut line = String::new();
        output.read_line(&mut line).unwrap();
        assert_eq!(line.trim(), committed.to_string());
    };
    commit();
    thread::scope(|scope| {
        let claims = scope.spawn(|| {
            let rival = Postgres(&copy);
            let settings = format!("{SETTINGS} -c unix_socket_directories={}", copy.display());
            let reject = |error| owner_start(&rival, &settings, "cutover", false, Some(error));
            reject("does not match guard or PGDATA");

            // Pass the local directory check so the service itself must reject
            // the competing Start, even with the current generation and token.
            let dir = fs::metadata(&replica).unwrap();
            let claim = Binding {
                device: dir.dev(),
                inode: dir.ino(),
                ..active
            };
            publish_record(&replica.join(Binding::LOCAL), &claim).unwrap();
            reject("stale or mismatched WAL binding");
        });
        while !claims.is_finished() {
            commit();
            thread::sleep(Duration::from_millis(5));
        }
        claims.join().unwrap();
    });
    commit();
    assert!(writer.wait().unwrap().success());
    assert!(committed > 2, "no commits during competing starts");
    assert_eq!(binding(), active);
    assert_eq!(fs::read(&record).unwrap(), saved);
    assert!(observer.status().unwrap().through > before.through);
    run(pg.ctl().args(["-m", "fast", "stop"]));

    publish_record(&local, &first).unwrap();
    owner_start(
        &pg,
        SETTINGS,
        "cutover",
        false,
        Some("stale or mismatched WAL binding"),
    );
    assert_eq!(fs::read(&record).unwrap(), saved);
    publish_record(&local, &active).unwrap();
    let interrupt = || {
        let previous = binding();
        let blocker = local.with_added_extension("next");
        fs::create_dir(&blocker).unwrap();
        owner_start(
            &pg,
            SETTINGS,
            "cutover",
            false,
            Some("pg_wspd external WAL import:"),
        );
        fs::remove_dir(blocker).unwrap();
        let proposed = owner();
        assert!(proposed.pending);
        assert_eq!(binding(), previous);
        assert_eq!(
            proposed.binding.identity.generation,
            previous.identity.generation + 1
        );
        assert!(Client::connect(&service.ipc, proposed.binding.identity, server, wait).is_err());
        proposed.binding
    };
    let proposed = interrupt();
    start(&pg);
    assert_eq!(binding(), proposed);
    assert!(!owner().pending);
    run(pg.ctl().args(["-m", "fast", "stop"]));

    // Reproduce death after local publication but before confirmation.
    // This time a retry must advance, not reissue the published generation.
    let published = interrupt();
    publish_record(&local, &published).unwrap();
    start(&pg);
    assert_eq!(
        binding().identity.generation,
        published.identity.generation + 1
    );
    assert_ne!(binding().transition, published.transition);
    assert!(!owner().pending);
    assert!(Client::connect(&service.ipc, published.identity, server, wait).is_err());
    assert_eq!(
        sql(&pg, "SELECT count(*) FROM proof"),
        committed.to_string()
    );
    run(pg.ctl().args(["-m", "fast", "stop"]));
}

#[test]
#[ignore = "requires the PG19 cutover adapter; run just recovery-test"]
fn joint_crash_after_acknowledged_commits() {
    crash_after_acknowledged_commits(true);
}

#[test]
#[ignore = "requires the PG19 cutover adapter; run just recovery-test"]
fn postmaster_crash_after_acknowledged_commits() {
    crash_after_acknowledged_commits(false);
}

fn crash_after_acknowledged_commits(joint: bool) {
    let root = Fixture::new();
    let path = root.path();
    init_bootstrap(path, 1);
    let service = service_with_capacity(path, CAPACITY);
    let pg = Postgres(path);
    let data = path.join("data");
    let log = path.join("postgres.log");
    // Launch directly so the test owns and reaps the exact postmaster it kills.
    let mut postmaster = Command::new("postgres")
        .arg("-D")
        .arg(&data)
        .arg("-c")
        .arg(format!(
            "shared_preload_libraries={}",
            test_library().display()
        ))
        .args([
            "-c",
            "wal_storage_provider=pg_wspd",
            "-c",
            "pg_wspd.bootstrap=on",
            "-c",
            "autovacuum=off",
        ])
        .env("PG_WSPD_TEST_OWNER", "cutover")
        .env_remove("PG_WSPD_TEST_ATTACH")
        .env_remove("PG_WSPD_TEST_BAD_API")
        .env_remove("PG_WSPD_TEST_LIVE")
        .env_remove("PG_WSPD_TEST_HANDOFF")
        .env_remove("PG_WSPD_TEST_STOP_AFTER_UNLINK")
        .stderr(fs::File::create_new(&log).unwrap())
        .spawn()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(15);
    while !fs::read_to_string(&log)
        .unwrap()
        .contains("ready to accept connections")
    {
        assert!(
            postmaster.try_wait().unwrap().is_none() && Instant::now() < deadline,
            "{}",
            fs::read_to_string(&log).unwrap()
        );
        thread::sleep(Duration::from_millis(10));
    }
    seed_commits(&pg);
    let first = Binding::load_import(&data).unwrap().unwrap();
    let server = pinned_server(&pg);
    let mut stale = Client::connect(&service.ipc, first.identity, server, wait).unwrap();
    let children: Vec<_> = sql(
        &pg,
        "SELECT pid FROM pg_stat_activity WHERE pid <> pg_backend_pid()",
    )
    .lines()
    .map(|pid| ProcessWatch::open(pid.parse().unwrap()).unwrap())
    .collect();
    postmaster.kill().unwrap();
    let surviving = if joint {
        service.crash();
        None
    } else {
        Some(service)
    };
    postmaster.wait().unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    while children.iter().any(|child| child.alive().unwrap()) {
        assert!(
            Instant::now() < deadline,
            "old postmaster children still alive"
        );
        thread::sleep(Duration::from_millis(10));
    }
    Binding::require_empty(&data).unwrap();
    let offset = fs::metadata(&log).unwrap().len() as usize;
    if let Some(service) = &surviving {
        assert_eq!(
            Client::connect(&service.ipc, first.identity, server, wait)
                .err()
                .unwrap()
                .to_string(),
            "WAL generation not owned by a live postmaster"
        );
    }
    let service = surviving.unwrap_or_else(|| service_with_capacity(path, CAPACITY));
    start(&pg);
    let next = Binding::load_import(&data).unwrap().unwrap();
    assert_eq!(first.identity.store_id, next.identity.store_id);
    assert_eq!(first.identity.generation + 1, next.identity.generation);
    let current = pinned_server(&pg);
    assert_eq!(current == server, !joint);
    assert!(Client::connect(&service.ipc, first.identity, current, wait).is_err());
    if !joint {
        check_stale_write(&pg, &mut stale);
        commit_batch(&pg, 5);
    }
    let messages = fs::read_to_string(&log).unwrap();
    assert!(messages[offset..].contains("redo starts at"));
    assert!(!messages[offset..].contains("imported WAL records"));
    check_acks(&pg);
    run(pg.ctl().args(["-m", "smart", "stop"]));
    start(&pg);
    check_acks(&pg);
    run(pg.ctl().args(["-m", "fast", "stop"]));
}
