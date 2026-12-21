//! Live IPC writes are confined to the disposable recovery fixture. The
//! coordinator issues a new handoff only after the postmaster has stopped.

use std::{
    io::{BufRead, BufReader},
    os::unix::fs::PermissionsExt,
    process::Stdio,
};

use super::*;

fn no_local_segments() {
    for entry in fs::read_dir("data/pg_wal").unwrap() {
        let entry = entry.unwrap();
        assert!(entry.file_type().unwrap().is_dir(), "{:?}", entry.path());
    }
}

fn boot(pg: &Postgres<'_>, method: &str) {
    let output = external_start(pg, Some(method));
    assert!(
        output.status.success(),
        "{}\n{}",
        String::from_utf8_lossy(&output.stderr),
        fs::read_to_string("postgres.log").unwrap()
    );
    assert_eq!(run(pg.psql().args(["-c", "SHOW wal_sync_method"])), method);
    no_local_segments();
}

fn renew(pg: &Postgres<'_>, start: Start, prior: Handoff) -> Handoff {
    assert!(!Path::new("data/postmaster.pid").exists());
    let next = Client::start(
        &pg.0.join("ipc"),
        Start {
            binding: prior.binding,
            reset: true,
            ..start
        },
        Some(prior.server),
        wait,
        persist,
    )
    .unwrap();
    let data = fs::metadata("data").unwrap();
    publish_record(&pg.0.join("handoff"), &(data.dev(), data.ino(), next)).unwrap();
    next
}

fn expect_panic(pg: &Postgres<'_>, case: &str) {
    let mut session = pg
        .psql()
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let input = session.stdin.as_mut().unwrap();
    writeln!(input, "SELECT 1;").unwrap();
    let mut line = String::new();
    BufReader::new(session.stdout.as_mut().unwrap())
        .read_line(&mut line)
        .unwrap();
    assert_eq!(line.trim(), "1");
    let (len, expected, detail) = match case {
        "capacity" => (
            1_200_000,
            "external WAL write failed",
            "external WAL write: StorageFull: WAL segment capacity exhausted",
        ),
        "service-loss" => {
            fs::write("attached", "").unwrap();
            let deadline = Instant::now() + Duration::from_secs(5);
            while !Path::new("crashed").exists() {
                assert!(Instant::now() < deadline);
                thread::sleep(Duration::from_millis(5));
            }
            (
                64,
                "external WAL write failed",
                "external WAL write: NotConnected: WAL storage owner changed",
            )
        }
        "failure" => {
            fs::rename("target/images/segments", "target/images/held").unwrap();
            (
                64,
                "external WAL flush failed",
                "external WAL flush: Other:",
            )
        }
        _ => unreachable!(),
    };
    let began = Instant::now();
    writeln!(
        input,
        "SELECT pg_logical_emit_message(false, 'fault', repeat('x', {len}), true);"
    )
    .unwrap();
    let result = session.wait_with_output().unwrap();
    assert!(!result.status.success(), "failed WAL was acknowledged");
    assert!(began.elapsed() < Duration::from_secs(5));
    let deadline = Instant::now() + Duration::from_secs(10);
    while Path::new("data/postmaster.pid").exists() {
        assert!(
            Instant::now() < deadline,
            "{}",
            fs::read_to_string("postgres.log").unwrap()
        );
        thread::sleep(Duration::from_millis(10));
    }

    let log = fs::read_to_string("postgres.log").unwrap();
    assert!(
        log.lines()
            .any(|line| line.starts_with("pg_wspd[") && line.contains(detail)),
        "{log}"
    );
    assert!(
        log.lines()
            .any(|line| line.contains("PANIC") && line.contains(expected)),
        "{log}"
    );
    if case == "failure" {
        fs::rename("target/images/held", "target/images/segments").unwrap();
    }
    no_local_segments();
}

fn check_reload(pg: &Postgres<'_>) {
    let mut config = fs::OpenOptions::new()
        .append(true)
        .open("data/postgresql.conf")
        .unwrap();
    let restore = config.metadata().unwrap().len();
    let offset = fs::metadata("postgres.log").unwrap().len() as usize;
    writeln!(
        config,
        "fsync = off\nsummarize_wal = on\nsync_replication_slots = on"
    )
    .unwrap();
    run(pg.ctl().arg("reload"));
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let log = fs::read_to_string("postgres.log").unwrap();
        let messages = &log[offset..];
        if messages.contains("External WAL storage requires fsync")
            && messages.contains("This WAL consumer does not support external WAL storage")
        {
            break;
        }
        assert!(Instant::now() < deadline, "{messages}");
        thread::sleep(Duration::from_millis(20));
    }
    assert_eq!(
        run(pg.psql().args([
            "-c",
            "SHOW fsync; SHOW summarize_wal; SHOW sync_replication_slots"
        ])),
        "on\noff\noff"
    );
    config.set_len(restore).unwrap();
}

fn check_retained(observer: &mut Client, redo: u64, keep: u64) {
    let snapshot = observer.status().unwrap();
    assert_eq!(snapshot.first_segno, redo - keep);
    assert_eq!(snapshot.next_segno, redo + 1);
    let wal = Path::new("target/images/pg_wal");
    assert_eq!(fs::read_dir(wal).unwrap().count() as u64, keep + 1);
    for segno in redo - keep..=redo {
        assert_eq!(
            fs::metadata(wal.join(name(segno * BASE))).unwrap().len(),
            BASE
        );
    }
    no_local_segments();
}

pub(super) fn exercise(pg: &Postgres<'_>, case: &str, start: Start, grant: Handoff, end: u64) {
    // Native creation must fail even if an accidental fallback would delete
    // the evidence before the next inventory check.
    fs::set_permissions("data/pg_wal", fs::Permissions::from_mode(0o500)).unwrap();
    boot(pg, "open_sync");
    if matches!(case, "failure" | "capacity" | "service-loss") {
        return expect_panic(pg, case);
    }
    let sql = |statement: &str| run(pg.psql().args(["-c", statement]));
    let mut observer = Client::connect(
        &pg.0.join("ipc"),
        grant.binding.identity,
        grant.server,
        wait,
    )
    .unwrap();
    if case == "continuation" {
        let mut page = [0; 8192];
        observer
            .read(end / BASE, 0, &mut page, &mut [0; 1024])
            .unwrap();
        overwrite_end(&page);
    }
    if case == "switch-exact" {
        // Advancing to the next segment did not upload synthetic padding.
        let mut data = [1; 8];
        let mut bits = [255];
        observer
            .read(end / BASE, (end % BASE) as u32, &mut data, &mut bits)
            .unwrap();
        assert_eq!((data, bits), ([0; 8], [0]));
    }
    sql("CREATE TABLE committed(i int PRIMARY KEY)");
    sql("CHECKPOINT");
    if case == "retention" {
        // Creating the table can already have crossed the import segment.
        let first = observer.status().unwrap().next_segno - 1;
        for i in 1..=9 {
            sql("SELECT pg_switch_wal()");
            sql("CHECKPOINT");
            let redo: u64 =
                sql("SELECT floor((redo_lsn - '0/0') / 1048576) FROM pg_control_checkpoint()")
                    .parse()
                    .unwrap();
            assert_eq!(redo, first + i);
            check_retained(&mut observer, redo, 1);
        }
        // Populate the third slot without a checkpoint. Flush alone must
        // not change the bound; the end-of-recovery checkpoint should.
        sql("ALTER SYSTEM SET wal_keep_size = 0");
        sql("SELECT pg_switch_wal()");
    }
    if case == "clean" {
        check_reload(pg);
        sql("SELECT pg_switch_wal()");
        sql("SELECT pg_logical_emit_message(false, 'large', repeat('x', 350000), true)");
        sql("SET synchronous_commit = off; INSERT INTO committed VALUES (0)");
        let inserted: u64 = sql("SELECT pg_current_wal_insert_lsn() - '0/0'")
            .parse()
            .unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        while observer.status().unwrap().through < inserted {
            assert!(
                Instant::now() < deadline,
                "WAL writer did not flush the async commit"
            );
            thread::sleep(Duration::from_millis(20));
        }
    }
    let mut ledger = fs::File::create_new("acknowledged").unwrap();
    thread::scope(|scope| {
        let handles: Vec<_> = (1..=4)
            .map(|i| {
                scope.spawn(move || sql(&format!("INSERT INTO committed VALUES ({i}) RETURNING i")))
            })
            .collect();
        for handle in handles {
            writeln!(ledger, "{}", handle.join().unwrap()).unwrap();
        }
    });
    ledger.sync_all().unwrap();
    let flushed: u64 = sql("SELECT pg_current_wal_flush_lsn() - '0/0'")
        .parse()
        .unwrap();
    let durable = observer.status().unwrap();
    assert!(durable.through >= flushed && flushed > end);
    if case == "retention" {
        assert!(durable.first_segno >= grant.snapshot.first_segno + 8);
        assert_eq!(durable.next_segno, durable.first_segno + 3);
    }
    no_local_segments();
    run(pg.ctl().args(["-m", "immediate", "stop"]));
    let second = renew(pg, start, grant);
    assert!(second.snapshot.through >= durable.through);
    assert!(observer.status().is_err());
    boot(pg, "open_datasync");
    let mut observer = Client::connect(
        &pg.0.join("ipc"),
        second.binding.identity,
        second.server,
        wait,
    )
    .unwrap();
    let acknowledged = fs::read_to_string("acknowledged").unwrap();
    assert_eq!(
        sql("SELECT i FROM committed WHERE i > 0 ORDER BY i"),
        acknowledged.trim()
    );
    if case == "clean" {
        assert_eq!(sql("SELECT count(*) FROM committed"), "5");
    }
    if case == "retention" {
        check_retained(&mut observer, durable.next_segno - 1, 0);
        let log = fs::read_to_string("postgres.log").unwrap();
        assert!(
            log.lines()
                .any(|line| line.contains("end-of-recovery")
                    && line.contains("2 removed, 0 recycled")),
            "{log}"
        );
        sql("SELECT pg_switch_wal()");
    }
    sql("INSERT INTO committed VALUES (5)");
    run(pg.ctl().args(["-m", "fast", "stop"]));
    no_local_segments();
    let shutdown = observer.status().unwrap();
    if case == "retention" {
        check_retained(&mut observer, durable.next_segno, 0);
    }
    let used = (shutdown.through % 8192) as usize;
    if used > 0 {
        let mut page = [0; 8192];
        let mut coverage = [0; 1024];
        observer
            .read(
                shutdown.through / BASE,
                (shutdown.through % BASE) as u32 - used as u32,
                &mut page,
                &mut coverage,
            )
            .unwrap();
        assert!(page[used..].iter().all(|&b| b == 0));
        for i in 0..8192 {
            assert_eq!(coverage[i / 8] & (1 << (i % 8)) != 0, i < used);
        }
    }
    let third = renew(pg, start, second);
    assert_eq!(shutdown, third.snapshot);
    assert!(third.snapshot.through > second.snapshot.through);
    boot(pg, "fsync");
    assert_eq!(sql("SELECT max(i) FROM committed"), "5");
    run(pg.ctl().args(["-m", "smart", "stop"]));
    no_local_segments();
}
