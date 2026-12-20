//! Client attachment in the disposable cutover adapter, before critical WAL I/O.

use super::*;

fn traced_start(pg: &Postgres<'_>, settings: &str, reject: &str) -> Command {
    let fault = pg.0.join("reject-attach");
    fs::write(&fault, reject).unwrap();
    let mut cmd = owner_command(pg, settings, "cutover");
    cmd.env("PG_WSPD_TEST_ATTACH", fault);
    cmd
}

fn check_rejection(messages: &str, role: &str) {
    let expected =
        format!("external WAL attach failed for {role}: stale external WAL generation or store");
    assert!(
        messages
            .lines()
            .any(|line| line.contains("FATAL") && line.contains(&expected)),
        "{messages}"
    );
    assert!(
        !messages.contains("PANIC")
            && !messages.contains("external WAL attachment inside a critical section"),
        "{messages}"
    );
}

#[test]
#[ignore = "requires the PG19 cutover adapter; run just recovery-test"]
fn auxiliary_attach_failure() {
    let root = Fixture::new();
    let path = root.path();
    init_bootstrap(path, 1);
    let _service = service_with_capacity(path, CAPACITY);
    let pg = Postgres(path);
    let data = path.join("data");
    let log = path.join("postgres.log");
    let binding = || Binding::load_import(&data).unwrap().unwrap();
    start(&pg);
    seed_commits(&pg);
    run(pg.ctl().args(["-m", "fast", "stop"]));
    let first = binding();
    let manifest = path.join("target/images/segments");

    owner_start(
        &pg,
        &format!(
            "{SETTINGS} -c max_connections={}",
            pg_wspd_protocol::MAX_CLIENTS
        ),
        "cutover",
        false,
        Some("external WAL clients; service limit is"),
    );
    assert_eq!(binding(), first);

    for role in ["startup", "checkpointer", "background writer", "walwriter"] {
        let prior = binding();
        let published = fs::read(&manifest).unwrap();
        let offset = fs::metadata(&log).unwrap().len() as usize;
        let output = traced_start(&pg, SETTINGS, role).output().unwrap();
        // PG19 can announce readiness before the WAL writer has attached.
        // Check the actual process exit rather than relying on pg_ctl alone.
        wait_until_stopped(&pg, role);
        let text = fs::read_to_string(&log).unwrap();
        let messages = &text[offset..];
        check_rejection(messages, role);
        assert!(
            !messages.contains(&format!("external WAL ready for {role} pid")),
            "{messages}"
        );
        if role == "startup" {
            assert!(
                !output.status.success()
                    && !messages.contains("pg_wspd pinned")
                    && !messages.contains("pg_wspd resumed"),
                "{messages}"
            );
        }
        assert_eq!(binding().identity.generation, prior.identity.generation + 1);
        assert_eq!(fs::read(&manifest).unwrap(), published);
        // Start every fault from a clean shutdown, including after a
        // failure late enough for PG19 to have entered production.
        start(&pg);
        assert_eq!(binding().identity.store_id, first.identity.store_id);
        check_acks(&pg);
        run(pg.ctl().args(["-m", "fast", "stop"]));
    }
}

#[test]
#[ignore = "requires the PG19 cutover adapter; run just recovery-test"]
fn process_readiness_and_first_eviction() {
    let root = Fixture::new();
    let path = root.path();
    init_bootstrap(path, 1);
    let _service = service_with_capacity(path, CAPACITY);
    let pg = Postgres(path);
    let data = path.join("data");
    let log = path.join("postgres.log");
    let reject = path.join("reject-attach");
    start(&pg);
    seed_commits(&pg);
    run(pg.ctl().args(["-m", "immediate", "stop"]));
    let settings = format!(
        "{SETTINGS} -c autovacuum=on -c autovacuum_naptime=1s \
                           -c io_method=worker -c io_min_workers=1"
    );
    let offset = fs::metadata(&log).unwrap().len() as usize;
    run(&mut traced_start(&pg, &settings, ""));
    let binding = Binding::load_import(&data).unwrap().unwrap();
    let mut observer = Client::connect(
        &path.join("ipc"),
        binding.identity,
        pinned_server(&pg),
        wait,
    )
    .unwrap();
    check_acks(&pg);
    sql(&pg, "SET debug_parallel_query=on; SELECT count(*) FROM ack");
    let mut session = pg.interactive();
    writeln!(session.stdin.as_mut().unwrap(), "SELECT pg_backend_pid();").unwrap();
    let mut pid = String::new();
    BufReader::new(session.stdout.as_mut().unwrap())
        .read_line(&mut pid)
        .unwrap();
    let pid: u32 = pid.trim().parse().unwrap();
    let ready = format!(
        "external WAL ready for client backend pid {pid} generation {}",
        binding.identity.generation
    );
    assert!(fs::read_to_string(&log).unwrap()[offset..].contains(&ready));

    // A new connection cannot run SQL. The already attached backend must
    // reuse its client even when its first WAL operation evicts dirty buffers.
    fs::write(&reject, "client backend").unwrap();
    let pos = fs::metadata(&log).unwrap().len() as usize;
    let refused = pg
        .psql()
        .args(["-c", "INSERT INTO ack VALUES (-1)"])
        .output()
        .unwrap();
    assert!(!refused.status.success());
    check_rejection(&fs::read_to_string(&log).unwrap()[pos..], "client backend");
    writeln!(
        session.stdin.as_mut().unwrap(),
        "SELECT pg_logical_emit_message(false, 'first', repeat('x', 350000), true) - '0/0';\n\
         SELECT pg_stat_force_next_flush();\n\
         SELECT wal_records, wal_buffers_full > 0 FROM pg_stat_get_backend_wal(pg_backend_pid());\n\
         INSERT INTO ack VALUES (0);"
    )
    .unwrap();
    let result = session.wait_with_output().unwrap();
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    let output = String::from_utf8(result.stdout).unwrap();
    let mut lines = output.lines().filter(|line| !line.is_empty());
    let end: u64 = lines.next().unwrap().parse().unwrap();
    assert_eq!(lines.next(), Some("1|t"), "{output}");
    assert!(observer.status().unwrap().through > end);
    fs::write(&reject, "").unwrap();
    assert_eq!(Binding::load_import(&data).unwrap(), Some(binding));

    let roles = [
        "startup",
        "checkpointer",
        "background writer",
        "walwriter",
        "io worker",
        "background worker",
        "autovacuum launcher",
        "autovacuum worker",
    ];
    let generation = format!("generation {}", binding.identity.generation);
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let text = fs::read_to_string(&log).unwrap();
        let messages = &text[offset..];
        if roles.iter().all(|role| {
            let prefix = format!("external WAL ready for {role} pid ");
            messages
                .lines()
                .any(|line| line.contains(&prefix) && line.ends_with(&generation))
        }) {
            assert_eq!(messages.matches(&ready).count(), 1);
            break;
        }
        assert!(Instant::now() < deadline, "{messages}");
        thread::sleep(Duration::from_millis(20));
    }
    run(pg.ctl().args(["-m", "immediate", "stop"]));
    start(&pg);
    assert_eq!(sql(&pg, "SELECT i FROM ack WHERE i <= 0"), "0");
    check_acks(&pg);
    run(pg.ctl().args(["-m", "fast", "stop"]));
}
