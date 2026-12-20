//! Real PG19 cutover must never adopt a different WAL mode or start over.

use super::*;

const ENABLED: &str = "pg_wspd.bootstrap=on";
const CAPACITY: u64 = 8 * BASE;

fn reject(pg: &Postgres<'_>, settings: &str, expected: &str) {
    owner_start(pg, settings, "cutover", false, Some(expected));
}

fn reject_legacy_service(pg: &Postgres<'_>) {
    // The legacy endpoint is live, but the segment namespace must be absent.
    let error = Client::connect(&pg.0.join("ipc"), ID, 0, wait)
        .err()
        .unwrap();
    assert_eq!(error.kind(), ErrorKind::ConnectionRefused);
    reject(
        pg,
        ENABLED,
        &format!("pg_wspd external WAL import: {error}"),
    );
}

#[test]
#[ignore = "requires the PG19 cutover adapter; run just recovery-test"]
fn staging_and_standalone_are_not_external() {
    let root = Fixture::new();
    let path = root.path();
    init_bootstrap(path, 1);
    let pg = Postgres(path);
    let data = path.join("data");
    let standalone = Service::start(path, true);
    let mut client = standalone.client();
    let before = client.status().unwrap();
    reject_legacy_service(&pg);
    assert_eq!(client.status().unwrap(), before);
    assert!(Binding::load_import(&data).unwrap().is_none());
    drop(client);
    drop(standalone);
    reject_target(path, "external", "store", "not an external WAL target");

    let stage = staging_service(path);
    reject_legacy_service(&pg);
    assert!(Binding::load_import(&data).unwrap().is_none());
    assert!(fs::read_dir(path.join("target")).unwrap().next().is_none());

    // With no owner selector the same library registers native v3. Let
    // PostgreSQL create a genuine staging snapshot, not a fake marker.
    let mut cmd = owner_command(
        &pg,
        "wal_storage_provider=native -c pg_wspd.bootstrap=on",
        "1",
    );
    run(cmd.env_remove("PG_WSPD_TEST_OWNER"));
    run(pg.ctl().args(["-m", "fast", "stop"]));
    drop(stage);
    let local = data.join(pg_wspd_protocol::Binding::COMPLETED);
    let owner = path.join("target/owner");
    let saved = fs::read(&local).unwrap();
    let staged = fs::read(&owner).unwrap();
    reject_target(path, "external", "target", "not an external WAL target");
    reject(&pg, ENABLED, "cannot recover a staged cluster");
    assert_eq!(fs::read(local).unwrap(), saved);
    assert_eq!(fs::read(owner).unwrap(), staged);
    assert!(!data.join(Binding::GUARD).exists());
}

#[test]
#[ignore = "requires the PG19 cutover adapter; run just recovery-test"]
fn cutover_uses_only_the_validated_shutdown_range() {
    let root = Fixture::new();
    let path = root.path();
    init_bootstrap(path, 1);
    let pg = Postgres(path);
    let data = path.join("data");
    let target = path.join("target");
    let _service = service_with_capacity(path, CAPACITY);
    let control = run(Command::new("pg_controldata").env("LC_ALL", "C").arg(&data));
    let checkpoint = parse_lsn(
        control
            .lines()
            .find_map(|line| line.strip_prefix("Latest checkpoint location:"))
            .unwrap()
            .trim(),
    );
    let first = checkpoint / BASE * BASE;
    let file = data.join("pg_wal").join(name(first));
    let original = fs::read(&file).unwrap();
    let end = shutdown_end(checkpoint, &original);
    let mut source = original.clone();
    if end > first + BASE {
        source.extend(fs::read(data.join("pg_wal").join(name(first + BASE))).unwrap());
    }
    source.truncate((end - first) as usize);
    assert!(!end.is_multiple_of(BASE));
    let pristine = || {
        assert!(Binding::load_import(&data).unwrap().is_none());
        assert!(fs::read_dir(&target).unwrap().next().is_none());
    };
    reject(
        &pg,
        "pg_wspd.bootstrap=off",
        "requires pg_wspd.bootstrap=on",
    );
    pristine();
    let offset = (checkpoint - first) as usize + 20;
    let edit = fs::OpenOptions::new().write(true).open(&file).unwrap();
    edit.write_all_at(&[original[offset] ^ 1], offset as u64)
        .unwrap();
    reject(&pg, ENABLED, "invalid bootstrap WAL");
    pristine();
    edit.write_all_at(&original[offset..offset + 1], offset as u64)
        .unwrap();
    drop(edit);
    let last = data.join("pg_wal").join(name(end));
    let edit = fs::OpenOptions::new().write(true).open(last).unwrap();
    edit.write_all_at(&[1], end % BASE).unwrap();
    reject(&pg, ENABLED, "unexpected data after shutdown checkpoint");
    pristine();
    edit.write_all_at(&[0], end % BASE).unwrap();
    drop(edit);
    let occupied = target.join("occupied");
    fs::write(&occupied, b"keep").unwrap();
    reject(&pg, ENABLED, "target is not empty");
    assert_eq!(fs::read(&occupied).unwrap(), b"keep");
    fs::remove_file(occupied).unwrap();
    pristine();
    assert!(fs::read(file).unwrap() == original);

    owner_start(&pg, ENABLED, "cutover", false, None);
    let binding = Binding::load_import(&data).unwrap().unwrap();
    let pending = binding.pending.unwrap();
    assert_eq!(
        (binding.start_lsn, pending.checkpoint, pending.end),
        (first, checkpoint, end)
    );
    assert_eq!(binding.phase(&data).unwrap(), Conversion::Active);
    let log = fs::read_to_string(path.join("postgres.log")).unwrap();
    let end_lsn = lsn(end);
    assert!(
        log.contains(&format!(
            "pinned external WAL snapshot 2 through {end_lsn} "
        )) && log.contains(&format!(
            "resumed external snapshot 2: record {end_lsn}, insert {end_lsn},"
        )),
        "{log}"
    );
    let current = run(pg
        .psql()
        .args(["-c", "SELECT checkpoint_lsn FROM pg_control_checkpoint()"]));
    assert_eq!(parse_lsn(&current), checkpoint);
    let mut observer = Client::connect(
        &path.join("ipc"),
        binding.identity,
        pinned_server(&pg),
        wait,
    )
    .unwrap();
    for (i, expected) in source.chunks(MAX_PAYLOAD).enumerate() {
        let pos = first + (i * MAX_PAYLOAD) as u64;
        let mut bytes = vec![0; expected.len()];
        let mut bits = vec![0; expected.len().div_ceil(8)];
        observer
            .read(pos / BASE, (pos % BASE) as u32, &mut bytes, &mut bits)
            .unwrap();
        assert!(bytes == expected, "changed bootstrap bytes at {}", lsn(pos));
        assert!(bits.iter().all(|&b| b == 0xff));
    }
    run(pg.ctl().args(["-m", "fast", "stop"]));
}

#[test]
#[ignore = "requires the PG19 cutover adapter; run just recovery-test"]
fn active_binding_survives_mode_changes_and_store_loss() {
    let root = Fixture::new();
    let path = root.path();
    init_bootstrap(path, 1);
    let pg = Postgres(path);
    let data = path.join("data");
    let target = path.join("target");
    let service = service_with_capacity(path, CAPACITY);
    owner_start(&pg, ENABLED, "cutover", false, None);
    let change = pg
        .psql()
        .args(["-c", "SET wal_storage_provider = native"])
        .output()
        .unwrap();
    assert!(!change.status.success());
    assert!(
        String::from_utf8_lossy(&change.stderr).contains("cannot be changed without restarting")
    );
    assert_eq!(
        run(pg.psql().args(["-c", "SHOW wal_storage_provider"])),
        "pg_wspd"
    );
    run(pg
        .psql()
        .args(["-c", "CREATE TABLE proof AS SELECT 42 AS i"]));
    run(pg.ctl().args(["-m", "fast", "stop"]));
    let binding = Binding::load_import(&data).unwrap().unwrap();
    let owner = fs::read(target.join("external.owner")).unwrap();
    let receipt = fs::read(target.join("external.active")).unwrap();
    let control = fs::read(data.join("global/pg_control")).unwrap();
    let unchanged = || {
        assert_eq!(Binding::load_import(&data).unwrap(), Some(binding));
        assert_eq!(fs::read(data.join("global/pg_control")).unwrap(), control);
        Binding::require_empty(&data).unwrap();
    };
    reject(&pg, "wal_storage_provider=native", "cannot use native WAL");
    reject(
        &pg,
        "shared_preload_libraries=''",
        "no external WAL storage provider registered",
    );
    check_owner_start(
        &pg,
        owner_command(&pg, ENABLED, "cutover").env_remove("PG_WSPD_TEST_OWNER"),
        Some("native WAL storage provider cannot supply external WAL"),
    );
    check_owner_start(
        &pg,
        owner_command(&pg, ENABLED, "cutover").env("PG_WSPD_TEST_HANDOFF", path.join("handoff")),
        Some("external WAL reservation cannot use a test handoff"),
    );
    import_attempt(
        &pg,
        ENABLED,
        "import-only provider cannot enter external WAL cutover",
    );
    for (api, expected) in [
        ("recovery", "incompatible external WAL recovery provider"),
        ("writer", "incompatible external WAL writer"),
    ] {
        check_owner_start(
            &pg,
            owner_command(&pg, ENABLED, "cutover").env("PG_WSPD_TEST_BAD_API", api),
            Some(expected),
        );
    }
    unchanged();
    assert_eq!(fs::read(target.join("external.owner")).unwrap(), owner);
    drop(service);
    reject_target(
        path,
        "stage",
        "target",
        "external WAL target cannot be used for staging",
    );

    let held = path.join("held");
    fs::rename(&target, &held).unwrap();
    fs::create_dir(&target).unwrap();
    let empty = service_with_capacity(path, CAPACITY);
    reject(&pg, ENABLED, "missing or mismatched bootstrap claim");
    unchanged();
    assert!(fs::read_dir(&target).unwrap().next().is_none());
    drop(empty);
    fs::remove_dir(&target).unwrap();
    let standalone = Service::start_for(path, true, binding.identity.system_id);
    reject_legacy_service(&pg);
    unchanged();
    drop(standalone);

    // The right contents at a different physical target are not a new grant.
    run(Command::new("cp").arg("-a").arg(&held).arg(&target));
    let copy = service_with_capacity(path, CAPACITY);
    reject(&pg, ENABLED, "stale or mismatched WAL binding");
    unchanged();
    assert_eq!(fs::read(target.join("external.owner")).unwrap(), owner);
    drop(copy);
    fs::rename(&target, path.join("copy")).unwrap();
    fs::rename(&held, &target).unwrap();
    let _replacement = service_with_capacity(path, CAPACITY);
    owner_start(&pg, ENABLED, "cutover", false, None);
    let next = Binding::load_import(&data).unwrap().unwrap();
    assert_eq!(next.identity.store_id, binding.identity.store_id);
    assert_eq!(next.identity.generation, binding.identity.generation + 1);
    assert_eq!(fs::read(target.join("external.active")).unwrap(), receipt);
    let log = fs::read_to_string(path.join("postgres.log")).unwrap();
    assert_eq!(log.matches("imported WAL records over IPC").count(), 1);
    assert_eq!(run(pg.psql().args(["-c", "SELECT i FROM proof"])), "42");
    run(pg.ctl().args(["-m", "fast", "stop"]));
}
