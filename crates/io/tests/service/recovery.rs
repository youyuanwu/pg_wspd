//! A standalone coordinator seeds the service from a stopped disposable
//! cluster. Only PostgreSQL's startup process receives the next ticket.

use std::{io::Write, os::unix::fs::FileExt};

use pg_wspd_protocol::external::Conversion;

use super::super::postgres::{Postgres, crash_session, init_bootstrap, run, staging_service};
use super::*;

const CHILD_CASE: &str = "PG_WSPD_TEST_REDO_CASE";

#[path = "live.rs"]
mod live;

#[path = "modes.rs"]
mod modes;

#[cfg(feature = "fault-injection")]
#[path = "failures.rs"]
mod failures;

fn lsn(pos: u64) -> String {
    format!("{:X}/{:08X}", pos >> 32, pos as u32)
}

fn parse_lsn(value: &str) -> u64 {
    let (hi, lo) = value.split_once('/').unwrap();
    (u64::from_str_radix(hi, 16).unwrap() << 32) + u64::from_str_radix(lo, 16).unwrap()
}

fn shutdown_end(checkpoint: u64, segment: &[u8]) -> u64 {
    let offset = (checkpoint % BASE) as usize;
    let len = u32::from_ne_bytes(segment[offset..offset + 4].try_into().unwrap());
    let mut end = checkpoint + u64::from(len).next_multiple_of(8);
    let boundary = checkpoint.next_multiple_of(8192);
    if end > boundary {
        end += if boundary.is_multiple_of(BASE) {
            40
        } else {
            24
        };
    }
    end
}

fn pinned_server(pg: &Postgres<'_>) -> u128 {
    fs::read_to_string(pg.0.join("postgres.log"))
        .unwrap()
        .lines()
        .rev()
        .find(|line| line.contains("pg_wspd pinned external WAL snapshot"))
        .unwrap()
        .rsplit_once(" on server ")
        .unwrap()
        .1
        .parse()
        .unwrap()
}

fn name(pos: u64) -> String {
    format!(
        "00000001{:08X}{:08X}",
        pos >> 32,
        (pos as u32) / ID.segment_size
    )
}

fn overwrite_end(page: &[u8]) -> usize {
    // PG19 long page header, XLP_FIRST_IS_OVERWRITE_CONTRECORD and
    // the first record's xl_info and xl_rmid (XLOG_OVERWRITE_CONTRECORD).
    assert_ne!(
        u16::from_ne_bytes(page[2..4].try_into().unwrap()) & 0x0004,
        0
    );
    assert_eq!(page[40 + 16] & 0xf0, 0xd0);
    assert_eq!(page[40 + 17], 0);
    let len = u32::from_ne_bytes(page[40..44].try_into().unwrap());
    40 + (len as usize).next_multiple_of(8)
}

fn exercise(case: &str, live: bool) {
    let root = env::current_dir().unwrap();
    let ipc = root.join("ipc");
    let data = root.join("data");
    let wal = data.join("pg_wal");
    run(Command::new("initdb").args(["-D", "data", "--wal-segsize=1", "--no-sync", "--no-locale"]));
    writeln!(
        fs::OpenOptions::new()
            .append(true)
            .open(data.join("postgresql.conf"))
            .unwrap(),
        "listen_addresses = ''
         unix_socket_directories = '{}'
         wal_level = minimal
         max_wal_senders = 0
         max_replication_slots = 0
         autovacuum = off
         fsync = on
         wal_buffers = '128kB'
         wal_writer_delay = '10ms'
         restart_after_crash = off
         checkpoint_timeout = '30min'",
        root.display()
    )
    .unwrap();
    let pg = Postgres(&root);
    let ctl = || {
        let mut cmd = pg.ctl();
        cmd.args(["-l", "postgres.log"]);
        cmd
    };
    let sql = |statement: &str| run(pg.psql().args(["-c", statement]));
    let message = |n| {
        sql(&format!(
            "SELECT pg_logical_emit_message(false, 'test', repeat('x', {n}), true) - '0/0'"
        ))
        .parse::<u64>()
        .unwrap()
    };
    let mut relation = None;
    let mut previous = 0;
    let mut end = 0;
    if !matches!(case, "clean" | "clean-extra" | "retention") {
        run(ctl().arg("start"));
        sql("SELECT pg_switch_wal()");
        sql("CHECKPOINT");
        sql("CREATE TABLE redo_proof(i int)");
        let file = data.join(sql("SELECT pg_relation_filepath('redo_proof')"));
        previous = message(5);
        end = match case {
            "switch" | "switch-exact" | "bad-padding" | "bad-switch" => {
                let switch: u64 = sql("SELECT pg_switch_wal() - '0/0'").parse().unwrap();
                assert!(!switch.is_multiple_of(BASE));
                if case == "switch-exact" {
                    switch
                } else {
                    switch.next_multiple_of(8192) + 8192
                }
            }
            "continuation" => message(1_100_000) / BASE * BASE,
            "multi-segment" => message(1_100_000),
            "split-header" => {
                // Leave the first eight bytes of the rejected header on
                // this page. A long logical message has 58 bytes of framing
                // (record, data header, message header and "test\0").
                let target = (previous + 512).next_multiple_of(8192) - 8;
                let page_header = if target / 8192 > previous / 8192 {
                    24
                } else {
                    0
                };
                previous = message(target - previous - 58 - page_header);
                assert_eq!(previous, target);
                message(128);
                previous + 8
            }
            "header" | "payload" => {
                message(128);
                previous + if case == "header" { 2 } else { 32 }
            }
            "corrupt" => {
                message(128);
                message(5)
            }
            _ => previous,
        };
        run(ctl().args(["-m", "immediate", "stop"]));
        // A CREATE replay must recreate the file; a successful checkpoint
        // lookup or independent record scan alone cannot do so.
        fs::remove_file(&file).unwrap();
        relation = Some(file);
    }
    let control = run(Command::new("pg_controldata").env("LC_ALL", "C").arg(&data));
    let field = |key: &str| {
        control
            .lines()
            .find_map(|line| line.strip_prefix(key))
            .unwrap()
            .trim()
    };
    let checkpoint = parse_lsn(field("Latest checkpoint location:"));
    let redo = parse_lsn(field("Latest checkpoint's REDO location:"));
    let first = redo / BASE * BASE;
    if end == 0 {
        assert_eq!(checkpoint, redo);
        let file = fs::read(wal.join(name(checkpoint))).unwrap();
        end = shutdown_end(checkpoint, &file);
        if case == "clean-extra" {
            end += 8;
        }
    } else {
        assert!(redo < checkpoint && checkpoint < end);
    }
    let dir = fs::metadata(".").unwrap();
    let pid = std::process::id();
    fs::write("postmaster.pid", pid.to_string()).unwrap();
    let start = Start {
        binding: Binding {
            identity: Identity {
                system_id: field("Database system identifier:").parse().unwrap(),
                store_id: 0,
                generation: 0,
                ..ID
            },
            device: dir.dev(),
            inode: dir.ino(),
            conversion_id: 123,
            start_lsn: first,
            transition: 0,
            pending: None,
        },
        pid,
        reset: false,
    };
    let owner = Client::start(&ipc, start, None, wait, persist).unwrap();
    let mut writer = Client::startup(&ipc, owner, wait).unwrap();
    writer.resume(first).unwrap();
    for base in (first..end).step_by(BASE as usize) {
        let mut bytes = fs::read(wal.join(name(base))).unwrap();
        bytes.truncate((end - base).min(BASE) as usize);
        if case == "corrupt" && previous / BASE == base / BASE {
            bytes[(previous - base) as usize + 28] ^= 1;
        }
        if case == "bad-padding" && base + BASE >= end {
            *bytes.last_mut().unwrap() = 1;
        }
        if case == "bad-switch" && previous / BASE == base / BASE {
            // Damage the switch CRC before the store checksums the image.
            let header = &mut bytes[(previous - base) as usize..];
            assert_eq!(header[16] & 0xf0, 0x40);
            header[20] ^= 1;
        }
        for (n, part) in bytes.chunks(MAX_PAYLOAD).enumerate() {
            if case == "gap" && base == first && n == 0 {
                writer.write(base / BASE, 0, &part[..40], 0).unwrap();
                writer.write(base / BASE, 41, &part[41..], 0).unwrap();
                continue;
            }
            writer
                .write(base / BASE, (n * MAX_PAYLOAD) as u32, part, 0)
                .unwrap();
        }
    }
    let snapshot = writer.flush(end).unwrap();
    if case == "multi-segment" {
        assert_eq!(snapshot.next_segno - snapshot.first_segno, 2);
    }
    drop(writer);
    let grant = Client::start(
        &ipc,
        Start {
            binding: owner.binding,
            reset: true,
            ..start
        },
        Some(owner.server),
        wait,
        persist,
    )
    .unwrap();
    assert_eq!(grant.snapshot, snapshot);
    if case == "io-error" {
        // Damage the last page of the first batch after verification. Even
        // the first page must not be returned from the failed batch.
        fs::OpenOptions::new()
            .write(true)
            .open(root.join("target/images/pg_wal").join(name(first)))
            .unwrap()
            .write_all_at(b"bad!", (MAX_PAYLOAD - 8192) as u64)
            .unwrap();
    }
    let cluster = fs::metadata(&data).unwrap();
    let handoff = root.join("handoff");
    publish_record(&handoff, &(cluster.dev(), cluster.ino(), grant)).unwrap();
    fs::create_dir("withheld").unwrap();
    for entry in fs::read_dir(&wal).unwrap() {
        let entry = entry.unwrap();
        if entry.file_type().unwrap().is_file() {
            fs::rename(entry.path(), root.join("withheld").join(entry.file_name())).unwrap();
        }
    }
    if live {
        if matches!(case, "retention" | "switch-exact") {
            writeln!(
                fs::OpenOptions::new()
                    .append(true)
                    .open("data/postgresql.conf")
                    .unwrap(),
                "wal_keep_size = '1MB'"
            )
            .unwrap();
        }
        return live::exercise(&pg, case, start, grant, end);
    }
    let recover = || {
        let offset = fs::metadata("postgres.log").map_or(0, |m| m.len() as usize);
        let output = external_start(&pg, None);
        assert!(
            !output.status.success(),
            "external recovery proceeded to native writes"
        );
        fs::read_to_string("postgres.log").unwrap()[offset..].to_owned()
    };
    if case == "complete" {
        let marker = data.join(pg_wspd_protocol::Binding::COMPLETED);
        fs::write(&marker, b"staging").unwrap();
        let log = recover();
        assert!(log.contains("cannot recover a staged cluster"), "{log}");
        fs::remove_file(marker).unwrap();
        for local in [
            name(first),
            format!("{}.partial", name(first)),
            "xlogtemp.123".into(),
        ] {
            let path = wal.join(local);
            fs::write(&path, b"unexpected").unwrap();
            let log = recover();
            assert!(log.contains("unexpected local WAL file"), "{log}");
            assert_eq!(fs::read(&path).unwrap(), b"unexpected");
            fs::remove_file(path).unwrap();
        }
    }
    let log = recover();
    assert!(
        log.contains("pg_wspd pinned external WAL snapshot"),
        "{case}: {log}"
    );
    assert!(
        fs::read_dir(&wal)
            .unwrap()
            .all(|e| e.unwrap().file_type().unwrap().is_dir())
    );
    let observer = Client::connect(&ipc, grant.binding.identity, grant.server, wait);
    if case == "io-error" {
        assert!(
            log.contains(&format!("pg_wspd external WAL read at {}:", lsn(first)))
                && log.contains("checksum mismatch")
                && !log.contains("pg_wspd resumed"),
            "{log}"
        );
        assert!(observer.is_err());
        return;
    }
    let mut observer = observer.unwrap();
    assert_eq!(observer.status().unwrap(), snapshot);
    let failure = match case {
        "corrupt" | "bad-switch" => Some("not an incomplete tail"),
        "bad-padding" => Some("invalid external WAL segment switch padding"),
        "clean-extra" => Some("inconsistent external WAL recovery boundary"),
        "gap" => Some("gap in external WAL page coverage"),
        _ => None,
    };
    if let Some(reason) = failure {
        assert!(
            log.contains(reason) && !log.contains("pg_wspd resumed"),
            "{case}: {log}"
        );
        assert!(observer.flush(end).is_err());
        return;
    }
    let insert = match case {
        "switch" | "switch-exact" => end.next_multiple_of(BASE),
        "header" | "payload" => previous,
        _ => end,
    };
    assert!(
        log.contains(&format!(
            "external WAL recovery complete at {}; live writes are disabled",
            lsn(insert)
        )),
        "{case}: {log}"
    );
    assert!(
        log.contains("pg_wspd resumed external snapshot"),
        "{case}: {log}"
    );
    if case == "clean" {
        let reads: u64 = log
            .split_once("read batches ")
            .unwrap()
            .1
            .lines()
            .next()
            .unwrap()
            .parse()
            .unwrap();
        let scan = BASE / MAX_PAYLOAD as u64;
        // The decoder can revisit the header and shutdown checkpoint after the scan.
        assert!((scan..=scan + 4).contains(&reads), "{log}");
    }
    if matches!(case, "continuation" | "split-header") {
        assert!(
            log.contains(&format!("aborted {}, missing {}", lsn(previous), lsn(end))),
            "{log}"
        );
    }
    if let Some(file) = relation {
        assert!(
            file.exists() && log.contains("redo starts at"),
            "{case}: {log}"
        );
    }
}

fn test_library() -> std::path::PathBuf {
    Path::new(env!("CARGO_BIN_EXE_pg_wspd_io")).with_file_name("libpg_wspd.so")
}

fn external_start(pg: &Postgres<'_>, live_method: Option<&str>) -> std::process::Output {
    let mut options = format!(
        "-c shared_preload_libraries={} -c wal_storage_provider=pg_wspd -c pg_wspd.ipc_directory={}",
        test_library().display(),
        pg.0.join("ipc").display()
    );
    let mut cmd = pg.ctl();
    cmd.env("PG_WSPD_TEST_HANDOFF", pg.0.join("handoff"))
        .env_remove("PG_WSPD_TEST_ATTACH")
        .env_remove("PG_WSPD_TEST_BAD_API")
        .env_remove("PG_WSPD_TEST_OWNER")
        .env_remove("PG_WSPD_TEST_LIVE");
    if let Some(method) = live_method {
        cmd.env("PG_WSPD_TEST_LIVE", "1");
        options.push_str(&format!(" -c wal_sync_method={method}"));
    }
    cmd.args(["-l", "postgres.log", "-o", &options, "start"])
        .output()
        .unwrap()
}

fn import_attempt(pg: &Postgres<'_>, settings: &str, expected: &str) {
    owner_start(pg, settings, "1", false, Some(expected));
}

fn owner_command(pg: &Postgres<'_>, settings: &str, mode: &str) -> Command {
    let options = format!(
        "-c shared_preload_libraries={} -c wal_storage_provider=pg_wspd -c {settings}",
        test_library().display()
    );
    let mut cmd = pg.ctl();
    cmd.env("PG_WSPD_TEST_OWNER", mode)
        .env_remove("PG_WSPD_TEST_ATTACH")
        .env_remove("PG_WSPD_TEST_BAD_API")
        .env_remove("PG_WSPD_TEST_HANDOFF")
        .env_remove("PG_WSPD_TEST_LIVE")
        .env_remove("PG_WSPD_TEST_STOP_AFTER_UNLINK")
        .env_remove("PG_WSPD_TEST_CRASH_REPLAY_AT")
        .env_remove("PG_WSPD_TEST_CRASH_STARTUP_IO")
        .arg("-l")
        .arg(pg.0.join("postgres.log"))
        .args(["-o", &options, "start"]);
    cmd
}

fn owner_start(
    pg: &Postgres<'_>,
    settings: &str,
    mode: &str,
    interrupt: bool,
    expected: Option<&str>,
) {
    let mut cmd = owner_command(pg, settings, mode);
    if interrupt {
        cmd.env("PG_WSPD_TEST_STOP_AFTER_UNLINK", "1");
    }
    check_owner_start(pg, &mut cmd, expected);
}

fn check_owner_start(pg: &Postgres<'_>, cmd: &mut Command, expected: Option<&str>) {
    let log = pg.0.join("postgres.log");
    let offset = fs::metadata(&log).map_or(0, |m| m.len() as usize);
    let output = cmd.output().unwrap();
    let text = fs::read_to_string(&log).unwrap();
    let messages = &text[offset..];
    let Some(expected) = expected else {
        assert!(output.status.success(), "{messages}");
        assert!(
            messages.contains("pg_wspd resumed external snapshot"),
            "{messages}"
        );
        Binding::require_empty(&pg.0.join("data")).unwrap();
        return;
    };
    assert!(
        !output.status.success() && messages.contains(expected),
        "{messages}"
    );
    assert!(!pg.0.join("data/postmaster.pid").exists());
    if expected.starts_with("verified external WAL") {
        assert!(
            messages.contains("imported WAL records over IPC"),
            "{messages}"
        );
    }
}

#[derive(serde::Deserialize)]
struct Owner {
    pending: bool,
    binding: Binding,
}

#[test]
#[ignore = "requires the PG19 postmaster import adapter; run just recovery-test"]
fn postmaster_import() {
    let root = Fixture::new();
    let path = root.path();
    init_bootstrap(path, 1);
    let data = path.join("data");
    let target = path.join("target");
    let local = data.join(Binding::LOCAL);
    let guard = data.join(Binding::GUARD);
    let owner = || {
        load_record::<Owner>(&target.join("external.owner"))
            .unwrap()
            .unwrap()
    };
    let binding = || Binding::load_import(&data).unwrap().unwrap();
    let control = fs::read(data.join("global/pg_control")).unwrap();
    let native = || {
        let mut files = std::collections::BTreeMap::new();
        for entry in fs::read_dir(data.join("pg_wal")).unwrap() {
            let entry = entry.unwrap();
            if entry.file_type().unwrap().is_file() {
                files.insert(entry.file_name(), fs::read(entry.path()).unwrap());
            }
        }
        files
    };
    let original = native();
    assert!(!original.is_empty());
    let pg = Postgres(path);
    let attempt = |settings: &str, expected: &str| import_attempt(&pg, settings, expected);
    let enabled = "pg_wspd.bootstrap=on";
    attempt("pg_wspd.bootstrap=off", "requires pg_wspd.bootstrap=on");
    attempt(enabled, "pg_wspd external WAL import:");
    assert!(!guard.exists() && !local.exists());
    let small = service_with_capacity(path, BASE - 1);
    attempt(enabled, "insufficient external WAL capacity");
    assert!(!guard.exists() && !local.exists());
    drop(small);
    let first = service(path);
    let staged = data.join(pg_wspd_protocol::Binding::COMPLETED);
    fs::write(&staged, b"not a conversion").unwrap();
    attempt(enabled, "cannot recover a staged cluster");
    fs::remove_file(staged).unwrap();
    let sentinel = target.join("occupied");
    fs::write(&sentinel, b"existing").unwrap();
    attempt(enabled, "target is not empty");
    assert!(!guard.exists() && !local.exists());
    fs::remove_file(sentinel).unwrap();
    drop(first);

    // Interrupt the first claim just after PGDATA's unassigned intent.
    // The real service can then take over that exact intent.
    use pg_wspd_protocol::external::{Completion, Operation, Server};
    let mut preflight = Server::bind(&path.join("ipc")).unwrap();
    thread::scope(|scope| {
        let child = scope.spawn(|| attempt(enabled, "interrupted before grant"));
        let deadline = Instant::now() + Duration::from_secs(10);
        while !child.is_finished() {
            assert!(Instant::now() < deadline);
            if !preflight
                .serve_one(|_, op| match op {
                    Operation::CheckEmpty { .. } => Ok(Completion::default()),
                    Operation::Start(_) => Err(io::Error::other("interrupted before grant")),
                    _ => panic!("unexpected WAL access before grant"),
                })
                .unwrap()
            {
                thread::sleep(Duration::from_millis(1));
            }
        }
    });
    drop(preflight);
    let intent = binding();
    assert_eq!(intent.identity.generation, 0);
    assert_eq!(intent.phase(&data).unwrap(), Conversion::Pending);
    assert_eq!(intent.inventory(&data).unwrap().files.len(), original.len());

    // Stop after service verification but before the local phase change.
    let first = service(path);
    let promotion = guard.with_added_extension("next");
    fs::create_dir(&promotion).unwrap();
    attempt(enabled, "imported WAL records over IPC");
    fs::remove_dir(promotion).unwrap();
    let initial = binding();
    assert_eq!(initial.identity.generation, 1);
    assert_eq!(initial, owner().binding);
    assert!(!owner().pending);
    assert_eq!(initial.phase(&data).unwrap(), Conversion::Pending);
    let receipt = target.join("external.verified");
    assert!(
        receipt.is_file(),
        "{}",
        fs::read_to_string(path.join("postgres.log")).unwrap()
    );
    let verified = fs::read(&receipt).unwrap();
    let manifest = fs::read(target.join("images/segments")).unwrap();
    assert_eq!(native(), original);
    assert_eq!(fs::metadata(&guard).unwrap().len(), 72);
    attempt("wal_storage_provider=native", "cannot use native WAL");
    attempt("pg_wspd.generation=1", "cannot use manual IDs");

    // Fail after the service durably proposes generation 2. The local
    // binding must remain at 1 and retry must finish the exact proposal.
    let blocker = local.with_added_extension("next");
    fs::create_dir(&blocker).unwrap();
    attempt(enabled, "pg_wspd external WAL import:");
    fs::remove_dir(blocker).unwrap();
    let proposed = owner();
    assert!(proposed.pending);
    assert_eq!(binding(), initial);
    first.crash();
    let replacement = service(path);
    attempt(
        "pg_wspd.bootstrap=off",
        "verified external WAL generation 2;",
    );
    let second = binding();
    assert_eq!(second, proposed.binding);
    assert!(!owner().pending);
    assert_eq!(second.phase(&data).unwrap(), Conversion::Verified);
    assert_eq!(fs::read(&receipt).unwrap(), verified);
    assert_eq!(fs::read(target.join("images/segments")).unwrap(), manifest);
    fs::rename(&receipt, path.join("withheld-receipt")).unwrap();
    attempt(enabled, "missing service WAL verification receipt");
    fs::rename(path.join("withheld-receipt"), &receipt).unwrap();
    assert_eq!(second.identity.store_id, initial.identity.store_id);
    assert_ne!(second.transition, initial.transition);
    publish_record(&local, &initial).unwrap();
    attempt(enabled, "stale or mismatched WAL binding");
    let mut wrong = second;
    wrong.conversion_id ^= 1;
    publish_record(&local, &wrong).unwrap();
    attempt(enabled, "does not match guard or PGDATA");
    let mut changed = second;
    changed.pending.as_mut().unwrap().checksum ^= 1;
    publish_record(&local, &changed).unwrap();
    attempt(enabled, "reservation or native source changed");
    publish_record(&local, &second).unwrap();
    let original_dir = path.join("original");
    fs::rename(&data, &original_dir).unwrap();
    run(Command::new("cp").arg("-a").arg(&original_dir).arg(&data));
    attempt(enabled, "does not match guard or PGDATA");
    fs::rename(&data, path.join("copy")).unwrap();
    fs::rename(&original_dir, &data).unwrap();
    assert_eq!(owner().binding, second);
    let file = data.join("pg_wal").join(name(initial.start_lsn));
    let withheld = path.join("original-segment");
    fs::rename(&file, &withheld).unwrap();
    fs::copy(&withheld, &file).unwrap();
    attempt(enabled, "reservation or native source changed");
    fs::rename(withheld, &file).unwrap();
    attempt(
        enabled,
        "verified external WAL generation 3; retirement and activation are disabled",
    );
    assert_eq!(binding(), owner().binding);
    let third = binding();
    drop(replacement);
    assert_eq!(fs::read(target.join("images/segments")).unwrap(), manifest);
    let end = third.pending.unwrap().end;
    let wal = target.join("images/pg_wal");
    assert_eq!(
        fs::read_dir(&wal).unwrap().count() as u64,
        end.div_ceil(BASE) - third.start_lsn / BASE
    );
    for base in (third.start_lsn..end).step_by(BASE as usize) {
        let bytes = fs::read(wal.join(name(base))).unwrap();
        let len = (end - base).min(BASE) as usize;
        assert_eq!(bytes.len(), BASE as usize);
        assert_eq!(
            &bytes[..len],
            &fs::read(data.join("pg_wal").join(name(base))).unwrap()[..len]
        );
        assert!(bytes[len..].iter().all(|&b| b == 0));
    }
    fs::rename(&target, path.join("withheld-target")).unwrap();
    fs::create_dir(&target).unwrap();
    let _empty = service(path);
    attempt(enabled, "missing or mismatched bootstrap claim");
    assert_eq!(binding(), third);
    assert!(fs::read_dir(&target).unwrap().next().is_none());
    assert_eq!(native(), original);
    assert_eq!(fs::read(data.join("global/pg_control")).unwrap(), control);
}

#[test]
#[ignore = "requires the PG19 postmaster import adapter; run just recovery-test"]
fn verified_import_rechecks_coverage_and_decodes_over_ipc() {
    use pg_wspd_protocol::{
        Grant,
        external::{Completion, Operation, Server, Snapshot},
    };
    let root = Fixture::new();
    let path = root.path();
    init_bootstrap(path, 1);
    let pg = Postgres(path);
    let data = path.join("data");
    let real = service(path);
    import_attempt(
        &pg,
        "pg_wspd.bootstrap=on",
        "verified external WAL generation 1;",
    );
    drop(real);
    let initial = Binding::load_import(&data).unwrap().unwrap();
    assert_eq!(initial.phase(&data).unwrap(), Conversion::Verified);
    let source = initial.pending.unwrap();
    let snapshot = Snapshot {
        id: 2,
        first_segno: initial.start_lsn / BASE,
        next_segno: source.end.div_ceil(BASE),
        through: source.end,
    };
    let mut server = Server::bind(&path.join("ipc")).unwrap();
    for (bad_suffix, expected) in [
        (true, "unexpected imported WAL coverage"),
        (false, "incorrect resource manager data checksum"),
    ] {
        let mut injected = false;
        let mut comparing = true;
        thread::scope(|scope| {
            let child = scope.spawn(|| import_attempt(&pg, "pg_wspd.bootstrap=on", expected));
            let deadline = Instant::now() + Duration::from_secs(15);
            while !child.is_finished() {
                assert!(Instant::now() < deadline);
                if !server
                    .serve_one(|ctx, op| {
                        let mut reply = Completion {
                            snapshot,
                            ..Default::default()
                        };
                        match op {
                            Operation::Start(start) => {
                                reply.grant = Grant {
                                    store_id: ctx.identity.store_id,
                                    generation: ctx.identity.generation + 1,
                                    transition: start.binding.transition.wrapping_add(1).max(1),
                                };
                            }
                            Operation::Confirm {
                                reservation: true, ..
                            } => (),
                            Operation::Read {
                                segno,
                                offset,
                                out,
                                coverage,
                            } => {
                                assert_eq!(ctx.snapshot, snapshot.id);
                                let pos = segno * BASE + u64::from(offset);
                                let end = pos + out.len() as u64;
                                let file = path.join("target/images/pg_wal").join(name(pos));
                                fs::File::open(file)
                                    .unwrap()
                                    .read_exact_at(out, u64::from(offset))
                                    .unwrap();
                                if end <= source.end {
                                    coverage.fill(0xff);
                                }
                                if bad_suffix && pos == source.end {
                                    coverage[0] = 1;
                                    injected = true;
                                } else if !comparing && (pos..end).contains(&source.checkpoint) {
                                    // The byte comparison succeeds; only PG's decoder sees the damage.
                                    out[(source.checkpoint - pos) as usize + 4] ^= 1;
                                    injected = true;
                                }
                                comparing &= end != snapshot.next_segno * BASE;
                            }
                            _ => panic!("unexpected mutation of a published import"),
                        }
                        Ok(reply)
                    })
                    .unwrap()
                {
                    thread::sleep(Duration::from_millis(1));
                }
            }
        });
        assert!(injected);
    }
}

#[test]
#[ignore = "requires PG19 pg_walinspect and the cutover adapter; run just recovery-test"]
fn unsupported_consumers() {
    let root = Fixture::new();
    let path = root.path();
    init_bootstrap(path, 1);
    let data = path.join("data");
    let _service = service_with_capacity(path, 8 * BASE);
    let pg = Postgres(path);
    let start = |settings: &str, error| owner_start(&pg, settings, "cutover", false, error);
    let incompatible = "incompatible configuration for external WAL storage";
    for (setting, message) in [
        ("fsync=off", incompatible),
        ("wal_level=replica", incompatible),
        ("max_wal_senders=1", "WAL streaming"),
        ("max_replication_slots=1", incompatible),
        ("max_prepared_transactions=1", incompatible),
        ("archive_mode=on", "WAL archival cannot be enabled"),
        ("summarize_wal=on", "WAL cannot be summarized"),
        (
            "sync_replication_slots=on",
            "replication slot synchronization",
        ),
    ] {
        start(&format!("pg_wspd.bootstrap=on -c {setting}"), Some(message));
        assert!(!data.join(Binding::GUARD).exists());
    }
    start("pg_wspd.bootstrap=on", None);
    run(pg.psql().args([
        "-c",
        "CREATE EXTENSION pg_walinspect; CREATE TABLE probe(i int PRIMARY KEY)",
    ]));
    for (sql, expected) in [
        (
            "SELECT * FROM pg_get_wal_record_info((pg_control_checkpoint()).checkpoint_lsn)",
            "local WAL segment access is not supported with external WAL storage",
        ),
        (
            "BEGIN; INSERT INTO probe VALUES (1); PREPARE TRANSACTION 'blocked'",
            "prepared transactions are disabled",
        ),
        ("REPACK (CONCURRENTLY) probe", "requires \"wal_level\""),
        (
            "SELECT pg_backup_start('blocked', true)",
            "WAL level not sufficient",
        ),
        (
            "SELECT pg_create_physical_replication_slot('blocked')",
            "max_replication_slots",
        ),
        (
            "SELECT pg_create_logical_replication_slot('blocked', 'pgoutput')",
            "max_replication_slots",
        ),
    ] {
        let output = pg.psql().args(["-c", sql]).output().unwrap();
        let error = String::from_utf8_lossy(&output.stderr);
        assert!(
            !output.status.success() && error.contains(expected),
            "{sql}: {error}"
        );
    }
    assert_eq!(
        run(pg
            .psql()
            .args(["-c", "SELECT count(*) FROM pg_ls_waldir()"])),
        "0"
    );
    run(pg.psql().args(["-c", "INSERT INTO probe VALUES (1)"]));
    run(pg.ctl().args(["-m", "fast", "stop"]));
    let bound = Binding::load_import(&data).unwrap().unwrap();
    for name in ["000000010000000000000001.partial", "xlogtemp.123"] {
        let unexpected = data.join("pg_wal").join(name);
        fs::write(&unexpected, b"unexplained").unwrap();
        start("pg_wspd.bootstrap=on", Some("unexpected local WAL file"));
        assert_eq!(fs::read(&unexpected).unwrap(), b"unexplained");
        fs::remove_file(unexpected).unwrap();
        assert_eq!(Binding::load_import(&data).unwrap(), Some(bound));
    }
}

#[test]
#[ignore = "requires the PG19 cutover adapter; run just recovery-test"]
fn postmaster_cutover() {
    let root = Fixture::new();
    let path = root.path();
    init_bootstrap(path, 1);
    let data = path.join("data");
    let service = service_with_capacity(path, 8 * BASE);
    let pg = Postgres(path);
    let sql = |statement| run(pg.psql().args(["-c", statement]));
    let binding = || Binding::load_import(&data).unwrap().unwrap();
    let start = |bootstrap, error| owner_start(&pg, bootstrap, "cutover", false, error);
    start("pg_wspd.bootstrap=on", None);
    let first = binding();
    assert_eq!(first.phase(&data).unwrap(), Conversion::Active);
    assert!(first.retired(&data).unwrap());
    assert!(path.join("target/external.active").is_file());
    assert!(!path.join("target/external.verified").exists());
    sql("CREATE TABLE proof (i int PRIMARY KEY)");
    sql("SELECT pg_switch_wal()");
    sql("CHECKPOINT");
    assert!(
        !path
            .join("target/images/pg_wal")
            .join(name(first.start_lsn))
            .exists()
    );
    sql("INSERT INTO proof VALUES (1)");
    run(pg.ctl().args(["-m", "immediate", "stop"]));
    Binding::require_empty(&data).unwrap();
    let unexpected = data.join("pg_wal").join(name(first.start_lsn));
    fs::write(&unexpected, b"not a bootstrap source").unwrap();
    start("pg_wspd.bootstrap=on", Some("unexpected local WAL file"));
    assert_eq!(fs::read(&unexpected).unwrap(), b"not a bootstrap source");
    fs::remove_file(unexpected).unwrap();
    start("pg_wspd.bootstrap=off", None);
    assert_eq!(binding().identity.generation, first.identity.generation + 1);
    assert_eq!(sql("SELECT i FROM proof"), "1");
    sql("INSERT INTO proof VALUES (2)");
    let before_reset = binding();
    crash_session(&pg, pg.interactive());
    assert_eq!(
        binding().identity.generation,
        before_reset.identity.generation + 1
    );
    assert_eq!(sql("SELECT i FROM proof ORDER BY i"), "1\n2");
    Binding::require_empty(&data).unwrap();
    run(pg.ctl().args(["-m", "fast", "stop"]));
    service.crash();
    let _replacement = service_with_capacity(path, 8 * BASE);
    start("wal_storage_provider=native", Some("cannot use native WAL"));
    let active = path.join("target/external.active");
    fs::rename(&active, path.join("missing")).unwrap();
    start(
        "pg_wspd.bootstrap=on",
        Some("missing service WAL verification receipt"),
    );
    fs::rename(path.join("missing"), active).unwrap();
    start("pg_wspd.bootstrap=on", None);
    assert_eq!(binding().identity.store_id, first.identity.store_id);
    assert_eq!(sql("SELECT i FROM proof ORDER BY i"), "1\n2");
    run(pg.ctl().args(["-m", "smart", "stop"]));
    Binding::require_empty(&data).unwrap();
}

#[test]
#[ignore = "requires the PG19 cutover adapter; run just recovery-test"]
fn interrupted_cutover() {
    let root = Fixture::new();
    let path = root.path();
    init_bootstrap(path, 1);
    let data = path.join("data");
    let wal = data.join("pg_wal");
    let unused = wal.join(name(128 * BASE));
    fs::File::create_new(&unused)
        .unwrap()
        .set_len(BASE)
        .unwrap();
    let pg = Postgres(path);
    let first = service_with_capacity(path, 8 * BASE);
    let enabled = "pg_wspd.bootstrap=on";
    import_attempt(&pg, enabled, "verified external WAL generation 1;");
    let binding = || Binding::load_import(&data).unwrap().unwrap();
    let original = binding();
    let manifest = path.join("target/images/segments");
    let imported = fs::read(&manifest).unwrap();
    owner_start(
        &pg,
        enabled,
        "cutover",
        true,
        Some("test interruption after native WAL unlink"),
    );
    assert_eq!(binding().phase(&data).unwrap(), Conversion::Retiring);
    assert!(!wal.join(name(original.start_lsn)).exists());
    assert!(unused.exists());
    assert!(!binding().retired(&data).unwrap());
    first.crash();

    let _replacement = service_with_capacity(path, 8 * BASE);
    let retry = |error| owner_start(&pg, "pg_wspd.bootstrap=off", "cutover", false, error);
    let held = path.join("held");
    let file = fs::OpenOptions::new().write(true).open(&unused).unwrap();
    file.write_all_at(b"x", 128).unwrap();
    retry(Some("retirement inventory changed"));
    assert!(unused.exists());
    file.write_all_at(&[0], 128).unwrap();
    drop(file);
    fs::rename(&unused, &held).unwrap();
    fs::copy(&held, &unused).unwrap();
    retry(Some("retirement inventory changed"));
    assert!(unused.exists());
    fs::rename(&held, &unused).unwrap();
    let blocker = data.join(Binding::GUARD).with_added_extension("next");
    fs::create_dir(&blocker).unwrap();
    retry(Some("pg_wspd external WAL import:"));
    fs::remove_dir(blocker).unwrap();
    Binding::require_empty(&data).unwrap();
    assert_eq!(binding().phase(&data).unwrap(), Conversion::Retiring);
    assert!(binding().retired(&data).unwrap());
    assert!(path.join("target/external.active").is_file());
    assert_eq!(fs::read(&manifest).unwrap(), imported);
    fs::rename(data.join(Binding::RETIRED), &held).unwrap();
    retry(Some("service activation without local WAL retirement"));
    fs::rename(&held, data.join(Binding::RETIRED)).unwrap();
    retry(None);
    assert_eq!(binding().phase(&data).unwrap(), Conversion::Active);
    assert_eq!(binding().identity.store_id, original.identity.store_id);
    run(pg.psql().args(["-c", "CREATE TABLE after_cutover (i int)"]));
    run(pg.ctl().args(["-m", "fast", "stop"]));
    Binding::require_empty(&data).unwrap();
}

fn fixture(test: &str, case: &str, capacity: u64) {
    let root = Fixture::new();
    fs::create_dir(root.path().join("target")).unwrap();
    let service = service_with_capacity(root.path(), capacity);
    let mut child = Command::new(env::current_exe().unwrap())
        .args(["--ignored", "--exact", test])
        .env(CHILD_CASE, case)
        .current_dir(root.path())
        .spawn()
        .unwrap();
    if case == "service-loss" {
        let deadline = Instant::now() + Duration::from_secs(20);
        while !root.path().join("attached").exists() {
            assert!(child.try_wait().unwrap().is_none());
            assert!(Instant::now() < deadline, "backend did not attach");
            thread::sleep(Duration::from_millis(5));
        }
        service.crash();
        fs::write(root.path().join("crashed"), "").unwrap();
    }
    let status = child.wait().unwrap();
    assert!(status.success(), "failed external WAL case: {case}");
    assert!(
        root.path().join("handoff").is_file(),
        "case did not run: {case}"
    );
}

#[test]
#[ignore = "requires the recovery-only PG19 adapter; run just recovery-test"]
fn postgres_redo() {
    if let Ok(case) = env::var(CHILD_CASE) {
        return exercise(&case, false);
    }
    for case in [
        "clean",
        "complete",
        "header",
        "split-header",
        "payload",
        "continuation",
        "multi-segment",
        "switch",
        "switch-exact",
        "bad-padding",
        "bad-switch",
        "corrupt",
        "clean-extra",
        "gap",
        "io-error",
    ] {
        fixture("external::recovery::postgres_redo", case, 2 * BASE);
    }
}

#[test]
#[ignore = "requires the live PG19 test adapter; run just recovery-test"]
fn postgres_live() {
    if let Ok(case) = env::var(CHILD_CASE) {
        return exercise(&case, true);
    }
    for case in [
        "clean",
        "retention",
        "continuation",
        "switch-exact",
        "payload",
        "failure",
        "capacity",
        "service-loss",
    ] {
        let capacity = match case {
            "capacity" => BASE,
            "retention" => 3 * BASE,
            _ => 8 * BASE,
        };
        fixture("external::recovery::postgres_live", case, capacity);
    }
}
