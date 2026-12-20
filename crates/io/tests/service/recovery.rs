//! A standalone coordinator seeds the service from a stopped disposable
//! cluster. Only PostgreSQL's startup process receives the next ticket.

use std::{io::Write, os::unix::fs::FileExt};

use super::super::postgres::{Postgres, run};
use super::*;

const CHILD_CASE: &str = "PG_WSPD_TEST_REDO_CASE";

#[path = "live.rs"]
mod live;

fn lsn(pos: u64) -> String {
    format!("{:X}/{:08X}", pos >> 32, pos as u32)
}

fn name(pos: u64) -> String {
    format!(
        "00000001{:08X}{:08X}",
        pos >> 32,
        (pos as u32) / ID.segment_size
    )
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
            "switch" | "switch-exact" | "bad-padding" => {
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
    let pos = |key| {
        let (hi, lo) = field(key).split_once('/').unwrap();
        (u64::from_str_radix(hi, 16).unwrap() << 32) + u64::from_str_radix(lo, 16).unwrap()
    };
    let checkpoint = pos("Latest checkpoint location:");
    let redo = pos("Latest checkpoint's REDO location:");
    let first = redo / BASE * BASE;
    if end == 0 {
        assert_eq!(checkpoint, redo);
        let file = fs::read(wal.join(name(checkpoint))).unwrap();
        let offset = (checkpoint % BASE) as usize;
        let len = u32::from_ne_bytes(file[offset..offset + 4].try_into().unwrap());
        end = checkpoint + u64::from(len).next_multiple_of(8);
        let boundary = checkpoint.next_multiple_of(8192);
        if end > boundary {
            end += if boundary.is_multiple_of(BASE) {
                40
            } else {
                24
            };
        }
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
        // Damage the published file after snapshot verification so a page
        // request fails inside the service, not in the PG record decoder.
        fs::OpenOptions::new()
            .write(true)
            .open(root.join("target/images/pg_wal").join(name(first)))
            .unwrap()
            .write_all_at(b"bad!", 0)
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
            log.contains("pg_wspd external WAL read")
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
        "corrupt" => Some("not an incomplete tail"),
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

fn external_start(pg: &Postgres<'_>, live_method: Option<&str>) -> std::process::Output {
    let library = Path::new(env!("CARGO_BIN_EXE_pg_wspd_io")).with_file_name("libpg_wspd.so");
    let mut options = format!(
        "-c shared_preload_libraries={} -c wal_storage_provider=pg_wspd -c pg_wspd.ipc_directory={}",
        library.display(),
        pg.0.join("ipc").display()
    );
    let mut cmd = pg.ctl();
    cmd.env("PG_WSPD_TEST_HANDOFF", pg.0.join("handoff"))
        .env_remove("PG_WSPD_TEST_LIVE");
    if let Some(method) = live_method {
        cmd.env("PG_WSPD_TEST_LIVE", "1");
        options.push_str(&format!(" -c wal_sync_method={method}"));
    }
    cmd.args(["-l", "postgres.log", "-o", &options, "start"])
        .output()
        .unwrap()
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
