use std::{
    fs,
    io::{BufRead, BufReader, Write},
    path::Path,
    process::{Child, Command, Stdio},
    time::{Duration, Instant},
};

use super::{Fixture, START, Service};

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
        let log = self.0.join("postgres.log");
        let offset = fs::metadata(&log).map_or(0, |m| m.len() as usize);
        let result = self
            .ctl()
            .arg("-l")
            .arg(&log)
            .arg("-o")
            .arg(format!("-c pg_wspd.generation={generation}"))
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

    // Force a shared-memory reset without restarting the postmaster.
    let mut victim = pg.session(&expected);
    writeln!(victim.stdin.as_mut().unwrap(), "SELECT pg_backend_pid();").unwrap();
    let mut pid = String::new();
    BufReader::new(victim.stdout.as_mut().unwrap())
        .read_line(&mut pid)
        .unwrap();
    let pid: i32 = pid.trim().parse().unwrap();
    assert!(pid > 1);
    let log = path.join("postgres.log");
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
