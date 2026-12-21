use std::{
    collections::BTreeMap,
    fs, io,
    os::unix::fs::DirBuilderExt,
    path::{Path, PathBuf},
    process::Command,
    time::{Duration, Instant},
};

use pg_wspd_protocol::{
    Identity,
    external::{Binding, Client, Conversion, Snapshot, wait},
};

use crate::{
    Case, Mode, Result,
    process::{Processes, Running},
};

pub fn cleanup_ipc(dir: &Path) -> Result<()> {
    use iceoryx2::prelude::{CallbackProgression, Node, NodeState, ipc};

    let ipc = dir.join("ipc");
    if !ipc.try_exists()? {
        return Ok(());
    }
    let config = pg_wspd_protocol::endpoint_config(&ipc)?;
    let mut cleanup = Ok(());
    Node::<ipc::Service>::list(&config, |node| {
        cleanup = match node {
            NodeState::Dead(view) => view
                .try_remove_stale_resources()
                .map(|_| ())
                .map_err(|e| e.to_string()),
            _ => Err("IPC domain still in use".to_owned()),
        };
        if cleanup.is_err() {
            CallbackProgression::Stop
        } else {
            CallbackProgression::Continue
        }
    })?;
    cleanup?;
    // All children and observers have exited; this case owns the private domain.
    unsafe { iceoryx2::testing::remove_global_mgmt_segment::<ipc::Service>(&config) }?;
    Ok(())
}

const SETTINGS: &str = "\
listen_addresses = ''
port = 5432
max_connections = 16
shared_buffers = '32MB'
wal_buffers = '1MB'
max_wal_senders = 0
max_replication_slots = 0
wal_level = minimal
fsync = on
synchronous_commit = on
full_page_writes = on
wal_sync_method = fdatasync
track_wal_io_timing = on
checkpoint_timeout = '15min'
max_wal_size = '128MB'
min_wal_size = '32MB'
autovacuum = off
max_parallel_workers_per_gather = 0
restart_after_crash = off
";

pub struct Fixture<'a> {
    pub dir: &'a Path,
    pub mode: Mode,
    bin: &'a Path,
    library: PathBuf,
    processes: &'a Processes,
    // Drop PostgreSQL first if any step fails.
    postgres: Option<Running>,
    service: Option<Running>,
}

impl<'a> Fixture<'a> {
    pub fn create(
        dir: &'a Path,
        case: Case,
        bin: &'a Path,
        processes: &'a Processes,
        otel: &BTreeMap<String, String>,
    ) -> Result<Self> {
        let mode = case.mode;
        let library = std::env::current_exe()?.with_file_name("libpg_wspd.so");
        let mut f = Self {
            dir,
            mode,
            bin,
            library,
            processes,
            postgres: None,
            service: None,
        };
        let mut init = f.command("initdb");
        init.args([
            "-D",
            "data",
            "--no-locale",
            "--data-checksums",
            "--wal-segsize=16",
            "-U",
            "postgres",
            "--auth=trust",
        ]);
        processes.run(&mut init, &dir.join("initdb.out"))?;
        let mut config = format!("{SETTINGS}unix_socket_directories = '{}'\n", dir.display());
        if let Some(group) = case.group {
            config.push_str(&format!(
                "commit_delay = {}\ncommit_siblings = {}\n",
                group.commit_delay_us, group.commit_siblings
            ));
        }
        if mode != Mode::Native {
            config.push_str(&format!(
                "shared_preload_libraries = '{}'\n",
                f.library.display()
            ));
        }
        if mode == Mode::PosixService {
            let ipc = dir.join("ipc");
            fs::DirBuilder::new().mode(0o700).create(&ipc)?;
            fs::create_dir(dir.join("store"))?;
            config.push_str(&format!(
                "wal_storage_provider = pg_wspd\npg_wspd.bootstrap = on\npg_wspd.ipc_directory = '{}'\n",
                ipc.display()
            ));
            let mut cmd = f.command("pg_wspd_io");
            cmd.envs(otel)
                .args(["external", "store", "--ipc-dir"])
                .arg(&ipc)
                .args(["--capacity-bytes", "268435456"]);
            let mut service = processes.start(&mut cmd, &dir.join("service.log"), false)?;
            // A mismatched server pin is rejected before sending a request.
            service.ready(processes, || {
                match Client::connect(&ipc, Identity::default(), 0, wait) {
                    Err(e) if e.to_string() == "WAL storage owner changed" => Ok(true),
                    Err(e)
                        if matches!(
                            e.kind(),
                            io::ErrorKind::ConnectionRefused | io::ErrorKind::NotConnected
                        ) =>
                    {
                        Ok(false)
                    }
                    Err(e) => Err(e.into()),
                    Ok(_) => Err("unexpected zero server pin".into()),
                }
            })?;
            f.service = Some(service);
        }
        fs::write(dir.join("postgresql.conf"), &config)?;
        fs::write(dir.join("data/postgresql.conf"), config)?;
        f.start()?;
        if let Some(group) = case.group {
            let settings = f.sql(
                "SELECT current_setting('commit_delay'), current_setting('commit_siblings')",
            )?;
            if settings != format!("{}|{}", group.commit_delay_us, group.commit_siblings) {
                return Err(format!("unexpected group commit settings: {settings}").into());
            }
        }
        if mode == Mode::NativeAdapter {
            f.sql(&format!(
                "CREATE FUNCTION adapter_stats() RETURNS TABLE
                 (writes bigint, logical_bytes bigint, physical_bytes bigint, flushes bigint, segment_flushes bigint)
                 AS '{}', 'pg_wspd_wal_stats_wrapper' LANGUAGE C",
                f.library.display()
            ))?;
        }
        Ok(f)
    }

    fn command(&self, name: &str) -> Command {
        let exe = if name == "pg_wspd_io" {
            self.library.with_file_name(name)
        } else {
            self.bin.join(name)
        };
        let mut cmd = Command::new(exe);
        cmd.current_dir(self.dir)
            .env_clear()
            .env("PATH", "/usr/bin:/bin")
            .env("LC_ALL", "C")
            .env("PGHOST", self.dir)
            .env("PGPORT", "5432")
            .env("PGUSER", "postgres")
            .env("PGDATABASE", "postgres");
        cmd
    }

    fn start(&mut self) -> Result<Duration> {
        let mut cmd = self.command("postgres");
        cmd.args(["-D", "data"]);
        if self.mode == Mode::PosixService {
            cmd.env("PG_WSPD_TEST_OWNER", "cutover");
        }
        let start = Instant::now();
        let mut pg = self
            .processes
            .start(&mut cmd, &self.dir.join("postgres.log"), true)?;
        let pid = pg.pid().to_string();
        pg.ready(self.processes, || {
            match fs::read_to_string(self.dir.join("data/postmaster.pid")) {
                Ok(text) => Ok(text.lines().next() == Some(&pid)
                    && text.lines().nth(7).is_some_and(|s| s.trim() == "ready")),
                Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(false),
                Err(e) => Err(e.into()),
            }
        })?;
        let elapsed = start.elapsed();
        self.postgres = Some(pg);
        let settings = self.sql(
            "SELECT current_setting('wal_storage_provider'), current_setting('shared_preload_libraries'),
                    current_setting('fsync'), current_setting('synchronous_commit'), current_setting('full_page_writes'),
                    current_setting('wal_level'), current_setting('wal_sync_method'), current_setting('data_checksums'),
                    current_setting('track_wal_io_timing')"
        )?;
        let route = match self.mode {
            Mode::Native => "native|".to_owned(),
            Mode::NativeAdapter => format!("native|{}", self.library.display()),
            Mode::PosixService => format!("pg_wspd|{}", self.library.display()),
        };
        if settings != format!("{route}|on|on|on|minimal|fdatasync|on|on") {
            return Err(format!("unexpected WAL settings: {settings}").into());
        }
        self.snapshot()?;
        Ok(elapsed)
    }

    pub fn snapshot(&self) -> Result<Option<Snapshot>> {
        let data = self.dir.join("data");
        if self.mode != Mode::PosixService {
            if data.join(Binding::LOCAL).try_exists()? || self.dir.join("ipc").try_exists()? {
                return Err("unexpected binding or IPC for native WAL".into());
            }
            return Ok(None);
        }
        let binding = Binding::load_import(&data)?.ok_or("missing external binding")?;
        if binding.phase(&data)? != Conversion::Active || !binding.retired(&data)? {
            return Err("external WAL not active".into());
        }
        Binding::require_empty(&data)?;
        let log = fs::read_to_string(self.dir.join("postgres.log"))?;
        let pin = log
            .lines()
            .rev()
            .find(|line| line.contains("pg_wspd pinned external WAL snapshot"))
            .and_then(|line| line.rsplit_once(" on server "))
            .ok_or("missing service pin")?
            .1
            .parse()?;
        let mut client = Client::connect(&self.dir.join("ipc"), binding.identity, pin, wait)?;
        Ok(Some(client.status()?))
    }

    pub fn sql(&self, query: &str) -> Result<String> {
        self.processes.run(
            self.command("psql")
                .args(["-XqAt", "-v", "ON_ERROR_STOP=1", "-c", query]),
            &self.dir.join("psql.out"),
        )
    }

    pub fn checkpoint_seconds(&self) -> Result<f64> {
        let timing = self.processes.run(
            self.command("psql").args([
                "-XqAt",
                "-v",
                "ON_ERROR_STOP=1",
                "-c",
                "\\timing on",
                "-c",
                "CHECKPOINT",
            ]),
            &self.dir.join("checkpoint.out"),
        )?;
        let ms = timing
            .strip_prefix("Time: ")
            .and_then(|s| s.split_once(" ms"))
            .ok_or("missing checkpoint timing")?
            .0
            .parse::<f64>()?;
        Ok(ms / 1000.0)
    }

    pub fn pgbench(&self, args: &[&str], name: &str, timeout: Duration) -> Result<String> {
        self.processes.run_with_timeout(
            self.command("pgbench").args(args),
            &self.dir.join(name),
            timeout,
        )
    }

    pub fn sample_waits(&self) -> Result<Running> {
        fs::write(self.dir.join("waits.sql"), include_str!("waits.sql"))?;
        self.processes.start(
            self.command("psql")
                .args(["-XqAt", "-v", "ON_ERROR_STOP=1", "-f", "waits.sql"]),
            &self.dir.join("waits.log"),
            false,
        )
    }

    pub fn pids(&self) -> (u32, Option<u32>) {
        (
            self.postgres.as_ref().unwrap().pid(),
            self.service.as_ref().map(Running::pid),
        )
    }

    pub fn restart(&mut self) -> Result<Duration> {
        self.postgres.take().unwrap().stop()?;
        self.start()
    }

    pub fn stop(mut self) -> Result<()> {
        self.postgres.take().unwrap().stop()?;
        if let Some(service) = self.service.take() {
            service.stop()?;
        }
        Ok(())
    }
}
