use std::{
    collections::BTreeMap,
    env, fs,
    path::{Path, PathBuf},
    process::Command,
    time::{Instant, SystemTime, UNIX_EPOCH},
};

use clap::{Parser, ValueEnum};
use serde::Serialize;
use serde_json::json;

mod fixture;
mod process;
mod results;

use fixture::Fixture;
use process::{COMMAND_TIMEOUT, Processes};
use results::{Counters, Cpu, Latency, Wal};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

const ENDURANCE_INSERTS: usize = 100_000;

#[derive(Parser)]
#[command(about = "Compare PG19 WAL providers on fresh, disk-backed clusters")]
struct Args {
    #[arg(value_enum)]
    profile: Profile,
    #[arg(long)]
    pg_bin: PathBuf,
    #[arg(long, default_value = "target/wal-bench")]
    root: PathBuf,
    /// Group only: delay before collecting more commits, in microseconds (default 0).
    #[arg(long, value_parser = clap::value_parser!(u32).range(0..=100000))]
    commit_delay_us: Option<u32>,
    /// Group only: minimum other active transactions required for the delay (default 0).
    #[arg(long, value_parser = clap::value_parser!(u32).range(0..=1000))]
    commit_siblings: Option<u32>,
    /// Group only: sample pgbench backends with pg_stat_activity.
    #[arg(long)]
    sample_waits: bool,
}

#[derive(Clone, Copy, PartialEq, ValueEnum, Serialize)]
#[serde(rename_all = "lowercase")]
enum Profile {
    Smoke,
    Compare,
    /// One release POSIX insert case. Only this profile forwards OTLP settings.
    Diagnose,
    /// Release POSIX inserts with 1, 2 and 4 clients.
    Group,
    /// Sustain one POSIX insert client at the 100 us commit-delay failure setting.
    Endurance,
}

#[derive(Clone, Copy, Serialize)]
struct Group {
    commit_delay_us: u32,
    commit_siblings: u32,
    sample_waits: bool,
}

#[derive(Clone, Copy, PartialEq, Serialize)]
#[serde(rename_all = "kebab-case")]
enum Mode {
    Native,
    NativeAdapter,
    PosixService,
}

#[derive(Clone, Copy, Serialize)]
#[serde(rename_all = "lowercase")]
enum Workload {
    Insert,
    Update,
}

#[derive(Clone, Copy, Serialize)]
struct Case {
    mode: Mode,
    workload: Workload,
    clients: usize,
    repetition: usize,
    transactions: usize,
    warmup: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    group: Option<Group>,
}

impl Case {
    fn prepare(self, f: &Fixture) -> Result<()> {
        match self.workload {
            Workload::Insert => {
                f.sql("CREATE TABLE inserts (client int NOT NULL, seq int NOT NULL)")?;
                fs::write(
                    f.dir.join("insert.sql"),
                    "\\set seq :seq + 1\nINSERT INTO inserts VALUES (:client_id, :seq);\n",
                )?;
            }
            Workload::Update => {
                f.pgbench(&["-i", "-s", "1", "-q"], "init.out", COMMAND_TIMEOUT)?;
            }
        }
        Ok(())
    }

    fn run(self, f: &Fixture, warmup: bool) -> Result<f64> {
        let (count, seed, out) = if warmup {
            (self.warmup, "--random-seed=41", "warmup.out")
        } else {
            (self.transactions, "--random-seed=42", "measured.out")
        };
        let clients = self.clients.to_string();
        let per_client = (count / self.clients).to_string();
        let mut args = vec![
            "-n",
            "-M",
            "prepared",
            "-j",
            "1",
            "-c",
            &clients,
            "-t",
            &per_client,
            seed,
        ];
        if !warmup {
            args.extend(["-l", "--log-prefix=transactions"]);
        }
        let seq = format!(
            "seq={}",
            if warmup {
                0
            } else {
                self.warmup / self.clients
            }
        );
        match self.workload {
            Workload::Insert => args.extend(["-D", &seq, "-f", "insert.sql"]),
            Workload::Update => args.push("-N"),
        }
        let timeout = if count == ENDURANCE_INSERTS {
            std::time::Duration::from_secs(1200)
        } else {
            COMMAND_TIMEOUT
        };
        results::throughput(&f.pgbench(&args, out, timeout)?, count)
    }

    fn verify(self, f: &Fixture) -> Result<String> {
        let count = self.transactions + self.warmup;
        let sql = match self.workload {
            Workload::Insert => format!(
                "SELECT count(*) = {count} AND count(DISTINCT (client, seq)) = {count}
                        AND bool_and(client BETWEEN 0 AND {} AND seq BETWEEN 1 AND {})
                 FROM inserts", self.clients - 1, count / self.clients
            ),
            Workload::Update => format!(
                "WITH changes AS (SELECT aid, sum(delta) AS balance FROM pgbench_history GROUP BY aid)
                 SELECT (SELECT count(*) FROM pgbench_history) = {count}
                        AND count(*) = 100000 AND count(a.aid) = 100000
                        AND bool_and(a.abalance = coalesce(c.balance, 0)),
                        bit_xor(hash_record_extended(row(a.aid, a.abalance), 0))
                 FROM pgbench_accounts a FULL JOIN changes c USING (aid)"
            ),
        };
        let result = f.sql(&sql)?;
        if result.split('|').next() != Some("t") {
            return Err(format!("workload verification failed: {result}").into());
        }
        Ok(result)
    }
}

#[derive(Serialize)]
struct Measurement {
    case: Case,
    tps: f64,
    latency: Latency,
    pgbench_s: f64,
    pgbench_start_unix_ns: u64,
    pgbench_end_unix_ns: u64,
    checkpoint_s: f64,
    restart_s: f64,
    postgres_cpu_s: f64,
    service_cpu_s: f64,
    wal_delta: Wal,
    before: Counters,
    after: Counters,
    verified: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    wait_samples: Option<BTreeMap<String, usize>>,
}

fn measure(
    case: Case,
    dir: &Path,
    bin: &Path,
    processes: &Processes,
    otel: &BTreeMap<String, String>,
) -> Result<Measurement> {
    let mut f = Fixture::create(dir, case, bin, processes, otel)?;
    case.prepare(&f)?;
    case.run(&f, true)?;
    // Warm catalog lookups (especially adapter_stats) before the FPI boundary.
    Counters::read(&f)?;
    f.sql("CHECKPOINT")?;
    let before = Counters::read(&f)?;
    let start_cpu = Cpu::read(&f, None)?;
    let sampler = if case.group.is_some_and(|group| group.sample_waits) {
        Some(f.sample_waits()?)
    } else {
        None
    };
    let pgbench_start_unix_ns = SystemTime::now()
        .duration_since(UNIX_EPOCH)?
        .as_nanos()
        .try_into()?;
    let start = Instant::now();
    let tps = case.run(&f, false)?;
    let pgbench_s = start.elapsed().as_secs_f64();
    let pgbench_end_unix_ns = SystemTime::now()
        .duration_since(UNIX_EPOCH)?
        .as_nanos()
        .try_into()?;
    let wait_samples = if let Some(sampler) = sampler {
        processes.wait(
            sampler,
            "wait sampler",
            &dir.join("waits.log"),
            COMMAND_TIMEOUT,
        )?;
        Some(results::wait_samples(
            &fs::read_to_string(dir.join("waits.log"))?,
            case.clients,
            pgbench_start_unix_ns / 1000,
            pgbench_end_unix_ns / 1000,
        )?)
    } else {
        None
    };
    let (postgres_cpu_s, service_cpu_s) = Cpu::read(&f, Some(&start_cpu))?.seconds(&start_cpu)?;
    let after = Counters::read(&f)?;
    let wal_delta = after.delta(&before)?;
    let checkpoint_s = f.checkpoint_seconds()?;
    let latency = results::latency(dir, case.clients, case.transactions)?;
    let verified = case.verify(&f)?;
    let restart_s = f.restart()?.as_secs_f64();
    if case.verify(&f)? != verified {
        return Err("data changed across restart".into());
    }
    f.stop()?;
    Ok(Measurement {
        case,
        tps,
        latency,
        pgbench_s,
        pgbench_start_unix_ns,
        pgbench_end_unix_ns,
        checkpoint_s,
        restart_s,
        postgres_cpu_s,
        service_cpu_s,
        wal_delta,
        before,
        after,
        verified,
        wait_samples,
    })
}

fn output(cmd: &mut Command) -> Result<String> {
    let out = cmd.output()?;
    if !out.status.success() {
        return Err(format!("{cmd:?}: {}", String::from_utf8_lossy(&out.stderr)).into());
    }
    Ok(String::from_utf8(out.stdout)?.trim().to_owned())
}

fn preflight(root: &Path) -> Result<String> {
    let stat = output(
        Command::new("stat")
            .args(["-f", "-c", "%T %a %S"])
            .arg(root),
    )?;
    let mut fields = stat.split_whitespace();
    let fs = fields.next().ok_or("unknown filesystem")?;
    let blocks: u64 = fields.next().ok_or("missing available blocks")?.parse()?;
    let size: u64 = fields.next().ok_or("missing block size")?.parse()?;
    if matches!(fs, "tmpfs" | "ramfs") || blocks * size < 1 << 30 {
        return Err(
            "WAL benchmark requires a disk-backed root with at least 1 GiB available".into(),
        );
    }
    Ok(fs.to_owned())
}

fn diagnostic_env() -> Result<BTreeMap<String, String>> {
    let mut settings = BTreeMap::new();
    for key in [
        "OTEL_EXPORTER_OTLP_ENDPOINT",
        "OTEL_SDK_DISABLED",
        "OTEL_TRACES_SAMPLER",
        "OTEL_TRACES_SAMPLER_ARG",
        "OTEL_BSP_SCHEDULE_DELAY",
        "OTEL_METRIC_EXPORT_INTERVAL",
    ] {
        if let Some(value) = env::var_os(key) {
            let value = value.into_string().map_err(|_| format!("invalid {key}"))?;
            if key == "OTEL_EXPORTER_OTLP_ENDPOINT" {
                let addr: std::net::SocketAddr = value
                    .strip_prefix("http://")
                    .ok_or("expected a loopback HTTP collector")?
                    .parse()?;
                if !addr.ip().is_loopback() {
                    return Err("diagnostics require a loopback collector".into());
                }
            }
            settings.insert(key.to_owned(), value);
        }
    }
    Ok(settings)
}

fn main() -> Result<()> {
    let args = Args::parse();
    if args.profile != Profile::Group
        && (args.sample_waits || args.commit_delay_us.is_some() || args.commit_siblings.is_some())
    {
        return Err(
            "--sample-waits, --commit-delay-us and --commit-siblings require the group profile"
                .into(),
        );
    }
    let group = match args.profile {
        Profile::Group => Some(Group {
            commit_delay_us: args.commit_delay_us.unwrap_or(0),
            commit_siblings: args.commit_siblings.unwrap_or(0),
            sample_waits: args.sample_waits,
        }),
        Profile::Endurance => Some(Group {
            commit_delay_us: 100,
            commit_siblings: 0,
            sample_waits: false,
        }),
        _ => None,
    };
    let processes = Processes::new()?;
    let bin = args.pg_bin.canonicalize()?;
    let exe = env::current_exe()?;
    let configure = output(Command::new(bin.join("pg_config")).arg("--configure"))?;
    let flags = output(Command::new(bin.join("pg_config")).arg("--cflags"))?;
    if args.profile != Profile::Smoke
        && (cfg!(debug_assertions)
            || configure.contains("--enable-cassert")
            || !flags.split_whitespace().any(|s| matches!(s, "-O2" | "-O3")))
    {
        return Err("non-smoke profiles require optimized Rust and PostgreSQL builds; run just bench-init first".into());
    }
    let (mut modes, workloads) = match args.profile {
        Profile::Smoke | Profile::Compare => (
            vec![Mode::Native, Mode::NativeAdapter, Mode::PosixService],
            [Workload::Insert, Workload::Update].as_slice(),
        ),
        Profile::Diagnose | Profile::Group | Profile::Endurance => {
            (vec![Mode::PosixService], [Workload::Insert].as_slice())
        }
    };
    let mut otel = BTreeMap::new();
    let (clients, repetitions, transactions, warmup): (&[usize], _, _, _) = match args.profile {
        Profile::Smoke => (&[1, 4], 1, 16, 4),
        Profile::Compare => (&[1, 2, 4], 3, 3072, 128),
        Profile::Diagnose => {
            otel = diagnostic_env()?;
            (&[1], 1, 3072, 128)
        }
        Profile::Group => (&[1, 2, 4], 1, 3072, 128),
        Profile::Endurance => (&[1], 1, ENDURANCE_INSERTS, 128),
    };
    fs::create_dir_all(&args.root)?;
    let root = args.root.canonicalize()?;
    for path in [&root, &exe] {
        if !path.to_str().is_some_and(|s| {
            s.bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"/-._".contains(&b))
        }) {
            return Err("use simple paths without spaces or configuration metacharacters".into());
        }
    }
    let filesystem = preflight(&root)?;
    let run = tempfile::Builder::new()
        .prefix("run-")
        .tempdir_in(root)?
        .keep();
    println!("Results: {}", run.display());
    let mut hashes = Command::new("sha256sum");
    hashes
        .arg(&exe)
        .arg(exe.with_file_name("libpg_wspd.so"))
        .arg(exe.with_file_name("pg_wspd_io"));
    for name in ["postgres", "pgbench", "initdb", "psql"] {
        hashes.arg(bin.join(name));
    }
    let mut manifest = json!({
        "service_otel": otel,
        "profile": args.profile, "transactions": transactions, "warmup": warmup,
        "clients": clients, "repetitions": repetitions, "seeds": [41,42],
        "postgres": output(Command::new(bin.join("postgres")).arg("--version"))?,
        "pgbench": output(Command::new(bin.join("pgbench")).arg("--version"))?,
        "configure": configure, "cflags": flags, "rust_debug_assertions": cfg!(debug_assertions),
        "sha256": output(&mut hashes)?, "filesystem": filesystem,
        "revision": output(Command::new("git").args(["rev-parse", "HEAD"]))?,
        "postgres_revision": output(Command::new("git").args(["-C", "postgres", "rev-parse", "HEAD"]))?,
        "worktree": output(Command::new("git").args(["status", "--short"]))?,
        "kernel": output(Command::new("uname").arg("-srmo"))?,
        "cpus": output(Command::new("lscpu").arg("-J"))?.parse::<serde_json::Value>()?,
        "affinity": fs::read_to_string("/proc/self/status")?.lines().find_map(|s| s.strip_prefix("Cpus_allowed_list:")),
    });
    if let Some(group) = group {
        manifest["group"] = json!(group);
    }
    fs::write(
        run.join("manifest.json"),
        serde_json::to_vec_pretty(&manifest)?,
    )?;
    let mut report = results::Report::new(&run)?;
    let mut index = 0;
    for repetition in 1..=repetitions {
        for &workload in workloads {
            for &clients in clients {
                for &mode in &modes {
                    processes.check()?;
                    preflight(&run)?;
                    index += 1;
                    let dir = run.join(format!("{index:02}"));
                    fs::create_dir(&dir)?;
                    let case = Case {
                        mode,
                        workload,
                        clients,
                        repetition,
                        transactions,
                        warmup,
                        group,
                    };
                    println!("{index:02}: {}", serde_json::to_string(&case)?);
                    fs::write(dir.join("case.json"), serde_json::to_vec_pretty(&case)?)?;
                    let measured = measure(case, &dir, &bin, &processes, &otel);
                    if let Err(e) = fixture::cleanup_ipc(&dir) {
                        eprintln!("IPC cleanup failed: {e}");
                        measured?;
                        return Err(e);
                    }
                    let m = measured?;
                    fs::write(dir.join("result.json"), serde_json::to_vec_pretty(&m)?)?;
                    for name in ["data", "ipc", "store"] {
                        let path = dir.join(name);
                        if path.try_exists()? {
                            fs::remove_dir_all(path)?;
                        }
                    }
                    report.record(index, &m)?;
                }
            }
        }
        modes.rotate_left(1);
    }
    report.finish(&run)?;
    println!(
        "Verified {index} cases; see {}",
        run.join("summary.csv").display()
    );
    Ok(())
}
