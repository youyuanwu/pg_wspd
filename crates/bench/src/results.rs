use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    io::Write,
    path::Path,
    thread,
    time::{Duration, Instant},
};

use pg_wspd_protocol::external::Snapshot;
use serde::{Deserialize, Serialize};

use crate::{Measurement, Mode, Result, fixture::Fixture};

pub struct Report {
    runs: fs::File,
    groups: BTreeMap<String, Vec<Vec<f64>>>,
    header: String,
}

impl Report {
    pub fn new(dir: &Path) -> Result<Self> {
        Ok(Self {
            runs: fs::File::create(dir.join("runs.csv"))?,
            groups: BTreeMap::new(),
            header: String::new(),
        })
    }

    pub fn record(&mut self, index: usize, m: &Measurement) -> Result<()> {
        let c = m.case;
        let key = format!(
            "{},{},{},{}",
            serde_json::to_string(&c.mode)?,
            serde_json::to_string(&c.workload)?,
            c.clients,
            c.transactions
        );
        let w = &m.wal_delta;
        let metrics = [
            ("tps", m.tps),
            ("p50_us", m.latency.p50_us as f64),
            ("p95_us", m.latency.p95_us as f64),
            ("p99_us", m.latency.p99_us as f64),
            ("pgbench_s", m.pgbench_s),
            ("checkpoint_s", m.checkpoint_s),
            ("pgbench_plus_checkpoint_s", m.pgbench_s + m.checkpoint_s),
            ("restart_s", m.restart_s),
            ("postgres_cpu_s", m.postgres_cpu_s),
            ("service_cpu_s", m.service_cpu_s),
            ("server_cpu_s", m.postgres_cpu_s + m.service_cpu_s),
            ("wal_bytes", w.bytes as f64),
            ("wal_records", w.records as f64),
            ("wal_bytes_per_tx", w.bytes as f64 / c.transactions as f64),
            (
                "wal_records_per_tx",
                w.records as f64 / c.transactions as f64,
            ),
            ("wal_fpi", w.fpi as f64),
            ("wal_buffers_full", w.buffers_full as f64),
            ("writes", w.writes as f64),
            ("write_ms", w.write_ms),
            ("fsyncs", w.fsyncs as f64),
            ("fsync_ms", w.fsync_ms),
            ("tx_per_fsync", c.transactions as f64 / w.fsyncs as f64),
        ];
        if self.groups.is_empty() {
            self.header = format!(
                "mode,workload,clients,transactions,{}",
                metrics.map(|(name, _)| name).join(",")
            );
            writeln!(self.runs, "case,repetition,{}", self.header)?;
        }
        let columns = self
            .groups
            .entry(key.clone())
            .or_insert_with(|| vec![Vec::new(); metrics.len()]);
        write!(self.runs, "{index:02},{},{key}", c.repetition)?;
        for (column, (_, value)) in columns.iter_mut().zip(metrics) {
            column.push(value);
            write!(self.runs, ",{value}")?;
        }
        writeln!(self.runs)?;
        Ok(())
    }

    pub fn finish(self, dir: &Path) -> Result<()> {
        let mut summary = fs::File::create(dir.join("summary.csv"))?;
        writeln!(summary, "repetitions,{}", self.header)?;
        for (key, columns) in self.groups {
            write!(summary, "{},{key}", columns[0].len())?;
            for mut values in columns {
                // Both profiles have odd repetition counts. Never pool raw latencies.
                values.sort_by(f64::total_cmp);
                write!(summary, ",{}", values[values.len() / 2])?;
            }
            writeln!(summary)?;
        }
        Ok(())
    }
}

pub fn throughput(output: &str, total: usize) -> Result<f64> {
    let field = |key: &str| {
        output
            .lines()
            .find_map(|line| line.strip_prefix(key))
            .ok_or_else(|| format!("missing pgbench field: {key}"))
    };
    if field("number of transactions actually processed: ")? != format!("{total}/{total}")
        || field("number of failed transactions: ")?
            .split_whitespace()
            .next()
            != Some("0")
    {
        return Err("pgbench failed or incomplete transactions".into());
    }
    let tps: f64 = field("tps = ")?
        .strip_suffix(" (without initial connection time)")
        .ok_or("unexpected pgbench TPS format")?
        .parse()?;
    if !tps.is_finite() || tps <= 0.0 {
        return Err("invalid pgbench TPS".into());
    }
    Ok(tps)
}

#[derive(Serialize)]
pub struct Latency {
    pub p50_us: u64,
    pub p95_us: u64,
    pub p99_us: u64,
}

pub fn latency(dir: &Path, clients: usize, total: usize) -> Result<Latency> {
    let mut files = Vec::new();
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        if entry
            .file_name()
            .as_encoded_bytes()
            .starts_with(b"transactions.")
        {
            files.push(entry.path());
        }
    }
    let [path] = files.as_slice() else {
        return Err("expected one raw transaction log".into());
    };
    parse_samples(&fs::read_to_string(path)?, clients, total)
}

pub fn wait_samples(
    log: &str,
    clients: usize,
    start_us: u64,
    end_us: u64,
) -> Result<BTreeMap<String, usize>> {
    let mut backends = BTreeSet::new();
    let mut samples = BTreeMap::new();
    let mut first = end_us;
    let mut last = start_us;
    for line in log.lines().filter(|line| !line.is_empty()) {
        let mut fields = line.split('|');
        let (Some(time), Some(pid), Some(class), Some(event), None) = (
            fields.next(),
            fields.next(),
            fields.next(),
            fields.next(),
            fields.next(),
        ) else {
            return Err(format!("invalid pg_stat_activity sample: {line}").into());
        };
        let time = time.parse::<u64>()?;
        // pgbench can exit before the last server process disconnects.
        if time > end_us {
            continue;
        }
        if time < last {
            return Err(format!("unexpected wait sample timestamp: {time}").into());
        }
        first = first.min(time);
        last = time;
        backends.insert(pid.parse::<u32>()?);
        let key = match (class, event) {
            ("", "") => "no_wait".to_owned(),
            ("", _) | (_, "") => return Err(format!("incomplete wait event: {line}").into()),
            _ => format!("{class}/{event}"),
        };
        *samples.entry(key).or_default() += 1;
    }
    if backends.len() != clients {
        return Err(format!("sampled {} of {clients} pgbench backends", backends.len()).into());
    }
    if last <= first || last - first < (end_us - start_us) * 9 / 10 {
        return Err("wait samples cover less than 90% of the pgbench window".into());
    }
    Ok(samples)
}

fn parse_samples(log: &str, clients: usize, total: usize) -> Result<Latency> {
    let mut seen = vec![0; clients];
    let mut samples = Vec::with_capacity(total);
    for line in log.lines() {
        let fields: Vec<_> = line.split_whitespace().collect();
        let [id, sequence, latency, "0", _, _] = fields.as_slice() else {
            return Err(format!("unexpected pgbench log row: {line}").into());
        };
        let count = seen.get_mut(id.parse::<usize>()?).ok_or("unknown client")?;
        *count += 1;
        if sequence.parse::<usize>()? != *count {
            return Err("missing or duplicate transaction sample".into());
        }
        samples.push(latency.parse::<u64>()?);
    }
    if samples.len() != total || seen.iter().any(|&n| n != total / clients) {
        return Err("incomplete pgbench log".into());
    }
    samples.sort_unstable();
    let percentile = |p: usize| samples[(p * total).div_ceil(100) - 1];
    Ok(Latency {
        p50_us: percentile(50),
        p95_us: percentile(95),
        p99_us: percentile(99),
    })
}

#[derive(Serialize, Deserialize)]
pub struct Wal {
    pub records: u64,
    pub bytes: u64,
    pub fpi: u64,
    pub buffers_full: u64,
    pub writes: u64,
    pub write_ms: f64,
    pub fsyncs: u64,
    pub fsync_ms: f64,
    pub flush_lsn: u64,
}

#[derive(Serialize)]
pub struct Counters {
    wal: Wal,
    snapshot: Option<Snapshot>,
    adapter: Option<[u64; 2]>,
}

impl Counters {
    pub fn read(f: &Fixture) -> Result<Self> {
        let wal = serde_json::from_str(&f.sql(
            "SELECT row_to_json(s) FROM (
               SELECT wal_records AS records, wal_bytes AS bytes, wal_fpi AS fpi,
                      wal_buffers_full AS buffers_full, io.*,
                      pg_current_wal_flush_lsn() - '0/0' AS flush_lsn
               FROM pg_stat_wal CROSS JOIN
                 (SELECT sum(writes) AS writes, sum(write_time) AS write_ms,
                         sum(fsyncs) AS fsyncs, sum(fsync_time) AS fsync_ms
                  FROM pg_stat_io WHERE object = 'wal') io) s",
        )?)?;
        let adapter = if f.mode == Mode::NativeAdapter {
            Some(serde_json::from_str(&f.sql(
                "SELECT json_build_array(writes, flushes) FROM adapter_stats()",
            )?)?)
        } else {
            None
        };
        Ok(Self {
            wal,
            snapshot: f.snapshot()?,
            adapter,
        })
    }

    pub fn delta(&self, before: &Self) -> Result<Wal> {
        if let (Some(a), Some(b)) = (before.snapshot, self.snapshot)
            && (b.id <= a.id || b.through <= a.through || b.through < self.wal.flush_lsn)
        {
            return Err("service did not publish measured WAL".into());
        }
        if let (Some(a), Some(b)) = (before.adapter, self.adapter)
            && (b[0] <= a[0] || b[1] <= a[1])
        {
            return Err("native adapter did not write and flush".into());
        }
        let (a, b) = (&before.wal, &self.wal);
        if b.records <= a.records
            || b.bytes <= a.bytes
            || b.flush_lsn <= a.flush_lsn
            || b.writes <= a.writes
            || b.fsyncs <= a.fsyncs
            || b.fpi < a.fpi
            || b.buffers_full < a.buffers_full
            || b.write_ms < a.write_ms
            || b.fsync_ms < a.fsync_ms
        {
            return Err("missing or regressing WAL statistics".into());
        }
        Ok(Wal {
            records: b.records - a.records,
            bytes: b.bytes - a.bytes,
            fpi: b.fpi - a.fpi,
            buffers_full: b.buffers_full - a.buffers_full,
            writes: b.writes - a.writes,
            write_ms: b.write_ms - a.write_ms,
            fsyncs: b.fsyncs - a.fsyncs,
            fsync_ms: b.fsync_ms - a.fsync_ms,
            flush_lsn: b.flush_lsn - a.flush_lsn,
        })
    }
}

// Linux /proc stat fields 14-17: self plus already reaped children.
fn ticks(pid: u32) -> Result<u64> {
    let stat = fs::read_to_string(format!("/proc/{pid}/stat"))?;
    let mut fields = stat
        .rsplit_once(')')
        .ok_or("invalid process stat")?
        .1
        .split_whitespace()
        .skip(11);
    let mut sum = 0;
    for _ in 0..4 {
        sum += fields.next().ok_or("missing CPU ticks")?.parse::<u64>()?;
    }
    Ok(sum)
}

pub struct Cpu {
    postgres: u64,
    service: u64,
    children: String,
}

impl Cpu {
    pub fn read(f: &Fixture, before: Option<&Self>) -> Result<Self> {
        let (pid, service) = f.pids();
        let list = format!("/proc/{pid}/task/{pid}/children");
        let start = Instant::now();
        // Let the postmaster reap disconnected clients so their final CPU and
        // WAL statistics are included, not lost between two /proc reads.
        while start.elapsed() < Duration::from_secs(5) {
            thread::sleep(Duration::from_millis(10));
            let children = fs::read_to_string(&list)?;
            if before.is_some_and(|cpu| cpu.children != children) {
                continue;
            }
            let mut postgres = ticks(pid)?;
            let live: Result<()> = children.split_whitespace().try_for_each(|child| {
                postgres += ticks(child.parse()?)?;
                Ok(())
            });
            if fs::read_to_string(&list)? != children {
                continue;
            }
            live?;
            let service = match service {
                Some(pid) => ticks(pid)?,
                None => 0,
            };
            return Ok(Self {
                postgres,
                service,
                children,
            });
        }
        Err("postmaster children did not return to idle set".into())
    }

    pub fn seconds(&self, before: &Self) -> Result<(f64, f64)> {
        let hz = unsafe { libc::sysconf(libc::_SC_CLK_TCK) };
        if hz <= 0 {
            return Err("invalid clock tick frequency".into());
        }
        let delta = |end: u64, start| end.checked_sub(start).ok_or("CPU counter regressed");
        Ok((
            delta(self.postgres, before.postgres)? as f64 / hz as f64,
            delta(self.service, before.service)? as f64 / hz as f64,
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wait_samples_separate_lock_and_io_and_reject_partial_windows() {
        let log = "101|42|LWLock|WALWrite\n101|43|IO|WalWrite\n\n199|42||\n199|43|Extension|Extension\n201|43||\n";
        let counts = wait_samples(log, 2, 100, 200).unwrap();
        assert_eq!(counts["LWLock/WALWrite"], 1);
        assert_eq!(counts["IO/WalWrite"], 1);
        assert_eq!(counts["no_wait"], 1);
        assert!(wait_samples(log, 3, 100, 200).is_err());
        assert!(wait_samples(log, 2, 100, 300).is_err());
        assert!(wait_samples("101|42||\npsql: error", 1, 100, 200).is_err());
    }

    #[test]
    fn rejects_partial_or_failed_work() {
        let report = "number of transactions actually processed: 4/4\n\
                      number of failed transactions: 0 (0.000%)\n\
                      tps = 123.456 (without initial connection time)";
        assert_eq!(throughput(report, 4).unwrap(), 123.456);
        assert!(throughput(report, 8).is_err());
        assert!(throughput(&report.replace(": 0 ", ": 1 "), 4).is_err());
    }

    #[test]
    fn nearest_rank_requires_complete_per_client_logs() {
        let log = "0 1 41 0 1 0\n1 1 2 0 1 1\n1 2 17 0 1 2\n0 2 7 0 1 3";
        let l = parse_samples(log, 2, 4).unwrap();
        assert_eq!((l.p50_us, l.p95_us, l.p99_us), (7, 41, 41));
        assert!(parse_samples(&log.replace("0 2 7", "0 1 7"), 2, 4).is_err());
        assert!(parse_samples(&log.replace("0 2 7", "1 3 7"), 2, 4).is_err());
        assert!(parse_samples(&log.replace("41", "failed"), 2, 4).is_err());
    }
}
