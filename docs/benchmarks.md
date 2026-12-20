# Fixed-work WAL benchmarks

The [runner](../crates/bench/src/main.rs) compares three modes on the **same
PG19 fork**, not unmodified upstream PostgreSQL:

| Mode | WAL route | Evidence |
| --- | --- | --- |
| `native` | Native, no preload | Native selector, no preload, binding or IPC directory |
| `native-adapter` | Native selector with Rust pass-through callbacks | Adapter writes and flushes advance; no service |
| `posix-service` | Test-only external adapter and standalone POSIX service | Active binding, retired native segments, empty local WAL inventory and advancing durable service snapshot |

External WAL remains **test-only**. Only the runner's fresh private clusters
and empty stores are used. The `recovery-test` library is loaded from the
build directory, never installed. The service is built without fault injection.

## Run

From the checkout root, follow the [build prerequisites](README.md#rust-pass-through-provider).
Use Linux with `/proc`, `lscpu`, GNU coreutils and a short, disk-backed
checkout path without spaces. The runner uses `target/wal-bench` by default;
pass `--root /path/to/disk` to the binary to change it. It rejects tmpfs,
ramfs and less than 1 GiB available before each case. Check the actual
backing device and write cache policy separately.

```sh
just bench-test          # parser tests; no running PostgreSQL needed
just init                # only if the development PG19 build isn't ready
just bench-smoke         # correctness only; builds the three Rust artifacts

just bench-init          # separate -O2 PG19 installation in $PGRX_HOME/bench
just bench-compare       # release Rust build, then the comparison
```

Rebuild the matching PG19 installation after updating the fork. To separate
build and execution, use `just bench-release-build` and then, for the default
repository-local installation:

```sh
target/release/pg_wspd_bench compare --pg-bin .pgrx/bench/bin --root /path/to/disk
```

| Profile | Clients | Warmup | Measured | Repetitions | Cases |
| --- | --- | ---: | ---: | ---: | ---: |
| `smoke` | 1, 4 | 4 | 16 | 1 | 12 |
| `compare` | 1, 2, 4 | 128 | 3,072 | 3 | 54 |

Counts are **total transactions**, divided evenly among clients. Smoke
numbers are not performance results. Comparison requires a release runner
and optimized, assertion-free PostgreSQL. Run on an idle host; the runner
records inherited CPU affinity but does not isolate cores or drop caches.

## Protocol

Each case starts a fresh checksummed cluster with a private Unix socket,
no TCP listener, 16 MiB WAL segments, 32 MiB shared buffers, 1 MiB WAL
buffers, `wal_level=minimal`, `wal_sync_method=fdatasync`, `fsync=on`,
`synchronous_commit=on` and `full_page_writes=on`. The service capacity
is 256 MiB. All persistent data lives under the case directory. The external
service implements its own durable publication protocol; the PostgreSQL
sync method does not replace it.

Cases run serially, rotating mode order each repetition. Each workload uses
one pgbench worker, persistent connections, prepared statements, no pgbench
vacuum during execution, seed 41 for warmup and 42 for measurement:

- **Insert:** one autocommitted row per transaction in an unindexed table.
  Verify the full set of client IDs and sequence numbers.
- **Update:** scale-1 `pgbench -N`. Check history count, reconcile every
  account balance with history and compare the account digest across restart.

The runner checkpoints after warmup, samples counters, runs the measured
work, samples counters again and separately times a final `CHECKPOINT`.
It requires zero failed transactions and one contiguous raw log per client
within the single worker log. It verifies the data including warmup before
and after a fast shutdown and restart, leaving the service up.

The runner stops on the first failure. On failure or interruption it stops
owned children and retains the case for inspection. Successful cases remove
the cluster, IPC directory and store. Each command has a timeout; unusually
slow systems may hit the five-minute pgbench limit.

## Results

Each run prints its private directory. Keep the complete directory:

- `manifest.json` records revisions, worktree status, build flags, executable
  hashes, profile, seeds, filesystem and CPU information.
- Numbered cases contain configuration, process logs, pgbench reports,
  raw `transactions.*` samples, checkpoint timing and `result.json` with
  before/after evidence and deltas.
- `runs.csv` contains one row per successful case. `summary.csv` is written
  after the matrix succeeds and reports the median of each per-run metric
  by workload, clients and mode. Percentiles are nearest-rank per run, not
  calculated from a pooled log.

TPS excludes initial connection time. Latencies are whole transactions in
microseconds, **not commit-only latency**. `pgbench_s` includes client launch
and connection overhead; `checkpoint_s` is psql statement time. Their sum
excludes intervening instrumentation. `restart_s` is postmaster launch to
ready, polled every 10 ms, not crash recovery or service restart time.

CPU seconds cover the measured pgbench invocation, including backend exit
and reaping. Linux process ticks include the postmaster, live workers,
reaped backends and, separately, all service threads. `server_cpu_s` adds
both components, excluding pgbench. Short runs may round to zero.

WAL deltas come from `pg_stat_wal` and PG19 `pg_stat_io` with WAL I/O timing
enabled. Write and fsync milliseconds are cumulative PostgreSQL-side times,
including external callback waits. `tx_per_fsync` is a ratio, not a direct
group-commit count. These counters do not isolate lock waits, IPC round
trips or device syncs. This experiment does not establish power-loss safety.
