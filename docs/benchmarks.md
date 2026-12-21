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
| `diagnose` | 1 | 128 | 3,072 | 1 | 1 (POSIX insert only) |
| [`group`](#group-commit-and-wal-lock-waits) | 1, 2, 4 | 128 | 3,072 | 1 | 3 (POSIX inserts only) |
| [`endurance`](#disk-backed-endurance) | 1 | 128 | 100,000 | 1 | 1 (POSIX inserts only) |

Counts are **total transactions**, divided evenly among clients. Smoke
numbers are not performance results. All other profiles require a release runner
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
the cluster, IPC directory and store. The measured `endurance` invocation
has a 20-minute timeout. Other pgbench invocations retain the five-minute
limit.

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

## WSPDSEG5 comparison: 2026-12-20

The **POSIX service reached 19.0-23.3% of native TPS** across the six
workload/client combinations, up from 13.0-14.7% in the
[WSPDSEG4 comparison](#wspdseg4-comparison-2026-12-20). External throughput
was **1.41-1.78 times** that run and **3.44-4.00 times** the
[original baseline](#optimized-baseline-2026-12-20). The pass-through
adapter delivered 96.6-102.4% of native TPS.

`just bench-compare` ran without telemetry from clean commit `1659225`
(`run-dUuLqn`) on the same two-vCPU ARM host and ext4 disk. The PostgreSQL
fork and tool hashes matched both earlier matrices. The runner, adapter
and service changed. All 54 cases passed with 165,888 measured transactions,
zero failures, no full WAL buffers and matching workload verification
results across all three matrices. The external cases advanced the durable
snapshot 46,043 times during measurement.

Values are medians of three runs except the observed TPS range. Latencies
are whole transactions in ms. CPU is total server CPU seconds per 3,072
measured transactions, including the service where applicable.

| Workload | Clients | Mode | TPS | TPS range | p50 | p95 | p99 | CPU s | Checkpoint ms |
| --- | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| insert | 1 | native | 903.7 | 878.7-920.7 | 1.05 | 1.30 | 2.06 | 0.40 | 25.2 |
| insert | 1 | native-adapter | 872.9 | 852.7-900.9 | 1.10 | 1.34 | 2.06 | 0.41 | 21.9 |
| insert | 1 | posix-service | 210.9 | 205.5-215.0 | 4.57 | 5.70 | 7.59 | 1.86 | 28.0 |
| insert | 2 | native | 927.8 | 924.9-954.1 | 2.09 | 2.51 | 4.05 | 0.51 | 24.0 |
| insert | 2 | native-adapter | 914.9 | 909.6-928.5 | 2.12 | 2.54 | 4.03 | 0.53 | 21.9 |
| insert | 2 | posix-service | 211.9 | 211.7-213.6 | 9.15 | 11.53 | 13.47 | 2.03 | 27.8 |
| insert | 4 | native | 1818.7 | 1792.0-1872.7 | 2.12 | 2.52 | 3.49 | 0.38 | 22.6 |
| insert | 4 | native-adapter | 1786.2 | 1773.0-1798.5 | 2.15 | 2.60 | 4.06 | 0.41 | 22.6 |
| insert | 4 | posix-service | 421.5 | 421.4-423.2 | 9.17 | 11.56 | 13.25 | 1.21 | 27.5 |
| update | 1 | native | 678.1 | 674.8-691.5 | 1.38 | 1.73 | 2.52 | 0.80 | 135.0 |
| update | 1 | native-adapter | 694.3 | 690.3-703.7 | 1.38 | 1.71 | 2.24 | 0.80 | 132.3 |
| update | 1 | posix-service | 152.9 | 152.0-154.3 | 6.16 | 8.64 | 10.98 | 2.49 | 145.1 |
| update | 2 | native | 823.8 | 802.3-827.5 | 2.29 | 2.86 | 4.64 | 0.85 | 132.6 |
| update | 2 | native-adapter | 815.6 | 809.3-828.2 | 2.33 | 2.87 | 3.95 | 0.87 | 131.5 |
| update | 2 | posix-service | 156.7 | 155.4-157.4 | 12.53 | 16.59 | 19.52 | 2.60 | 145.2 |
| update | 4 | native | 1493.7 | 1489.1-1542.4 | 2.45 | 3.02 | 4.66 | 0.76 | 134.6 |
| update | 4 | native-adapter | 1507.8 | 1491.9-1515.3 | 2.43 | 3.03 | 4.61 | 0.75 | 131.0 |
| update | 4 | posix-service | 286.8 | 284.5-288.9 | 13.90 | 17.53 | 19.67 | 1.70 | 145.8 |

### Remaining costs

- **Two clients still barely improve throughput.** Median insert latency
  doubled from 4.57 to 9.15 ms while TPS rose from 210.9 to 211.9. Both
  workloads still averaged about one transaction per PostgreSQL WAL fsync
  at two clients and two at four. This ratio alone does not establish
  `WALWriteLock` wait time or actual group sizes. The [group commit
  experiment](#group-commit-and-wal-lock-waits) varies the collection delay
  and separately samples waiting backends.
- **Flush remains the larger WAL cost.** Median per-run mean write/flush
  times were 1.19/3.46 ms for one-client inserts and 1.54/5.38 ms for
  four-client updates. The latter still needed 1,538 WAL fsyncs, the same
  median as before, while transaction p99 fell from 28.90 to 19.67 ms.
  PostgreSQL timings include IPC and do not isolate the device.
- **Clean restart** fell from 2.31-2.33 s to 142-164 ms across external
  case medians, versus 31-41 ms natively. All 18 external restarts used
  260 read batches; median pin-to-resume time fell from 2.21 s to 46 ms.
  The service stayed up. This is not crash redo.

The matrices ran separately on a shared host. Native median TPS changed
by -4.9% to +2.5% from WSPDSEG4. See the paired experiments for
[recovery batching](#batched-recovery-reads), [IPC wakeups](#targeted-ipc-wakeups),
[undo batching](#batched-undo-synchronization) and
[directory syncs](#sync-the-wal-directory-only-for-new-segments).

## Group commit and WAL lock waits

**With two or four insert clients, PostgreSQL can cover nearly twice as
many transactions per WAL flush by waiting briefly before the write.**
With one client there is nobody to join the flush, and delay hurts.
The ordinary benchmark profiles and PostgreSQL defaults are unchanged.

```sh
just bench-release-build
bench=target/release/pg_wspd_bench
for us in 0 200 200 0 0 200; do
    "$bench" group --pg-bin .pgrx/bench/bin --commit-delay-us "$us" || exit 1
done
for us in 200 0; do
    "$bench" group --pg-bin .pgrx/bench/bin --commit-delay-us "$us" --sample-waits || exit 1
done
```

`group` runs the same fixed-work POSIX inserts. `--commit-delay-us` and
`--commit-siblings` both default to zero in this profile. PostgreSQL's
normal threshold of five other active transactions would prevent delay
in this workload. The runner verifies both settings and records the group
options in the manifest and cases. Compare runs separately by setting;
do not pool sampled and unsampled measurements. See the [sibling threshold
experiment](#requiring-an-active-sibling) for conditional delay.

### Three alternating pairs without sampling

All 18 timed cases and six separate sampled cases used identical release
binaries. All 73,728 transactions and restart checks passed. The table
shows medians of three **unsampled** runs per setting. Latencies cover
whole transactions. CPU is combined server seconds per 3,072 inserts.

| Clients | Delay (us) | TPS | WAL fsyncs | Tx/fsync | p50 (ms) | p99 (ms) | CPU (s) |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 0 | 208.6 | 3,072 | 1.00 | 4.625 | 7.687 | 1.84 |
| 1 | 200 | 202.0 | 3,072 | 1.00 | 4.780 | 7.860 | 1.86 |
| 2 | 0 | 211.5 | 3,063 | 1.00 | 9.043 | 13.068 | 2.02 |
| 2 | 200 | 392.9 | 1,539 | 2.00 | 4.885 | 8.441 | 1.12 |
| 4 | 0 | 422.4 | 1,534 | 2.00 | 9.104 | 13.714 | 1.18 |
| 4 | 200 | 768.4 | 772 | 3.98 | 4.928 | 8.436 | 0.70 |

Median TPS rose **85.8% at two clients** and **81.9% at four**, but fell
**3.2% at one**. Each pair agreed on direction. At two clients the median
per-run mean WAL flush barely changed (3.49 vs 3.47 ms). The gain came
with fewer barriers, not faster individual flushes. Some runs recorded
four full-page images instead of one (327,366 vs 302,643 WAL bytes).
No run reported full WAL buffers. This tests one delay on a shared host,
not an optimal setting or a recommendation to delay every commit.

### Separate wait samples

`--sample-waits` runs a [psql observer](../crates/bench/src/waits.sql)
using `pg_stat_activity` and `\watch` at a requested 2 ms interval. It
waits for the first worker INSERT, skipping pgbench's setup connection,
and stops once the clients disconnect. `waits.log` contains Unix time
in microseconds, PID, wait class and event separated by `|`. Each
`result.json` reports counts by `class/event`, including `no_wait`.
The runner excludes observations after pgbench exits and requires all
client PIDs and a sample span covering at least 90% of the pgbench window.

Percentages below are shares of **backend observations**, not exact wait
durations or lock acquisition counts. `Extension/Extension` includes waiting
for the external service to do storage work, not just IPC transport.

| Clients | Delay (us) | LWLock/WALWrite | Extension/Extension | Timeout/CommitDelay |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 0 | 0.0% | 94.3% | 0.0% |
| 1 | 200 | 0.0% | 92.5% | 3.0% |
| 2 | 0 | 48.4% | 48.4% | 0.0% |
| 2 | 200 | 48.7% | 46.2% | 2.1% |
| 4 | 0 | 73.5% | 24.6% | 0.0% |
| 4 | 200 | 73.2% | 23.0% | 1.1% |

Without delay, 94.4% of complete two-client snapshots and 94.9% of
complete four-client snapshots showed one backend in the extension and
all others waiting on `WALWriteLock`. In [PG19's `XLogFlush`](../postgres/src/backend/access/transam/xlog.c),
the leader normally selects the insertion position before taking the lock.
A delay lets it recheck that position before writing. Followers can then
find their WAL already flushed when the lock is released. This explains
why the lock-wait **share** can stay high while throughput improves.

The observer's PostgreSQL backend counts toward server CPU; its `psql`
process does not. Sampled runs used 0.64-2.68 more server CPU seconds
than the corresponding unsampled medians. Sampled TPS differed by
-4.7% to +0.1%. These single runs are diagnostic only.

### Requiring an active sibling

**Requiring one other active transaction avoided the single-client delay
but lost most of the concurrent throughput gain.** This separate experiment
rotated three configurations through each position once: no delay (A),
unconditional 200 us (B) and 200 us with `commit_siblings=1` (C).

```sh
just bench-release-build
bench=target/release/pg_wspd_bench
for arm in A B C B C A C A B; do
    case "$arm" in
        A) delay=0;   siblings=0 ;;
        B) delay=200; siblings=0 ;;
        C) delay=200; siblings=1 ;;
    esac
    "$bench" group --pg-bin .pgrx/bench/bin --commit-delay-us "$delay" \
        --commit-siblings "$siblings" || exit 1
done
for siblings in 1 0; do
    "$bench" group --pg-bin .pgrx/bench/bin --commit-delay-us 200 \
        --commit-siblings "$siblings" --sample-waits || exit 1
done
```

Medians of three unsampled cases per row. All 27 timed and six sampled
cases used identical release binaries. All 101,376 measured transactions
and restart checks passed, with no full WAL buffers.

| Clients | Delay (us) | Siblings | TPS | WAL fsyncs | Tx/fsync | p50 (ms) | p99 (ms) | CPU (s) |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 0 | 0 | 208.2 | 3,072 | 1.00 | 4.619 | 7.826 | 1.85 |
| 1 | 200 | 0 | 195.0 | 3,072 | 1.00 | 4.942 | 8.074 | 1.86 |
| 1 | 200 | 1 | 205.3 | 3,072 | 1.00 | 4.697 | 7.890 | 1.79 |
| 2 | 0 | 0 | 210.5 | 3,065 | 1.00 | 9.210 | 13.435 | 1.96 |
| 2 | 200 | 0 | 382.5 | 1,538 | 2.00 | 5.039 | 8.421 | 1.13 |
| 2 | 200 | 1 | 212.9 | 3,021 | 1.02 | 9.253 | 13.165 | 1.93 |
| 4 | 0 | 0 | 411.5 | 1,534 | 2.00 | 9.402 | 13.986 | 1.14 |
| 4 | 200 | 0 | 739.5 | 774 | 3.97 | 5.055 | 9.687 | 0.70 |
| 4 | 200 | 1 | 494.0 | 1,220 | 2.52 | 5.391 | 13.172 | 0.96 |

At one client, the separate observer saw `Timeout/CommitDelay` in 299 of
8,006 backend observations without the threshold and zero of 7,691 with
it. At two clients, the threshold yielded just **1.2%** more TPS than no
delay, versus **81.7%** for unconditional delay. At four clients the gains
were **20.1%** and **79.7%**, respectively.

[PG19's `MinimumActiveBackends`](../postgres/src/backend/storage/ipc/procarray.c)
checks other backends for assigned transaction IDs and excludes prepared
transactions and heavyweight lock waiters. It does not count connections.
If the other client has not started its next transaction when the leader
checks, the leader skips the very wait that might have let that client join.
The flush counts are consistent with this timing effect; the samples do
not trace individual decisions. The observer also perturbs scheduling:
the sampled two-client threshold case recorded 2,764 flushes versus
3,016-3,033 without sampling. Neither setting is a general default.

### Short commit delay sweep

**100 us was the best compromise for this insert workload**, not a new
default. With `commit_siblings=0`, it came within 1% of the highest median
TPS at both two and four clients. No delay was fastest with one client.
The four-client p99 was lower at 200 us, while the two-client p99 was
lowest at 100 us.

The sweep used clean commit `17636d6` on the same two-vCPU ARM host without
wait sampling or telemetry. Each delay occupied the same average position in
three rounds. These are PostgreSQL settings, not measured sleep durations.

```sh
just bench-release-build
for us in 0 50 200 25 100  200 100 50 25 0  25 100 0 50 200; do
    target/release/pg_wspd_bench group --pg-bin .pgrx/bench/bin \
        --commit-siblings 0 --commit-delay-us "$us" || exit 1
done
```

**One attempt failed.** In round two, the single-client 100 us case
(`run-WrTkCw`) panicked on an external WAL write after 2,020 of 3,072
transactions. The runner stopped. The failed fixture was retained and
excluded, and all three client counts for that delay were rerun on fresh
clusters before continuing. The figures below describe completed runs
only; they do not establish reliability.

Offline, the seal and manifest passed CRC checks and all 2,048 blocks
matched snapshot 2,153 through `0/01760230`. `pg_waldump` from checkpoint
redo `0/0172B830` through that receipt decoded 2,020 inserts and 2,020
commits, matching the number of complete client samples. This was not a
restart or a row-by-row recovery check. The logs did not establish why
the write failed or implicate the delay setting.

The [adapter now reports callback failures](architecture/wal-storage.md#critical-sections-and-failures)
before returning control to PostgreSQL. Three fresh, unsampled repetitions
at 100 us with `commit_siblings=0` (`repro-PbWZRF`) passed 27,648 measured
inserts and nine restart checks. Only the adapter hash changed from the
failed run. A separate 150,000-insert single-client stress run on tmpfs
and 500,000 write/flush pairs against an in-process mock IPC responder
also completed. The latter two checks do not measure disk durability.
The [longer disk-backed run](#disk-backed-endurance) also completed.
The original panic remains unexplained.

The 45 completed cases (`delay-yYcnls`) used identical binaries and passed
all 138,240 transaction samples and restart checks. No case reported full
WAL buffers. Values are medians of three runs except the observed TPS
range. CPU is combined server seconds per 3,072 transactions.

| Clients | Delay (us) | TPS | TPS range | WAL fsyncs | Tx/fsync | p50 (ms) | p95 (ms) | p99 (ms) | CPU (s) |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 0 | 212.5 | 210.0-214.5 | 3,072 | 1.00 | 4.537 | 5.572 | 7.515 | 1.82 |
| 1 | 25 | 208.2 | 201.1-208.2 | 3,072 | 1.00 | 4.645 | 5.798 | 7.853 | 1.84 |
| 1 | 50 | 207.0 | 193.1-208.1 | 3,072 | 1.00 | 4.661 | 5.835 | 7.948 | 1.88 |
| 1 | 100 | 204.9 | 197.4-207.4 | 3,072 | 1.00 | 4.710 | 5.731 | 7.845 | 1.91 |
| 1 | 200 | 197.9 | 188.1-201.9 | 3,072 | 1.00 | 4.902 | 5.931 | 7.842 | 1.90 |
| 2 | 0 | 218.1 | 205.6-219.9 | 3,055 | 1.01 | 8.924 | 11.065 | 12.952 | 1.97 |
| 2 | 25 | 394.3 | 364.7-398.8 | 1,602 | 1.92 | 4.691 | 7.759 | 9.807 | 1.19 |
| 2 | 50 | 402.7 | 366.0-409.1 | 1,553 | 1.98 | 4.695 | 6.951 | 9.544 | 1.13 |
| 2 | 100 | 400.8 | 400.5-405.1 | 1,540 | 1.99 | 4.788 | 6.411 | 7.961 | 1.17 |
| 2 | 200 | 382.6 | 374.7-396.2 | 1,538 | 2.00 | 4.973 | 6.845 | 8.670 | 1.20 |
| 4 | 0 | 425.0 | 403.4-426.2 | 1,535 | 2.00 | 9.077 | 11.648 | 12.862 | 1.16 |
| 4 | 25 | 528.9 | 485.4-544.0 | 1,177 | 2.61 | 6.989 | 11.339 | 12.981 | 0.98 |
| 4 | 50 | 682.9 | 556.9-684.7 | 911 | 3.37 | 4.778 | 9.687 | 12.451 | 0.77 |
| 4 | 100 | 766.7 | 748.9-780.8 | 789 | 3.89 | 4.793 | 7.498 | 10.295 | 0.74 |
| 4 | 200 | 770.9 | 708.8-773.3 | 773 | 3.97 | 4.866 | 7.414 | 9.086 | 0.70 |

Compared with zero delay, 100 us cost **3.6%** of single-client throughput
but gained **83.7%** at two clients and **80.4%** at four. The direction
held in each round. At four clients, increasing the delay from 100 to
200 us saved just 16 more median flushes and the TPS ranges overlapped.
These measurements do not cover updates or other storage devices.

### Disk-backed endurance

To exercise the [failed sweep setting](#short-commit-delay-sweep) over a
longer lifetime, run:

```sh
just bench-release-build
target/release/pg_wspd_bench endurance --pg-bin .pgrx/bench/bin
```

This uses one persistent pgbench connection for 100,000 measured inserts
with `commit_delay=100` and `commit_siblings=0`. The warmup and checkpoint
are separate. The profile does not enable wait sampling or telemetry.
If the run fails, keep the case directory, including `postgres.log`,
`service.log`, `measured.err` and `transactions.*`. Look for the
[adapter diagnostic](architecture/wal-storage.md#critical-sections-and-failures)
and the matching PostgreSQL `PANIC` before starting another fresh fixture.

On 2026-12-21, ext4 run `run-07EOUk` completed in 506.88 s of measured
pgbench wall time at 197.3 TPS. Transaction p50/p95/p99 were
4.923/6.021/7.734 ms. The measured interval crossed a 16 MiB segment
boundary, with 100,010 WAL writes, 100,001 WAL fsyncs and 100,001 durable
snapshot advances. All 100,000 transaction samples were contiguous.
The complete set of 100,128 rows including warmup verified before and
after a 142 ms clean restart. Only the runner hash changed relative to
the shorter diagnostic reproductions. This single successful run did
not reproduce the panic and does not establish a fix or power-loss safety.

## WSPDSEG4 comparison: 2026-12-20

The **POSIX service delivered 2.23-2.55 times its original throughput**
across all six workload/client combinations. It reached **13.0-14.7% of
native TPS**, up from 5.2-6.4%. The pass-through adapter delivered
99.2-101.5% of native TPS in the new run.

Run `run-HYAyMl` used clean revision `d0a097d` with the reusable undo
file, alternating manifest slots and data sync for existing files.
`just bench-compare` ran without telemetry on the same two-vCPU ARM host
and ext4 disk as the [original baseline](#optimized-baseline-2026-12-20).
The PostgreSQL fork, adapter and PG tool hashes matched. The service and
runner changed; the workload, seeds, mode order and durability settings
did not. All 54 cases passed with 165,888 measured transactions, zero
failures, and matching verification results before and after restart.

Values are medians of three runs except the observed TPS range. Latencies
are whole transactions in ms. CPU is total server CPU seconds per 3,072
measured transactions, including the service where applicable.

| Workload | Clients | Mode | TPS | TPS range | p50 | p95 | p99 | CPU s | Checkpoint ms |
| --- | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| insert | 1 | native | 881.3 | 865.3-901.9 | 1.09 | 1.30 | 2.23 | 0.40 | 24.0 |
| insert | 1 | native-adapter | 884.9 | 815.3-893.5 | 1.09 | 1.29 | 2.21 | 0.41 | 23.1 |
| insert | 1 | posix-service | 118.6 | 117.8-119.5 | 8.61 | 9.74 | 11.80 | 2.21 | 32.6 |
| insert | 2 | native | 943.2 | 921.3-955.8 | 2.06 | 2.41 | 4.28 | 0.48 | 23.0 |
| insert | 2 | native-adapter | 943.7 | 911.3-945.0 | 2.06 | 2.39 | 3.90 | 0.51 | 24.0 |
| insert | 2 | posix-service | 122.2 | 121.8-123.0 | 16.12 | 18.23 | 20.33 | 2.28 | 33.4 |
| insert | 4 | native | 1851.4 | 1836.1-1853.8 | 2.11 | 2.46 | 3.54 | 0.36 | 24.0 |
| insert | 4 | native-adapter | 1838.8 | 1800.0-1862.1 | 2.10 | 2.53 | 3.90 | 0.37 | 24.4 |
| insert | 4 | posix-service | 247.6 | 240.0-247.6 | 16.08 | 18.25 | 20.28 | 1.29 | 31.5 |
| update | 1 | native | 713.3 | 694.1-719.3 | 1.33 | 1.63 | 2.78 | 0.77 | 134.8 |
| update | 1 | native-adapter | 707.9 | 694.4-711.8 | 1.35 | 1.63 | 2.31 | 0.76 | 134.5 |
| update | 1 | posix-service | 105.2 | 103.8-106.0 | 8.93 | 11.72 | 13.19 | 3.00 | 148.4 |
| update | 2 | native | 832.1 | 813.0-833.8 | 2.26 | 2.77 | 4.51 | 0.90 | 136.8 |
| update | 2 | native-adapter | 825.5 | 819.9-833.4 | 2.30 | 2.81 | 4.09 | 0.91 | 133.0 |
| update | 2 | posix-service | 108.5 | 106.2-108.8 | 18.19 | 21.46 | 24.62 | 3.23 | 148.4 |
| update | 4 | native | 1520.4 | 1462.7-1562.4 | 2.39 | 2.97 | 4.61 | 0.75 | 132.2 |
| update | 4 | native-adapter | 1543.3 | 1524.5-1546.5 | 2.38 | 2.97 | 4.59 | 0.78 | 132.7 |
| update | 4 | posix-service | 203.5 | 196.5-204.0 | 19.24 | 23.57 | 28.90 | 2.07 | 146.9 |

### What changed under concurrency

- **Four-client updates** improved from 79.7 to 203.5 TPS. Transaction p99
  fell from 81.13 to 28.90 ms and server CPU fell from 2.87 to 2.07 s.
  The median WAL fsync count was 1,538 in both runs. The median per-run
  mean write time fell from 12.38 to 3.14 ms and flush time from 12.55 to
  6.64 ms. The gain came with faster WAL operations, not fewer PG barriers.
- **One to two clients** still barely improved throughput while nearly
  doubling median latency. At four clients both workloads reached about
  two transactions per WAL fsync, versus about one at two clients.
  No case reported full WAL buffers. These counters do not distinguish
  lock contention from IPC or service time.
- **Clean restart** remained slow: 2.31-2.33 s externally versus 31-41 ms
  natively across case medians. Snapshot pin to resume took a median
  2.21 s across all 18 external restarts. This is not crash redo. The
  [subsequent read batching experiment](#batched-recovery-reads) targets
  this interval.

These are separate full runs, not interleaved A/B pairs. Native median TPS
changed by -2.0% to +3.1%. Use the paired experiments below for individual
changes rather than multiplying their speedups.

## Optimized baseline: 2026-12-20

The POSIX service delivered **5.2-6.4% of native throughput** across the six
workload/client combinations. The pass-through adapter delivered 96.5-100.4%.
These are ratios of median TPS on this host, not estimates for other storage.

Run `run-sQdOFb` used a clean `pg_wspd` checkout at `342606f`, PostgreSQL fork
`b94cc30` (19.0, `-O2`, no assertions), release Rust binaries and the `compare`
profile above. PostgreSQL, pgbench and the service shared two ARM Neoverse-N2
vCPUs on Linux 7.0.0-1024-azure with 7.7 GiB RAM. Data and WAL shared a 32 GiB
ext4 virtual disk. The host was not isolated. All 54 cases passed, with
165,888 measured transactions, zero failures and successful restart checks.

Each row shows medians over three fresh clusters, except the observed TPS
range. Latencies are transaction times in ms. CPU is total server CPU seconds
per 3,072 measured transactions, including the service where applicable.

| Workload | Clients | Mode | TPS | TPS range | p50 | p95 | p99 | CPU s | Checkpoint ms |
| --- | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| insert | 1 | native | 899.6 | 884.2-925.9 | 1.06 | 1.29 | 1.65 | 0.39 | 25.1 |
| insert | 1 | native-adapter | 868.0 | 756.1-926.1 | 1.10 | 1.34 | 2.21 | 0.40 | 22.5 |
| insert | 1 | posix-service | 53.3 | 52.3-55.3 | 18.24 | 21.44 | 24.60 | 3.24 | 38.2 |
| insert | 2 | native | 940.5 | 881.4-946.7 | 2.07 | 2.47 | 3.64 | 0.48 | 23.2 |
| insert | 2 | native-adapter | 939.9 | 927.8-945.9 | 2.07 | 2.42 | 4.00 | 0.49 | 22.5 |
| insert | 2 | posix-service | 54.1 | 51.4-54.3 | 36.33 | 41.57 | 44.77 | 3.38 | 38.6 |
| insert | 4 | native | 1832.1 | 1795.6-1879.6 | 2.11 | 2.57 | 3.42 | 0.36 | 23.6 |
| insert | 4 | native-adapter | 1798.9 | 1736.4-1853.5 | 2.14 | 2.59 | 4.12 | 0.36 | 21.8 |
| insert | 4 | posix-service | 105.4 | 104.0-110.0 | 37.34 | 42.65 | 45.91 | 1.91 | 42.0 |
| update | 1 | native | 691.8 | 665.3-720.5 | 1.38 | 1.69 | 2.32 | 0.78 | 135.9 |
| update | 1 | native-adapter | 694.8 | 691.9-719.5 | 1.36 | 1.67 | 2.56 | 0.78 | 135.8 |
| update | 1 | posix-service | 44.5 | 42.4-45.6 | 21.72 | 30.18 | 32.43 | 4.69 | 155.0 |
| update | 2 | native | 832.5 | 832.3-833.6 | 2.25 | 2.75 | 4.24 | 0.87 | 132.6 |
| update | 2 | native-adapter | 833.3 | 827.7-836.1 | 2.28 | 2.77 | 4.06 | 0.87 | 134.2 |
| update | 2 | posix-service | 44.5 | 44.2-46.3 | 43.73 | 57.50 | 62.89 | 4.63 | 160.7 |
| update | 4 | native | 1545.3 | 1466.2-1570.5 | 2.37 | 2.94 | 4.81 | 0.74 | 133.4 |
| update | 4 | native-adapter | 1543.2 | 1504.7-1552.3 | 2.37 | 3.01 | 4.64 | 0.75 | 132.2 |
| update | 4 | posix-service | 79.7 | 75.3-80.4 | 47.98 | 72.08 | 81.13 | 2.87 | 158.5 |

### Where the time went

- **Single-client inserts:** all modes generated 302,643 WAL bytes and made
  3,072 writes and 3,072 flushes. Median per-run mean write/flush times were
  0.012/1.020 ms natively and 6.537/12.097 ms externally. External WAL write
  and flush times summed to 99.2% of pgbench wall time (98.2% for updates).
  The counters include IPC and service work; they cannot identify which
  service operations or waits account for that time.
- **Concurrency:** going from one to two clients barely changed external
  TPS and roughly doubled p50. At four clients, both native and external
  inserts had a median 1,533 WAL fsyncs, about two transactions per fsync.
  The service still handled only 105.4 TPS versus 1,832.1 natively. No case
  reported full WAL buffers.
- **Clean restart:** median launch-to-ready times ranged from 31 to 41 ms
  for the native paths and 2.31 to 2.32 s externally. Across all 18 external
  restarts, the interval between the startup log messages for snapshot pin
  and resume was 2.205-2.217 s. This is not a measurement of crash redo.

## OpenTelemetry diagnostics

`just bench-diagnose` builds the optimized service with its optional
`telemetry` feature. It runs the single-client POSIX insert case with the
same durability settings as `compare`. Neither `smoke` nor `compare` passes
telemetry settings to its children. For a standalone `external` service,
build `cargo build --release --locked -p pg_wspd_io --features telemetry`.
Without `OTEL_EXPORTER_OTLP_ENDPOINT`, or with `OTEL_SDK_DISABLED=true`,
the service starts no SDK. The PostgreSQL adapter and wire protocol are
unchanged; the segment store only emits `tracing` spans.

After `just bench-init`, start a local OpenTelemetry Collector in a new
private output directory. The [configuration](../crates/bench/otelcol.yaml)
uses OTLP/HTTP protobuf on loopback and writes `traces.jsonl` and
`metrics.jsonl` in its working directory (tested with `otelcol` 0.167.0).
Use a fresh directory for each Collector start to avoid overwriting results.

```sh
# Terminal 1, from the repository root
config="$PWD/crates/bench/otelcol.yaml"
mkdir -p target/wal-bench
cd "$(mktemp -d target/wal-bench/otel-XXXXXXXX)" && pwd && otelcol --config "$config"
```

```sh
# Terminal 2, from the repository root
OTEL_SDK_DISABLED=true just bench-diagnose
export OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:4318
export OTEL_METRIC_EXPORT_INTERVAL=10000 OTEL_BSP_SCHEDULE_DELAY=500
OTEL_TRACES_SAMPLER=parentbased_traceidratio OTEL_TRACES_SAMPLER_ARG=0.01 just bench-diagnose
OTEL_TRACES_SAMPLER=always_on just bench-diagnose
OTEL_TRACES_SAMPLER=always_off just bench-diagnose
```

Stop the Collector after the service shuts down. The diagnostic runner
forwards only the six settings above, only to the service, and records them
in `manifest.json`. Use a numeric loopback HTTP address with a port. The
default sampler selects approximately 1% of root requests and follows the
parent decision for child spans. `always_off` keeps metrics but disables
traces. Export runs on SDK background threads, not as a durability barrier.
Check `service.log` for exporter errors; a passed workload does not prove
delivery. Bounded queues can drop spans, and crashes can lose telemetry.

- **Metrics** cover the service lifetime, including startup and restart.
  `pg_wspd.storage.requests`, `pg_wspd.storage.errors` and
  `pg_wspd.storage.duration` (histogram in seconds) are grouped only by
  `operation`. They measure decoded handler calls before the IPC reply, not
  delivery or client waiting. A read of the first unallocated segment is
  normal end-of-WAL, not a service error.
- **Traces** have a `storage.request` root and nested WAL and file operations.
  No payloads, paths, identifiers or error strings are recorded by the spans.
  Filter roots by `startTimeUnixNano` in the half-open interval
  `[pgbench_start_unix_ns, pgbench_end_unix_ns)` from `01/result.json`.
  Join child spans by trace and parent span IDs, even across export batches.
  Use integer nanoseconds. Do not add parent and child durations together.

### Single-client trace results

On the baseline host, one run per setting produced the following results
with the same telemetry-enabled service binary. All 12,288 measured transactions
passed, including verification after restart. These individual runs do
not establish a stable overhead; CPU excludes the local Collector.

| SDK / sampling | TPS | p99 ms | Server CPU s | Measured write / flush traces |
| --- | ---: | ---: | ---: | ---: |
| Disabled | 52.44 | 24.57 | 3.23 | - |
| Metrics only | 52.67 | 24.69 | 3.39 | 0 / 0 |
| 1% | 52.78 | 24.63 | 3.74 | 36 / 23 |
| 100% | 52.25 | 24.67 | 4.03 | 3,072 / 3,072 |

In the full trace, cumulative request counts matched the exported root
spans by operation. These are disjoint stages inside the measured writes
and flushes, summed across each stage and divided by 3,072 transactions:

| Stage | Calls | ms/transaction |
| --- | ---: | ---: |
| Save undo | 3,109 | 5.81 |
| Write segment block | 3,109 | 0.03 |
| Verify and sync dirty segments | 3,072 | 3.10 |
| Publish manifest | 3,072 | 6.21 |
| Clear undo | 3,072 | 2.38 |

The **21,578 nested file and directory sync spans** accounted for 17.06 ms
per transaction, or **89.1% of the 58.83 s pgbench wall time**. Directory
spans include opening the directory. These are elapsed service times, not
physical device timings. Undo publication, manifest publication and undo
cleanup together took 14.40 ms per transaction, including their syncs.

### Combining undo directory syncs

The previous `WSPDSEG2` implementation combined superseded undo unlinks
with the next undo publication when possible. This changed neither preimage
durability before overwrite nor manifest durability before acknowledgement.

Three matched `diagnose` pairs on the baseline host compared the service
at `768cbeb` with this change, alternating which ran first. Both were
release builds with telemetry compiled in and `OTEL_SDK_DISABLED=true`.
The runner, adapter and PostgreSQL binaries had identical hashes. Each
case used one client and generated 302,643 WAL bytes in 3,072 measured
inserts. All 18,432 transactions and six restart checks passed.

| Median per run | Before | After |
| --- | ---: | ---: |
| TPS | 52.98 | 60.63 |
| Transaction p50 (ms) | 18.27 | 16.12 |
| Transaction p95 (ms) | 21.43 | 19.23 |
| Transaction p99 (ms) | 24.61 | 21.47 |
| Mean WAL write (ms) | 6.52 | 6.50 |
| Mean WAL flush (ms) | 12.21 | 9.86 |
| Server CPU (s) | 3.37 | 3.22 |

Median TPS rose **14.4%** (paired gains 13.0-15.1%). Separate `strace`
runs counted successful syncs under `store/images` during the pgbench
window. Only the `undo/` directory count changed, from 6,181 to 3,109.
Total store syncs fell from 21,578 to 18,506: one fewer per transaction.
These results cover single-client inserts, not the full comparison matrix
or hardware power-loss behavior.

### Reusable undo file

Three more alternating `diagnose` pairs compared `2fd3946` (combined
directory syncs) with the [reusable journal](architecture/wal-storage.md#reusable-undo-journal).
Only the release service binary differed. The SDK was disabled. Each
single-client case used a fresh store, 128 warmup inserts and 3,072
measured inserts. Every case produced 302,643 WAL bytes and 3,072 durable
snapshot advances. All 18,432 measured transactions and restart checks passed.

| Median per run | Directory (`WSPDSEG2`) | File (`WSPDSEG3`) |
| --- | ---: | ---: |
| TPS | 60.62 | 73.73 |
| Transaction p50 (ms) | 16.13 | 12.97 |
| Transaction p95 (ms) | 19.21 | 16.05 |
| Transaction p99 (ms) | 21.50 | 17.52 |
| Mean WAL write (ms) | 6.48 | 3.68 |
| Mean WAL flush (ms) | 9.87 | 9.76 |
| Server CPU (s) | 3.34 | 2.62 |

Median throughput increased **21.6%** (paired gains 20.9-24.0%). The
improvement was primarily in writes, not manifest publication. Separate
`strace` runs counted 18,506 versus 15,397 successful store syncs during
the measured window. Both synced 3,109 undo records. The new file removed
all 3,109 undo directory syncs, 3,109 renames and 3,109 unlinks. The
3,072 manifest renames and their directory syncs remained. This is a
single-client insert comparison, not a new full-matrix baseline.

### Alternating manifest slots

Three alternating `diagnose` pairs compared `b091f2e` with
[preallocated manifest slots](architecture/wal-storage.md#alternating-manifest-slots).
Only the optimized service binary changed. The SDK was disabled. Each
fresh single-client cluster ran 128 warmup and 3,072 measured inserts,
generating 302,643 measured WAL bytes and 3,072 snapshot advances.
All 18,432 measured transactions and six restart checks passed.

| Median per run | Rename (`WSPDSEG3`) | Slots (`WSPDSEG4`) |
| --- | ---: | ---: |
| TPS | 70.81 | 97.43 |
| Transaction p50 (ms) | 14.00 | 9.81 |
| Transaction p95 (ms) | 16.18 | 12.86 |
| Transaction p99 (ms) | 18.29 | 14.06 |
| Mean WAL write (ms) | 3.93 | 3.95 |
| Mean WAL flush (ms) | 10.01 | 6.22 |
| Server CPU (s) | 3.10 | 2.50 |

Median throughput rose **37.6%** (paired gains 34.0-39.0%). Mean flush
time fell 37.8% while write time was nearly unchanged. These are paired
results for this workload, not a comparison with a different day's baseline.

Separate syscall traces showed **15,397 syncs in both cases**. Instead of
3,072 temporary-file syncs, renames and store-directory syncs, the service
issued 3,072 slot `fdatasync` calls, each followed by a publication record
`fdatasync`. Each slot was used 1,536 times. The measured window contained
no store renames. The `manifest.slot_sync` and `manifest.seal_sync` spans
inside `wal.publish_manifest` distinguish the two barriers in OTLP traces.

### Data sync for existing files

Three alternating `diagnose` pairs compared `a8a381b` with
[`fdatasync` for existing segments and allocated undo slots](architecture/wal-storage.md#crash-safe-offset-writes).
Only the release service binary differed. The SDK was disabled. Each fresh
cluster ran 128 warmup and 3,072 measured single-client inserts, producing
302,643 measured WAL bytes and 3,072 snapshot advances. All 18,432 measured
transactions and six restart checks passed.

| Median per run | Full sync | Data sync |
| --- | ---: | ---: |
| TPS | 103.66 | 123.37 |
| Transaction p50 (ms) | 9.70 | 7.63 |
| Transaction p95 (ms) | 11.82 | 9.69 |
| Transaction p99 (ms) | 13.84 | 10.81 |
| Mean WAL write (ms) | 3.63 | 2.11 |
| Mean WAL flush (ms) | 5.89 | 5.88 |
| Server CPU (s) | 2.31 | 2.12 |

Median TPS rose **19.0%** (paired gains 18.1-19.0%). Mean WAL write
time fell 42.0%; mean flush time barely changed. This comparison changed
both file types together and does not isolate their individual effects.

Separate `strace` runs confirmed the same 15,397 store syncs in the same
path order. The 3,109 undo and 3,072 segment syncs switched to `fdatasync`.
The 3,072 WAL directory `fsync` calls and 6,144 manifest slot and publication
record `fdatasync` calls were unchanged. Separate lifecycle traces confirmed
full syncs on segment creation and undo growth, including reallocation after
rollback. These checks do not establish hardware power-loss durability.

### Batched recovery reads

The original full trace (`run-H5A6vE`) showed 2,052 read requests between
pin and resume on clean restart. They spanned 2,206 ms, with only 43 ms
inside service handlers and a median 1.10 ms between request starts.
The gaps include PostgreSQL work, polling, scheduling and transport;
they are not a direct measurement of IPC alone.

The [startup adapter](architecture/ipc.md) now reads eight 8 KiB pages
and their coverage bits together. PostgreSQL still validates every page.
Scanning a 16 MiB segment takes 256 requests instead of 2,048. All three
candidate restarts logged 260 batches including decoder reads.

Three alternating `diagnose` pairs compared `d0a097d` with batching.
Only the release adapter differed; telemetry was off. All 18,432 measured
single-client inserts and six restart checks passed.

| Median per run | One page | 64 KiB batch |
| --- | ---: | ---: |
| Clean restart to ready (ms) | 2,310 | 404 |
| Restart pin to resume (ms) | 2,207 | 305 |
| Insert TPS | 122.00 | 123.32 |

Median clean restart time fell **82.5%**. This measures a fast shutdown
followed by startup with the service still running, not crash redo.
The adapter does not batch live WAL writes or change flush ordering.

### Targeted IPC wakeups

Three alternating `diagnose` pairs compared `9259153` (batched reads,
1 ms client polling and 100 us idle service sleeps) with
[request and reply notifications](architecture/ipc.md#external-ipc-wakeups).
The adapter, service and benchmark observer used the matching protocol
in each arm. PostgreSQL and its tools were identical. Telemetry was off.
All 18,432 measured single-client inserts and six restart checks passed.
Each run recorded 302,643 WAL bytes, 3,072 writes, 3,072 WAL fsyncs,
3,072 snapshot advances and 260 read batches on clean restart.

| Median per run | Polling | Notifications |
| --- | ---: | ---: |
| TPS | 118.79 | 145.57 |
| Transaction p50 (ms) | 8.63 | 6.66 |
| Transaction p95 (ms) | 9.72 | 8.23 |
| Transaction p99 (ms) | 11.80 | 10.06 |
| Mean WAL write (ms) | 2.14 | 1.23 |
| Mean WAL flush (ms) | 6.14 | 5.53 |
| Server CPU (s) | 2.22 | 2.00 |
| Clean restart to ready (ms) | 405 | 142 |
| Restart pin to resume (ms) | 303 | 49 |

Median throughput rose **22.5%** (paired gains 19.5-23.4%) and median
clean restart time fell **64.8%**. This measures the two wakeup directions
together, not isolated IPC latency. WAL timings include storage work.
The comparison does not measure crash redo or multi-client scaling.

### Batched undo synchronization

`WSPDSEG5` [batches first preimages](architecture/wal-storage.md#reusable-undo-journal)
within a write. To exercise this independently of IPC and group commit,
run the fixed-work storage test on a disk-backed filesystem:

```sh
TMPDIR="$PWD/target" cargo test --release --locked -p pg_wspd_storage \
  --test store segment_write_batches -- --exact --ignored --nocapture
```

The test publishes a 16 MiB segment, then writes 255 adjacent 64 KiB
ranges, each followed by its own durable flush. Each range touches eight
previously clean 8 KiB units. Setup and reopen are outside timing. Reopen
verifies every byte and the exact written spans. Three alternating pairs
on ext4 compared the same workload against `9930df7` and the batched store.

| Median per run | Per unit (`WSPDSEG4`) | Per batch (`WSPDSEG5`) |
| --- | ---: | ---: |
| Elapsed (s) | 3.500 | 2.232 |
| Mean write plus flush (ms) | 13.72 | 8.75 |
| Payload MiB/s | 4.55 | 7.14 |

Median elapsed time fell **36.2%**. Separate `strace` runs verified all
255 sequences per arm: undo syncs fell from 2,040 to 255 and total syncs
from 3,060 to 1,275. Each new sequence wrote eight preimages, synced the
journal, wrote eight segment blocks, then synced the segment, directory,
manifest slot and publication record in that order.

This is **not** a 36% SQL speedup. In three alternating `diagnose` pairs,
only the release service changed. All 18,432 single-client inserts and
six restart checks passed, with 3,072 WAL writes and flushes per run.
Median TPS was 149.67 versus 151.55 (paired changes -0.9% to +4.0%).
The single-row workload showed no consistent throughput improvement.

### Sync the WAL directory only for new segments

Three alternating `diagnose` pairs compared `e3bf5ad` with
[scoped directory synchronization](architecture/wal-storage.md#crash-safe-offset-writes).
Only the release service binary differed. Telemetry was off. All 18,432
measured single-client inserts and six restart checks passed. Each run
wrote 302,643 WAL bytes and advanced the snapshot 3,072 times.

| Median per run | Every barrier | New segments only |
| --- | ---: | ---: |
| TPS | 150.02 | 212.16 |
| Transaction p50 (ms) | 6.47 | 4.53 |
| Transaction p95 (ms) | 7.80 | 5.87 |
| Transaction p99 (ms) | 9.83 | 7.63 |
| Mean WAL write (ms) | 1.19 | 1.19 |
| Mean WAL flush (ms) | 5.37 | 3.42 |
| Server CPU (s) | 1.96 | 1.81 |

Median throughput rose **41.4%** (paired gains 38.8-47.5%). Mean WAL
flush time fell **36.3%**. This measures the whole change on this ext4
host, not the duration of an isolated directory `fsync`.

Separate syscall traces showed 15,360 versus 12,288 store syncs in the
measured window. Removing exactly 3,072 `pg_wal` directory syncs from
the control left identical ordered syncs of the undo file, WAL segment,
manifest slot and publication record. Both traces showed the initial
segment and its directory synced before the slot and publication record.
The measured inserts stayed within that segment. Segment creation,
retirement and recovery still require directory durability.
