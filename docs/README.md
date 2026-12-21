# pg_wspd documentation

Start with the [design overview](design.md) for the architecture and scope.
**Normal startup, crash recovery and live writes still use native WAL.** Use the
[Rust provider](#rust-pass-through-provider) to observe writes, flushes and recovery
or [test the fork independently](architecture/postgresql-wal-api.md#testing-the-native-provider)
using its C test module. The [POSIX WAL store](#standalone-posix-wal-store)
and [shared-memory service](architecture/ipc.md) run independently.
The optional [PostgreSQL IPC probe](architecture/ipc.md#postgresql-lifecycle-probe)
checks attachment and reads service status without sending WAL. Alternatively,
[first-start staging](architecture/recovery.md#run-the-staging-prototype)
imports and verifies the initial shutdown WAL once. Only that fresh,
clean startup [reads its checkpoint and confirms its recovery end over IPC](architecture/recovery.md#fresh-checkpoint-startup).
PG19 also [decodes the staged records over IPC](architecture/recovery.md#ipc-record-validation)
at bootstrap and on restart, independently of native recovery.
The service assigns the staging store ID and fences stale postmaster
generations. No manual store ID or generation is needed for staging.

Leave `wal_storage_provider=native` (the default), including for staging.
The installed provider cannot satisfy the [external selector](architecture/recovery.md#external-admission-guard).
Selecting `pg_wspd` does not convert a cluster.

**External WAL is test-only.** The [postmaster cutover tests](architecture/recovery.md#postmaster-cutover-test)
start from disposable native `initdb` clusters. The real postmaster imports
and verifies WAL, retires local segments, activates the
[standalone service](architecture/ipc.md#external-service-protocol) and
starts PostgreSQL with external-only WAL. Run `just recovery-test` rather
than pointing the uninstalled adapter at an existing cluster.
The [import-only test](architecture/recovery.md#postmaster-import-test)
stops before deletion. The [recovery-only](architecture/recovery.md#recovery-only-ipc-test)
and [live writer](architecture/recovery.md#live-ipc-test) fixtures still
use synthetic ownership to inject specific WAL images and faults.
The `wal/v2` service and staging path still use the append-only API.
PostgreSQL decides where writing resumes and [which old segments to remove](architecture/wal-access-paths.md#checkpoints-retention-and-recycling)
after a checkpoint. See the
[cutover protocol](architecture/recovery.md#import-and-activation) and
[acceptance gates](deferred.md#required-before-enabling-the-first-external-primary).
Do not remove native WAL or use a staged target for crash recovery.

The test-only external segment store uses [alternating manifest slots](architecture/wal-storage.md#alternating-manifest-slots)
and a [reusable undo file](architecture/wal-storage.md#reusable-undo-journal).
`WSPDSEG5` batches undo preimages and requires a fresh disposable cluster
and a new empty target.
Older segment formats are rejected, not upgraded. The append and staging
formats are unchanged.

| Question | Document |
| --- | --- |
| Where does the PostgreSQL fork dispatch WAL I/O? | [PostgreSQL WAL provider API](architecture/postgresql-wal-api.md) |
| When are writes visible and commits durable? | [WAL storage and durability](architecture/wal-storage.md) |
| How do multiple clients write, flush and read WAL? | [Standalone IPC service and client](architecture/ipc.md) |
| How does a cluster start and recover without local segments? | [Bootstrap and recovery](architecture/recovery.md) |
| Which PostgreSQL consumers need to use the provider? | [WAL access paths](architecture/wal-access-paths.md) |
| How can I compare native and external WAL? | [Fixed-work WAL benchmarks](benchmarks.md) |
| Which service operations account for WAL latency? | [OpenTelemetry diagnostics](benchmarks.md#opentelemetry-diagnostics) |
| What must be checked before enabling each feature? | [Deferred work and acceptance checklist](deferred.md) |

## Standalone POSIX WAL store

Run `just storage-test` (or `cargo test --locked -p pg_wspd_storage`) with
the pinned Rust toolchain. No PostgreSQL build, pgrx setup, IPC or device
is required. The [storage crate](../crates/storage/src/lib.rs) is a library,
not a daemon. Its [tests](../crates/storage/tests/store.rs) cover both
`WalStore` (staging) and `SegmentStore` (offset writes). Separate tests
interrupt [append and resume publication](../crates/storage/src/crash_tests.rs)
and [multi-segment barriers and undo](../crates/storage/src/segments/crash_tests.rs).
Run `just storage-pg-test` with the local PG19 installation to check both
formats against `pg_waldump`.

See the [store format and durability contract](architecture/wal-storage.md#standalone-posix-store)
for the difference between accepting writes and publishing a durable prefix.
Run `just ipc-test` to exercise both protocols in separate processes without
building PostgreSQL. The [real-time deadline test](architecture/ipc.md#external-ipc-deadlines)
runs separately.

## Rust pass-through provider

From the repository root, use rustup with the [pinned toolchain](../rust-toolchain.toml),
`just`, a C toolchain, make, bison, flex, zlib headers, Perl with `IPC::Run`
and matching Clang and libclang versions. Use the fork, not stock PG19:
pgrx generates the callback types from its installed headers.

```sh
git submodule update --init postgres
cargo install cargo-pgrx --version 0.20.1 --locked --jobs 2
just init
just check
```

`just init` builds PG19 with assertions and WAL provider support, installs
it under `.pgrx/pg19` and registers its `pg_config`. The default `PGRX_HOME`
is repository-local; use a dedicated location if overriding it. Re-run
`just init` after changing PostgreSQL sources. Builds default to two jobs.

After `just init`, `just storage-pg-test` imports a real PG19 checkpoint
segment into the store, compares the raw files byte for byte and runs
`pg_waldump` directly against the store. No server is needed for this test.

`just check` runs formatting, Clippy, `just bench-test`, both storage suites, `just ipc-test`,
`just provider-test` (the fork's C provider, admission and offline guards),
`just test` (Rust provider) and `just recovery-test` (uninstalled IPC adapter).
The recovery-only cases stop after handoff. The live cases also start
backends, verify committed rows after restart and inject critical I/O failures.
`just recovery-test` builds and installs the fork's `pg_walinspect` in the
local PG19 installation to check [consumer refusals](architecture/wal-access-paths.md#unsupported-consumers).
It enables the service's test-only `fault-injection` feature for
[lost replies, interrupted recovery and joint crashes](architecture/recovery.md#external-failure-tests).
Ordinary service builds contain no crash trigger.

[GitHub Actions CI](../.github/workflows/ci.yml) runs `just init` and `just check`
on Ubuntu 24.04 for pull requests, pushes to `main` and manual runs. It runs
Rust tests serially, also lints the test-only and telemetry features, and
checks OTLP export, real-time IPC deadlines and `just bench-smoke`. The smoke
run checks routing and restart correctness, not performance thresholds.

`just test` installs the extension and uses PostgreSQL's TAP harness to
exercise late loading, shared counters, crash replay and an incomplete
cross-segment record in a disposable cluster. It also runs the
[IPC lifecycle and staging tests](../crates/io/tests/service/postgres.rs)
with separate services and private, Unix-socket-only PostgreSQL clusters.
These cover 1 and 16 MiB WAL segments, interrupted imports, invalid
checkpoints, occupied targets, service loss, copied data directories,
interrupted ownership transfers, native crash recovery and validation
after PostgreSQL has recycled the original checkpoint segment.

For a disposable cluster using this build, run `just install`, set
`shared_preload_libraries = 'pg_wspd'` in `postgresql.conf` and restart.
Do not preload the C test provider alongside it. Registration is
cluster-wide; installing the SQL extension exposes diagnostics only.
Rebuild both server and extension for the bootstrap reader and
[recovery evidence](architecture/postgresql-wal-api.md#recovery-evidence) helpers,
even when upgrading from an earlier version 3 build. Use a fresh
test cluster or recreate the SQL extension to install the new diagnostic.

```sql
CREATE EXTENSION pg_wspd;
SELECT * FROM pg_wspd_wal_stats();
SELECT * FROM pg_wspd_recovery_stats();
```

`writes` counts completed batches. `logical_bytes` counts newly written
WAL, while `physical_bytes` includes whole-page rewrites. `flushes` counts
completed barriers, not necessarily system calls; `segment_flushes` is
the subset ending on segment boundaries. Counters are shared across
processes and reset when PostgreSQL recreates shared memory. Each counter
is sampled independently, so concurrent writes can affect comparisons.

`pg_wspd_recovery_stats()` counts successful startup page reads (including
re-reads) and the subset fetched for the checkpoint. On fresh bootstrap
this includes the IPC checkpoint's final partial page. `record_end` is
the end of the last complete record. `insert_lsn` is PostgreSQL's chosen
restart position, not the current live insertion point. If a continuation
is missing, `aborted_record` and `missing_continuation` identify the
interrupted record and the page where writing resumes. Positions are
text in PostgreSQL LSN notation (cast with `::pg_lsn`), or NULL when
unavailable. These observations do not establish external durability.
