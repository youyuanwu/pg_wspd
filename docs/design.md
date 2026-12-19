# pg_wspd: extension-managed WAL storage for PostgreSQL 19

**Status: experimental, native pass-through only.** The [PostgreSQL submodule](../postgres)
uses `pg-wspd-pg19`, based on `REL_19_STABLE` at `5fb01666854e`.
[Version 3](architecture/postgresql-wal-api.md#native-pass-through-api) dispatches primary
writes, flushes and startup reads through the [Rust/pgrx adapter](README.md#rust-pass-through-provider).
PostgreSQL still uses `pg_wal`. The [standalone IPC service](architecture/ipc.md)
owns a separate POSIX store. Optional [first-start staging](architecture/recovery.md#run-the-staging-prototype)
copies and verifies bootstrap WAL once. It does not activate external storage.

## Decision

Let a preloaded extension replace PostgreSQL's local WAL segment storage
with a standalone service reached over shared-memory IPC. **The service is
the only authoritative copy of WAL in external mode.** It does not mirror
`pg_wal` or write files there on PostgreSQL's behalf. A cluster using the
default provider continues to use ordinary local WAL without a service.

Follow [pg_spd](https://github.com/youyuanwu/pg_spd)'s split: a versioned
fork API, a Rust/pgrx adapter and a separate Rust service. In proposed
[managed mode](architecture/ipc.md#managed-service-lifecycle), the postmaster
supervises the service directly. **Unexpected service exit stops the entire
PostgreSQL instance, without automatic restart.** WAL has one active ordered
stream per cluster, not per relation, database or session. Relation storage stays unchanged.

## Initial scope

**Design for all WAL access, implement one path at a time.** The target is
a WAL storage manager, not a hook on the primary's write system call.
The first external primary is fresh, disposable and single-timeline. It
retains all WAL and supports writes, checkpoints, restart and crash recovery.
Tests use the same [first-start bootstrap](architecture/recovery.md#first-start-bootstrap):
run native `initdb`, provision an empty target and start PostgreSQL with
`pg_wspd.bootstrap=on`. Disable replication, archiving,
online backup and optional online WAL readers.

### External mode admission

Require `fsync=on`, `wal_level=minimal`, `max_wal_senders=0`,
`max_replication_slots=0`, `max_prepared_transactions=0`, `archive_mode=off`,
`summarize_wal=off` and `sync_replication_slots=off`. Enforce the profile
at startup and reject incompatible reloads. `minimal` deliberately limits
WAL generation; this milestone does not demonstrate `replica` behavior.

Reject standby, archive recovery, backup restore and single-user startup
for bootstrap and bound clusters. Reject unsupported consumers before
they allocate state or access files, including slot creation, concurrent repack,
online backup and `pg_walinspect` reads. Keep a guard on generic local
WAL readers even when PostgreSQL already rejects a feature by configuration.
Apply the [binding and offline tool checks](architecture/recovery.md#binding-and-ownership)
before any mutation. Native clusters retain PostgreSQL's defaults.

### Fork isolation

Gate the provider API and dispatch behind `USE_WAL_STORAGE_MANAGER`,
disabled by default. The build options are
`--enable-wal-storage-manager` (Autoconf) and `-Dwal_storage_manager=true`
(Meson). Compiling support does not activate it: native WAL remains the
default. Before introducing external clusters, **always compile the binding
check** so an unsupported server refuses them instead of opening local WAL.
See [build modes and patch scope](architecture/postgresql-wal-api.md#build-modes-and-patch-scope).

## Architecture

```text
  Initial: primary writer, startup/redo, checkpoints
  Later:   online readers, replication, retention, archive, backup
                                |
                                v
  ---------------- PG19 WAL storage provider interface ----------------
         | native (default)                    | pg_wspd (opt-in)
         v                                     v
  local pg_wal segments                 process-local IPC clients
                                               |
                                      iceoryx2 request/reply
                                               |
                                      WAL storage service
                                      ordered writes, durable end,
                                      segment index and reads
                                               |
                                      private POSIX store first
```

PostgreSQL owns WAL format, LSN allocation, group commit, checkpoint and
redo policy, and the decision to acknowledge a transaction. The service
stores opaque WAL bytes. It does not parse transactions or decide which
records to replay. Logical decoding, custom resource managers and archive
modules do not replace the physical write and durability path.

- The [external provider contract](architecture/postgresql-wal-api.md#initial-provider-contract)
  requires `start`, `write`, `flush`, `read` and `resume`.
- [WAL storage and durability](architecture/wal-storage.md) distinguishes
  accepting bytes from making them recoverable across a crash.
- [Bootstrap and recovery](architecture/recovery.md) explains how the
  cluster binds to its store and resumes writes after redo.
- [WAL access paths](architecture/wal-access-paths.md) maps the initial
  paths and the consumers to integrate in later increments.

## Storage boundary

The provider owns **WAL segment bytes and their inventory**. PostgreSQL
decides which timeline, source and byte range a consumer may use. A segment
is addressed by store, system identifier, timeline and segment number, not
by pathname. Use the cluster's segment and WAL block sizes, and half-open
byte ranges. A file's physical length is not a write or durability position.

| Resource | Owner in external mode |
| --- | --- |
| Active, completed and historical WAL segments, including partial tails | Service. Track valid ranges, durability and segment identity across restart. |
| WAL buffers, record validation, redo, timeline selection, replication feedback and retention policy | PostgreSQL. A buffer hit need not visit storage. |
| `pg_control`, binding, timeline and backup history files, archive status, slot state and WAL summaries | PostgreSQL. Keep these local with their existing durability rules. Reconcile references to service segments on restart. |
| Archive, backup and offline tool inputs | Explicit exports or streams of pinned bytes plus required metadata. These are not an alternate live store. |

Keep names and LSN-to-segment calculations in core. Calls that merely
format a WAL filename need no IPC. Calls that infer existence, size,
completion or retention from a directory, `stat()` or an open descriptor
must use provider state. Do not intercept general PostgreSQL file I/O or
turn `pg_wal` into a virtual filesystem.

## Delivery and acceptance

1. **Fork and native provider.** Run PG19 regression and recovery tests
   with support compiled out, compiled in but inactive, and with a preloaded
   pass-through provider. Verify unchanged native sync behavior, registration
   failures and rejection of bound clusters without a matching provider.
2. **Standalone service.** Test multiple clients, partial pages, segment
   switches, flush-only requests, capacity limits and stale generations.
   Crash between data sync, manifest publication and reply. Reopen and
   compare recovered bytes with the acknowledged prefix.
3. **External primary.** Exercise concurrent commits, WAL buffer eviction,
   `pg_switch_wal()`, checkpoints, clean restart and crash redo with no
   local WAL segments. Record successful synchronous commits outside the
   cluster and verify every one after killing PostgreSQL, the service or
   both. Inject lost replies, missing segments and wrong-store startup.
   Require bounded failure, no fallback and no missing acknowledged commit.
   **Stop here for initial functional scope.** Verify the
   [first-milestone restrictions](deferred.md#required-before-enabling-the-first-external-primary)
   before enabling external mode.
4. **Performance.** Compare native, pass-through and IPC modes at equal
   durability. Measure commit latency percentiles, throughput, WAL lock
   waits, IPC bytes and requests, flush latency and recovery time before
   adding pipelining or SPDK. Process-kill tests alone do not establish
   power-loss durability.

After the baseline, add online reads and inventory before reclamation.
Build streaming and timeline transitions before promotion, and export
and restore before PITR. Enable each consumer independently only when its
[deferred acceptance checks](deferred.md) pass; do not make the initial
provider depend on the complete feature set.
