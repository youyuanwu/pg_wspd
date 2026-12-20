# pg_wspd: extension-managed WAL storage for PostgreSQL 19

**Status: experimental, native WAL remains authoritative.** The [PostgreSQL submodule](../postgres)
uses `pg-wspd-pg19`, based on `REL_19_STABLE` at `5fb01666854e`.
[Version 3](architecture/postgresql-wal-api.md#native-pass-through-api) dispatches primary
writes, flushes and startup reads through the [Rust/pgrx adapter](README.md#rust-pass-through-provider).
The [IPC service](architecture/ipc.md) owns a separate POSIX store.
[First-start staging](architecture/recovery.md#run-the-staging-prototype) supplies the
[fresh checkpoint](architecture/recovery.md#fresh-checkpoint-startup) only. [External cutover, writes and redo](architecture/recovery.md#postmaster-cutover-test) are test-only.

## Decision

**External-only WAL, not dual writes.** From the first write after
[cutover](architecture/recovery.md#import-and-activation), commits, checkpoints,
shutdown and crash redo use one service-owned stream. No local segment
cache, fallback, or promotion of a stale staging snapshot. `pg_control`
and relation storage stay local. Native clusters need no service.

Follow [pg_spd](https://github.com/youyuanwu/pg_spd)'s split: a versioned
fork API, Rust/pgrx adapter and separate Rust service on the same host.
Launch the service independently. [Managed supervision](architecture/ipc.md#managed-service-lifecycle)
is a separate proposal, not a prerequisite or part of this WAL patch.

## Initial scope

The first external primary is fresh, disposable and single-timeline.
Use native `initdb`, an empty target and explicit first-start
authorization. [External mode](architecture/recovery.md#external-activation-design)
requires the disposable test adapter. The installed `pg_wspd.bootstrap=on` only stages WAL.

### External-only lifecycle

1. **Bind.** Verify and import native shutdown WAL once. Persist the binding
   and retire local segments before admitting any external writer.
2. **Recover.** Fence the old owner and pin the durable segment images.
   PostgreSQL [reads and replays](architecture/recovery.md#from-native-initialization-to-external-writes)
   them, chooses the insertion point and calls `resume` to acquire write access.
3. **Write.** Every WAL producer writes at segment offsets over IPC. Publish durability
   only after the service barrier. Restart repeats step 2, never step 1.
4. **Reclaim.** After a durable checkpoint, [PostgreSQL selects obsolete segments](architecture/wal-access-paths.md#checkpoints-retention-and-recycling).
   The service removes them and may reuse their storage. Replay alone never authorizes deletion.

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
default. The fork [always checks for external metadata](architecture/recovery.md#external-admission-guard)
so an unsupported server refuses it instead of opening local WAL.
See [build modes and patch scope](architecture/postgresql-wal-api.md#build-modes-and-patch-scope).

## Architecture

```text
  Primary writer, startup/redo, checkpoints and shutdown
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
                                      segment reads, offset writes,
                                      ordered durability barriers
                                               |
                                      private POSIX store first
```

PostgreSQL owns WAL format, record validity, end-of-WAL detection, insertion,
group commit and redo. The service implements [fixed-size segment I/O](architecture/wal-storage.md#external-segment-semantics),
integrity and durability. It neither parses records nor enforces an append cursor.

- The [external provider contract](architecture/postgresql-wal-api.md#initial-provider-contract)
  requires `start`, `write`, `flush`, `read`, `resume` and `remove`.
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
byte ranges. Neither file length nor the last flush LSN defines the end of WAL.

| Resource | Owner in external mode |
| --- | --- |
| Active, completed and historical WAL segments | Service. Preserve offset writes, initialized zeros, integrity and durable versions across restart. |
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
   compare the recovered segment images with the last published versions.
3. **External primary.** Deliver [recovery and writing together](deferred.md#required-before-enabling-the-first-external-primary).
   Exercise concurrent commits, WAL buffer eviction, segment removal,
   `pg_switch_wal()`, checkpoints, clean restart and crash redo with no
   local WAL segments. Record successful synchronous commits outside the
   cluster and verify every one after killing PostgreSQL, the service or
   both. Inject lost replies, missing segments and wrong-store startup.
   Require bounded failure, no fallback and no missing acknowledged commit.
   **Stop here for initial functional scope.** Keep production activation disabled
   until the entire path passes, not just individual callbacks.
4. **Performance.** Compare latency, throughput, WAL lock waits, IPC,
   flush and recovery costs at equal durability before pipelining or SPDK.
   Process-kill tests alone do not establish power-loss durability.

After the baseline, extend retention to pinned online readers and multiple timelines.
Build streaming and timeline transitions before promotion, and export
and restore before PITR. Enable each consumer independently only when its
[deferred acceptance checks](deferred.md) pass; do not make the initial
provider depend on the complete feature set.
