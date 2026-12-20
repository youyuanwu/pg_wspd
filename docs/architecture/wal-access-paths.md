# WAL access paths

## First external primary

| Access path | Provider interaction |
| --- | --- |
| Native `initdb` and first postmaster start | [Bootstrap once](recovery.md#first-start-bootstrap) with explicit authorization, before launching WAL users. |
| Startup and crash redo | `start` pins the segment images. PG determines the insertion point from `read` results; `resume` grants write ownership without changing the files. |
| Backend commit, WAL writer, buffer eviction and segment switch | [Write and flush](wal-storage.md#write-and-commit-path) through `XLogWrite()`, including flush-only requests. |
| Checkpoint and shutdown | Flush checkpoint WAL, persist `pg_control`, then [remove obsolete segments](#checkpoints-retention-and-recycling) through the provider. |

**After cutover, no server process opens a native WAL segment**, even for
read-only existence checks. Keep path formatting and LSN arithmetic in
PostgreSQL. Apply these rules to the [PG19 WAL manager](../../postgres/src/backend/access/transam/xlog.c)
in addition to the [page and batch dispatch](postgresql-wal-api.md#external-dispatch):

- Keep `ValidateXLOGDirectoryStructure()` for local scaffolding and
  `SyncDataDirectory()` for local data. Check inventory before cleanup;
  do not let `RemoveTempXlogFiles()` silently erase unexpected state.
  Reject unexpected segments, `.partial` and segment creation temporaries.
- Skip native preallocation at startup, checkpoints and restartpoints.
  Do not install, recycle, rename, close or sync a native segment. Keep
  native descriptor state invalid; assert that file helpers are unreachable
  in external mode. Preserve the native `initdb` path.
- Use the published segment bounds for `XLogGetOldestSegno()` and cleanup,
  not a local directory scan or a flush LSN. An allocated segment need not
  be full of WAL. No general inventory API is required on one timeline.
- Guard generic `WALRead()` and local segment readers before opening
  files. Reject unsupported backup, standby, archive, summarizer, inspection
  and prepared-transaction paths at admission **and** at runtime entry.
  `pg_ls_waldir()` continues to describe the local directory only.

### PG19 backend access audit

Audited at PostgreSQL pin `00883d8` for the [external primary profile](../design.md#external-mode-admission).
Pin `b94cc30` adds a [startup control-file sync](recovery.md#startup-wal-after-a-shutdown-checkpoint)
without adding a segment access path.
The boundary is native segment retirement, not provider registration.

| Path | Why it cannot use a local segment after retirement |
| --- | --- |
| Bootstrap | The [postmaster](../../crates/core/src/bootstrap.rs) uses `Source::open` and `WalStorageBootstrapEnd` for native import. Active restart goes directly to `Client::restart`; Retiring retries check only inventoried survivors before activation. |
| Directory scans and crash sync | [Binding checks](../../crates/protocol/src/external/reservation.rs) and [`WalStorageExternalStart`](../../postgres/src/backend/access/transam/walexternal.c) check local inventory before [startup](../../postgres/src/backend/access/transam/xlog.c) skips `RemoveTempXlogFiles`. `ValidateXLOGDirectoryStructure` and [`SyncDataDirectory`](../../postgres/src/backend/storage/file/fd.c) still visit the local scaffolding. |
| Checkpoint read, redo and final page | [`XLogPageRead`](../../postgres/src/backend/access/transam/xlogrecovery.c) returns through `WalStorageExternalRead` before descriptor selection, read-ahead or native reads. `XLogFileRead` also requires local mode. Archive recovery and timeline changes are excluded. |
| Write, switch, flush and close | [`XLogWrite`](../../postgres/src/backend/access/transam/xlog.c) tracks the segment number without opening a file. [Batch dispatch](../../postgres/src/backend/access/transam/walstorage.c) returns before native write and flush callbacks, including flush-only and segment-end barriers. `openLogFile` stays invalid, so neither background close nor a sync-method change can sync a file. |
| Checkpoint and shutdown | `PreallocXlogFiles` returns early. `XLogGetOldestSegno` and `RemoveOldXlogFiles` use the service before any local scan. Restartpoints defer removal. Backup history cleanup requires a backup, and timeline copy and rename require archive recovery. |
| Other readers and writers | [Consumer refusals](#unsupported-consumers) cover generic readers. Admission excludes the archiver, summarizer, WAL sender, receiver, and base backup paths, including receiver writes outside `XLogWrite`. |

`just recovery-test` runs [`no_native_segment_access_after_cutover`](../../crates/io/tests/service/failures.rs).
It denies all access to `pg_wal` during commits, a switch, checkpoint and
shutdown, and permits read-only inventory during crash and clean startup.
The explicit `pg_ls_waldir()` failure checks that permissions take effect.

To repeat the syscall audit, run that single ignored test under
`strace -f -y -s 0 -e trace=%file,%desc` with the recovery-test build.
Start checking at the rename of `global/pg_wal.retired.next` to
`global/pg_wal.retired`. Include **failed** path lookups and decoded file
descriptors. The trace showed no local segment, `.partial` or `xlogtemp.`
access after retirement. Segment reads, writes and syncs were in the
service's `target/images/pg_wal`, not `data/pg_wal`.

### Unsupported consumers

The [cutover tests](../../crates/io/tests/service/recovery.rs) exercise the
startup profile and SQL refusals on disposable PG19 clusters. Keep the
existing PostgreSQL checks where they already prevent segment access:

| Consumer | External-mode refusal |
| --- | --- |
| Prepared transactions | `max_prepared_transactions=0` blocks preparation before [two-phase state](../../postgres/src/backend/access/transam/twophase.c) can require a WAL read. |
| Physical and logical slots | [Slot checks](../../postgres/src/backend/replication/slot.c) require enabled slots and at least `replica`. |
| `REPACK (CONCURRENTLY)` | [Repack](../../postgres/src/backend/commands/repack.c) requires at least `replica` before launching a decoding worker. |
| `pg_backup_start()` | `wal_level=minimal` fails the online backup prerequisite. WAL senders are also disabled. |
| `pg_walinspect` | The [local page callback](../../postgres/src/backend/access/transam/xlogutils.c) raises `FEATURE_NOT_SUPPORTED` before waiting for WAL or opening a segment. |

The same refusal protects the local segment-open callback and backend
[`WALRead()`](../../postgres/src/backend/access/transam/xlogreader.c)
before even a caller-supplied open callback runs. The frontend reader
remains available to file tools. PG's native segment initialization, copy,
installation, open, close, recovery read and removal helpers also refuse
external access. Initial import has an explicit native source reader;
startup after activation reads only the pinned service image.
These checks do not intercept arbitrary filesystem access by extensions.

### Checkpoints, retention and recycling

**Required for the first external primary.** Replaying a record does not
make it disposable: the next crash can still need it. Preserve PG19's
[checkpoint and restartpoint ordering](../../postgres/src/backend/access/transam/xlog.c).
In particular, ordinary crash redo requests an end-of-recovery checkpoint.

1. Complete the checkpoint's data sync and WAL barrier and durably update
   `pg_control`. Only then run post-checkpoint cleanup. Never use the
   replay cursor, checkpoint record location or latest flush as the cutoff.
2. Let `K` be the first segment to **keep**. Start with the segment
   containing the new checkpoint's redo pointer, which can precede the
   checkpoint record. Preserve `KeepLogSeg()` and any recalculation after
   slot invalidation. `wal_keep_size` can move `K` earlier. Neither
   `max_wal_size` nor service capacity overrides retention.
3. At `RemoveOldXlogFiles()`, use the service's oldest retained segment
   `L` from the checkpointer's status request. While `L < K`, issue
   `remove(tli, L)` oldest first. Never remove `K` itself. Stop on a
   deferred request; do not skip ahead. For example, if redo is in segment
   42 but retention requires 40, only segments through 39 are eligible.
4. Advance `L`, `lastRemovedSegNo` and checkpoint statistics only for
   [confirmed retirements](wal-storage.md#durable-segment-removal). Do not
   count physical reuse as a second removal. After an ambiguous result,
   reconcile with durable service state before issuing more removals.

While recovery pins its snapshot, defer restartpoint removal. Recompute
the cutoff at the next eligible checkpoint after `resume`, rather than
queueing stale delete requests. Archive, slot and summarizer consumers
remain disabled in the initial profile.

## Later increments

These are design constraints for later increments, not prerequisites for
the first external primary. Each increment must work without local WAL
segments and preserve the native provider's behavior. See the
[provider capabilities](postgresql-wal-api.md#extending-the-contract) and
[acceptance checklist](../deferred.md) before enabling a consumer.

### Online reads and inspection

Startup has its own page reader. Other consumers use
[xlogutils.c](../../postgres/src/backend/access/transam/xlogutils.c) and
[WALRead](../../postgres/src/backend/access/transam/xlogreader.c), which
currently assumes a valid `ws_file` and calls `pg_pread()` directly.
Changing `segment_open` alone is insufficient. Give backend readers a
provider-aware open/read/close path, including cleanup, segment crossing
and timeline changes. Keep the frontend file reader usable without a
server or extension.

Core selects the visible end for each reader. Preserve waiting and
nonblocking behavior at the live tail. Distinguish future bytes, explicitly
removed segments and a missing or corrupt range that should be present.
Only the first is a reason to wait for more WAL. Never hide a failed read
by treating it as a normal end of stream.

Use this path for prepared transaction state, concurrent repack,
`pg_walinspect`, logical decoding and the WAL summarizer. Keep summary
files local. Preserve the filesystem meaning of `pg_ls_waldir()` and
expose external inventory separately. Report provider I/O waits, byte
counts, durable end and oldest retained segment without counting IPC
submission as completed storage I/O.

### Retention with additional consumers

Extend the initial cutoff with slot, summarization, backup and archive
constraints as those features become available. Require successful archive
completion before retiring a segment that must be archived.
Pass eligible segment identities, not a blanket delete across timelines.
Serialize retirement against new pins; existing readers must finish on
the original bytes or receive an explicit removal error, never read a
recycled segment.

### Streaming, standby and promotion

- **Send.** [WAL sender](../../postgres/src/backend/replication/walsender.c)
  keeps its shared-buffer fast path and reads the remainder from pinned
  storage. Preserve PostgreSQL's send limit, historic timeline boundaries
  and slot restart positions. Logical decoding uses the same reader.
- **Receive.** [WAL receiver](../../postgres/src/backend/replication/walreceiver.c)
  writes and syncs outside `XLogWrite()`. Use a separate standby store and
  one authorized writer at a time. On reconnect verify any repeated prefix
  before writing at the negotiated offset. Publish received write and flush positions
  separately; replay progress still belongs to the startup process.
- **Promote.** Stop and fence the receiver. Core selects the fork point
  and new timeline, preserves the old partial segment and installs the
  inherited prefix if the switch is mid-segment. Coordinate the durable
  service branch with local [timeline history](../../postgres/src/backend/access/transam/timeline.c)
  using a restartable transition. Do not admit child writes until both
  agree. Never use single-timeline `resume` to discard parent history.

### Archive, restore and backup

For [archiving](../../postgres/src/backend/postmaster/pgarch.c), pin completed
durable segments or explicitly finalized partials. Supply standard names
and a temporary file where the archive command or module requires a path.
Use provider existence checks, retain `.ready` on failure and mark `.done`
only after archive success. Reconcile missed notifications after restart.
Archive local history files through their existing paths.

For [archive recovery](../../postgres/src/backend/access/transam/xlogarchive.c)
and PITR, core still chooses between archive, retained WAL and streaming.
Stage restored bytes privately, validate identity, length and WAL headers,
then publish atomically before replay. Distinguish an archive miss from a
service error. A restore must not replace a live writer's segment.

For [base backups](../../postgres/src/backend/backup/basebackup.c), protect
the required range from backup start until it has been transferred or
secured by the selected WAL collection method. Supply standard segment
names, lengths and manifest checksums, including the required history.
Restore into a new store and binding, never reuse the source writer's
identity. Incremental backup additionally depends on WAL summaries.

### Offline tools and cluster lifecycle

Preload callbacks cannot redirect standalone programs. Keep `initdb`
native. Provide a consistent offline export with the required timeline
history for `pg_waldump` and backup verification. File-based archive
cleanup acts on exported archives, not the live store. The
[first milestone blocks mutating tools](recovery.md#binding-and-ownership).
Supporting `pg_rewind`, `pg_resetwal` and major upgrades later requires a
stopped cluster and a provider-aware migration or rebuild procedure.
Never reset only `pg_control` or copy a binding into a second writable cluster.
