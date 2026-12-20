# PostgreSQL WAL provider API

This is an experimental interface for the [PG19 fork](../design.md), not
an upstream extension API. Version 3 wraps native WAL I/O. The proposed
[external storage contract](wal-storage.md) requires a later API version.

## Build modes and patch scope

Follow the `USE_INJECTION_POINTS` pattern in
[configure.ac](../../postgres/configure.ac) and
[meson.build](../../postgres/meson.build). Both
[build options](../design.md#fork-isolation) define `USE_WAL_STORAGE_MANAGER`
only when enabled. Use the same generated configuration for the server,
installed headers and extension build.

| Build | Startup selection | Behavior |
| --- | --- | --- |
| Disabled (default) | Native | Compile out registration, provider dispatch and external recovery. |
| Enabled | Native (default) | Use existing PostgreSQL WAL I/O without requiring the extension or service. |
| Enabled | Pass-through | Preload a version 3 provider. It must delegate to local WAL storage. |
| Enabled | Fresh bootstrap | Use the [bootstrap reader](#bootstrap-reader) for the verified shutdown checkpoint only. Writes and flushes still delegate. |
| Enabled | Import test | The [postmaster](recovery.md#postmaster-import-test) imports and verifies shutdown WAL, stopping before local retirement. |
| Enabled | Cutover test | The [postmaster](recovery.md#postmaster-cutover-test) retires local segments, activates the service and issues a recovery handoff. |
| Enabled | Recovery test | Use the separate [recovery-only provider](#recovery-only-provider). Stop after `resume`, before WAL insertion. |
| Enabled | Live test | Register the [external writer](#external-writer) as well. Use IPC for all primary WAL writes and barriers. |
| Enabled | External (future) | Require the external ABI, explicit selection and a matching binding or an authorized [first-start bootstrap](recovery.md#first-start-bootstrap). |

Both builds include the [admission guard](recovery.md#external-admission-guard)
and the postmaster-only `wal_storage_provider` selector. The default `native`
also covers pass-through and staging. `pg_wspd` requests external storage;
neither a missing provider nor API v3 can satisfy it. Preload registration
allows reconciliation before children start. An unbound provider cannot
register a writer or enter recovery on a cluster with external metadata.

Keep registration in [walstorage.c](../../postgres/src/backend/access/transam/walstorage.c)
and future recovery helpers separate. Use `#ifdef USE_WAL_STORAGE_MANAGER` at narrow
integration points or in shared helpers rather than duplicating native
functions. Preserve WAL formats, locking and group commit. Avoid changing
existing shared structure layouts. Keep Rust, IPC and SPDK dependencies
out of PostgreSQL core.

The proposed [postmaster child hooks](#postmaster-child-hooks) belong to a
separate supervision change. External-only WAL uses an independently
launched service and requires no changes to child management.

Recovery is the largest change: [xlogrecovery.c](../../postgres/src/backend/access/transam/xlogrecovery.c)
preserves the failed decode position for [recovery evidence](#recovery-evidence).
Keep [process initialization](wal-storage.md#process-initialization)
and primary write dispatch small. Aim for **fewer than 500 lines added
plus deleted in existing PostgreSQL source files** for the first milestone,
excluding new files and generated configuration. This is a review target,
not a measured estimate or a reason to omit safety checks. Keep independent
fork changes in separate commits to simplify rebasing onto PG19 updates.

## Postmaster child hooks

For [managed mode](ipc.md#managed-service-lifecycle), add two generic
preload-only hooks separate from the WAL I/O callback table. This requires
a small fork change; PG19 has no extension subscription to child exits.

- **Child exit:** reuse the existing `SIGCHLD` latch and `waitpid()` loop in
  [process_pm_child_exit](../../postgres/src/backend/postmaster/postmaster.c).
  After handling PostgreSQL's own children, but before the untracked-child
  fallback, dispatch `(pid, exitstatus, stop_requested)` to subscribers in
  normal postmaster context, never in the signal handler. `unclaimed` passes the event to
  the next subscriber or the original fallback. `handled` consumes an
  expected exit. `terminate` consumes the event and requires nonzero
  postmaster shutdown, not ordinary crash restart. Stop at the first claim.
- **Shutdown:** on final postmaster shutdown, after WAL users exit, ask
  each subscriber which child, if any, to stop. Do not invoke this hook
  for a shared-memory reset. Core checks for an already exited child before
  initiating the stop and delivers any pending exit as unexpected. Set
  `stop_requested` only for the specific child targeted by the shutdown
  hook, never merely because PostgreSQL is shutting down. Wait for
  exit dispatch before completing shutdown; bound the wait and escalate
  on timeout. Include cleanup for failures before the main loop starts.

Core remains the sole reaper. The extension must not replace `SIGCHLD`,
call `waitpid()` or wait synchronously inside a hook. During startup,
check for early child exit before admitting WAL users; do not rely solely
on the later server loop. Preserve a terminal action across concurrent
shutdown or crash recovery, even with `restart_after_crash=on`. With no
subscriber or no matching PID, preserve PostgreSQL's existing behavior.

## Native pass-through API

In [xlog.c](../../postgres/src/backend/access/transam/xlog.c), `XLogFlush()`,
`XLogBackgroundFlush()` and WAL buffer eviction converge on `XLogWrite()`.
Keep that scheduling and batching. Dispatch the actual segment I/O there,
including segment completion **and** a flush with no new writes. Hooking
only `pg_pwrite()` misses durability; hooking only `issue_xlog_fsync()`
misses writes and paths where PostgreSQL assumes a synchronous file open.

In `_PG_init()`, call `RegisterWalStorageProvider()` with a
[`WalStorageProvider`](../../postgres/src/include/access/walstorage.h)
using `WAL_STORAGE_API_VERSION`. Registration copies the table during
`shared_preload_libraries` processing. Late or duplicate registration,
incompatible versions and missing callbacks are errors. No registration
means native I/O. No SQL extension installation is needed. Version 3 adds
required process initialization; an older library is rejected before the
server reads the new fields. Rebuild the provider against matching headers.

`init_process()` runs once per [BaseInit](../../postgres/src/backend/utils/init/postinit.c)
caller before `InitXLogInsert()`, not in the postmaster. The postmaster
can use PG19's existing shared-memory initialization callback to publish
the service identity. Only there, before concurrent users exist, can the
provider read the control-file checkpoint timeline with
`WalStorageCheckpointTimeLine()`. With matching headers and binaries,
`WalStorageBootstrapEnd()` validates native shutdown WAL and returns its
exclusive end for [snapshot staging](recovery.md#run-the-staging-prototype).
This postmaster-only helper does not change the callback table, select
external recovery or authorize removing local files.

Primary writes and flushes:

- `write` receives a contiguous page batch within one segment. Only
  `[start_lsn, end_lsn)` is new, stable WAL. The physical batch can
  include an already-written prefix and an unfinished page suffix.
  Pass the original request to `WalStorageNativeWrite()` exactly once.
- `flush` receives the timeline and exclusive logical write end. Call
  `WalStorageNativeFlush()` exactly once with those arguments, even for a
  flush without writes or a synchronous-open method. Core handles the
  native descriptor, sync policy, retries, wait reporting and statistics.

These two callbacks run in a critical section under `WALWriteLock`. Returning
without native delegation or delegating twice triggers `PANIC` before
core can publish progress.

During clean primary startup and local crash recovery:

- `read` runs at the page read in
  [XLogPageRead](../../postgres/src/backend/access/transam/xlogrecovery.c)
  after core selects and opens the segment. The request identifies the
  file timeline, page LSN, minimum required bytes and checkpoint context.
  Call `WalStorageNativeRead()` exactly once with the original request.
  It returns the actual byte count or -1. Core preserves that result and
  `errno` across the callback, so a provider cannot report a short read
  as success. Missing or repeated delegation stops startup. Inspect only
  returned bytes and never retain the pointer.
- `finish_recovery` receives a read-only snapshot after PG19 adjusts for
  missing continuations and before it initializes insertion state. It
  separates the last complete record end from the proposed insertion LSN
  and preserves the aborted-record and missing-page positions. There is
  no native delegation for this notification.

Archive and standby recovery bypass these callbacks. Except for the
fresh checkpoint below, file selection remains native. PostgreSQL still
owns page and record validation, redo and segment lifecycle.
Version 3 does not authorize changing the service tail or replacing local storage.

The [Rust provider](../../crates/core/src/lib.rs) uses the bindings that
pgrx generates via [xlog.h](../../postgres/src/include/access/xlog.h).
For pass-through requests it forwards the original arguments to the
native functions, then updates atomic counters in PG19 shared memory.
See [setup and diagnostics](../README.md#rust-pass-through-provider).

## Bootstrap reader

`WalStorageUseBootstrapReader(checkpoint, end, reader)` is an additive
helper, not a change to the v3 provider table. Only the startup process
can register it, once, before recovery initializes its reader. The Rust
provider opts in for [fresh checkpoint startup](recovery.md#fresh-checkpoint-startup)
only. An older provider that does not opt in retains native delegation.

PG19 checks for a clean timeline-1 shutdown matching the control file and
rejects archive recovery and backup labels. `XLogPageRead` dispatches
before segment lookup, without opening a descriptor. The callback receives
the page LSN, exact valid length and a zeroed page. It must fill and return
that length, never call `WalStorageNativeRead` or supply invented bytes.
The reader checks the decoded shutdown record, payload and aligned end
on initial lookup and the final read in `FinishWalRecovery`. The Rust
provider uses `finish_recovery` to [confirm the exact end](recovery.md#fresh-checkpoint-startup)
with the service before native insertion. This path
does not permit replay from the staged snapshot or change native writes.

## Recovery evidence

**Current bounded-snapshot helper.** Its two outcomes and exact-end
checks apply to v3 staging and test fixtures. They cannot model a switch
whose logical end exceeds the last flush using the flush receipt alone.
The [external reader](#recovery-only-provider) checks segment coverage in PostgreSQL.

Inside `finish_recovery` only, a provider with an independently verified
snapshot can call `WalStorageValidateRecovery(durable_end, reader, evidence)`.
This is an additive v3 helper, not a callback table change. The reader has
the same exact-length contract as the bootstrap reader. The caller must
pin the same timeline, generation and immutable byte range used for recovery.
Do not supply the physical length of a native file as the durable end.

The [helper](../../postgres/src/backend/access/transam/walstorage.c) returns
`WalStorageEvidence` with the last complete record's start and either:

- `WAL_STORAGE_COMPLETE`: the insertion and record ends both match the
  durable end. The remaining evidence fields are zero.
- `WAL_STORAGE_INCOMPLETE`: the rejected record's start, `total_len`
  (zero only when fewer than four record bytes exist) and the first
  unavailable LSN. Combine these with the original recovery result,
  including its aborted-record and continuation positions.

An inconsistent or unverifiable result is fatal. The helper does not
choose a new insertion point, perform redo, or modify the snapshot. The
Rust provider accepts **only complete** evidence for the fresh checkpoint.
See [end validation](recovery.md#validating-the-end-of-wal) for the
distinction between the PG19 tests and enabled IPC behavior.

## Recovery-only provider

`RegisterWalStorageRecoveryProvider` registers recovery API v2 separately
from native API v3. Its `require_binding` flag makes core recheck the
Active guard and binding at startup, after postmaster conversion. A
synthetic recovery provider instead requires both files to be absent.
It requires the external selector and exclusive preload
registration. It cannot authorize writes. The [PG19 implementation](../../postgres/src/backend/access/transam/walexternal.c)
calls `startup` for the pinned inventory, `read_page` for full physical
pages and their coverage bitmaps, then `resume` with the snapshot ID
and PG's recovery result. The [test adapter](recovery.md#recovery-only-ipc-test)
must acknowledge that exact handoff. Without a registered external
writer, core stops before initializing insertion.

Before redo, scan from the redo segment through the retained upper bound
and index the written prefix and last nonzero byte per segment. This is
linear in the recovery span, not a constant-time startup. The decoder
gets only covered prefixes, with nonblocking page requests allowed to
defer. Verify coverage of every decoded record before replay. A switch
must have a complete physical header and a zero remainder, but need not
have written the whole remainder. Reject a failed decode before the
checkpoint, later WAL after an unexplained gap, or a conflict with a
clean shutdown. Use the independent evidence reader on the same snapshot
before handing off. Native and staging readers retain their original rules.

## External writer

`RegisterWalStorageWriter` requires a registered external recovery
provider during preload. Writer API v2 requires `init_process`, `write`,
`flush`, `oldest` and `remove`; it cannot be combined with native v3 delegation.
[Core dispatch](../../postgres/src/backend/access/transam/walstorage.c)
keeps the exactly-once native checks separate from the
[external completions](../../postgres/src/backend/access/transam/walexternal.c).

The write callback receives the physical batch and a checked stable byte
count starting at the batch's first page. Only that prefix can be borrowed.
The callback returns its exact length after all IPC chunks complete.
The flush callback returns the exact requested LSN after a service barrier,
even with `open_sync` or `open_datasync`. A wrong completion is a `PANIC`
before publication of shared WAL progress. The [live test](recovery.md#live-ipc-test)
uses these callbacks without enabling the production selector.

`XLogGetOldestSegno()` and checkpoint cleanup use `oldest` instead of
scanning local files. Only the checkpointer can call `remove`. Both return
the first retained segment number. Zero denotes failure. For `remove`, an unchanged
bound defers cleanup; otherwise the bound must advance by exactly one.
An ambiguous result fences the generation and causes `PANIC`, not a retry.

## Testing the native provider

From the superproject root, use a separate build directory for each
configuration. The TAP test needs Perl and `IPC::Run`.

```sh
git submodule update --init postgres
mkdir -p ../pg-wspd-build
src="$PWD/postgres"
cd ../pg-wspd-build
"$src/configure" --enable-wal-storage-manager --enable-cassert \
  --enable-tap-tests --without-icu --without-readline
make -j2
make -j2 -C src/test/modules/test_wal_storage check
make -j2 -C src/test/recovery check PROVE_TESTS=t/062_wal_storage.pl
```

Run the [admission test](../../postgres/src/test/recovery/t/062_wal_storage.pl)
in the disabled build as well. It exercises startup, single-user and
bootstrap refusal, and both local and remote offline-tool inputs.

The [test module](../../postgres/src/test/modules/test_wal_storage)
uses backend-local counters in a disposable cluster. It exercises
registration errors, partial pages, segment completion, buffered writes,
flush-only requests, checkpoint reads, crash recovery, complete and
interrupted snapshots, CRC failures and missing or duplicate delegation.
To test the
native path, run `make -j2 check MAX_CONNECTIONS=4` with and without
the build flag. To run the same regressions with pass-through enabled,
use the enabled build and set `TEMP_CONFIG` to the absolute path of a
file containing `shared_preload_libraries = 'test_wal_storage'`, and
pass `EXTRA_INSTALL=src/test/modules/test_wal_storage` to `make check`.

## Initial provider contract

These six logical operations are required for the first external
milestone. All calls after `start` are scoped to its store, generation,
timeline and pinned service incarnation (semantics, not a final C ABI):

| Operation | Contract |
| --- | --- |
| `start(binding_or_bootstrap, expected_generation, owner)` | Acquire [exclusive ownership](recovery.md#binding-and-ownership). Return generation, pinned segment snapshot `S`, last barrier receipt and startup ticket. Never evict a live owner. |
| `write(tli, segno, offset, bytes, zero_suffix_len)` | Write at the given offset in one segment. Optionally zero the unused suffix of the final page explicitly. Overlaps are legal subject to [prefix protection](wal-storage.md#crash-safe-offset-writes). Acknowledge the actual range, not a new append cursor. |
| `flush(tli, through_lsn)` | Make all preceding writes across clients and the associated metadata durable. Return the published version and covered PG flush position. |
| `read(tli, segno, offset, length)` | Read exactly from the selected segment image, including initialized zeros. Return coverage separately. Distinguish an unallocated segment from an I/O or integrity error. |
| `resume(tli, snapshot_id, protect_before, ticket)` | Once per generation, release the recovery read phase and grant write access. `protect_before` is PG's [validated insertion LSN](recovery.md#validating-the-end-of-wal). Do not change segment contents or publish a new flush position. |
| `remove(tli, segno)` | Durably retire one [PG-selected obsolete segment](wal-access-paths.md#checkpoints-retention-and-recycling). Confirm its identity and the new oldest retained segment. Physical reuse is private to the service. |

For [first start](recovery.md#first-start-bootstrap), `start` accepts an
explicit bootstrap request with validated source metadata and an expectation
of an unclaimed target, not a wildcard generation. Import and verification
are phases of this operation, not normal WAL writes or extra callbacks.
An existing binding always requires its recorded generation.

`start` is not a client connection. The fork also invokes a
[process initialization hook](wal-storage.md#process-initialization) for
local IPC setup. It cannot claim ownership, advance a generation or
change WAL. Only the startup process can issue `resume`; normal writes
are disabled until it succeeds.

Core retains segment arithmetic, switch records, checkpoint triggers, WAL
statistics and publication of shared write/flush positions. Move file
creation, preallocation, close, recycling and directory scans behind the
native path where applicable. The external store creates segments on first
write and retains them until an explicit `remove`. Do not infer retention
from an empty `pg_wal`. The service must never evict WAL autonomously.

### External dispatch

Recovery and writing use separate versioned contracts in the test build.
Select the route once per server generation after
checking the guard and provider capabilities. All processes inherit the
same route; no per-request choice or fallback. Reject incomplete callback
sets before import. Expose checked completions, not `void` callbacks that
can silently skip I/O. Keep the v3 native delegation checks intact.

| PG19 path | External behavior |
| --- | --- |
| Startup | Establish the [pinned snapshot](ipc.md#external-service-protocol) before user processes access WAL. Use `BaseInit()` only for process-local attachment. |
| `XLogPageRead()` | Dispatch **before** `WaitForWALToBecomeAvailable()` or file selection. No `readFile`, `ws_file`, archive lookup or native retry. Initialize timeline-1 history and maintain page offset, reader timeline and read accounting. |
| `FinishWalRecovery()` / `StartupXLOG()` | Preserve failed decoder position, final record and page prefix. Validate the stop in PG and require synchronous `resume` after PG adjusts for continuations but before publishing insertion state. |
| `XLogWrite()` | Derive the segment number even without an open file. Branch before `XLogFileInit()`, `XLogFileOpen()` and descriptor reservation. Dispatch [stable page images by offset](wal-storage.md#write-and-commit-path), never call the native helper. |
| `XLogFlushBatch()` | Always require the external barrier, including segment completion and flush-only requests. Local synchronous-open settings cannot satisfy it. |
| `RemoveOldXlogFiles()` | Use PG's inclusive cutoff after a checkpoint. Issue oldest-first `remove` calls, updating accounting only on durable confirmation. Skip restartpoint cleanup. |
| Maintenance and other readers | Follow the [file access rules](wal-access-paths.md#first-external-primary); unsupported callers must not see an apparently empty log. |

For an existing segment, request a full `XLOG_BLCKSZ` page at its
file offset, even across the last flush LSN. The service returns the
actual image. PG uses coverage to distinguish record bytes from unused
space: do not let a split header or payload borrow zeros to appear complete.
Preserve normal PG handling of switch padding. Nonblocking prefetch may
return `XLREAD_WOULDBLOCK`; it is not a stop. Preserve the attempted
position through deferred errors. Only sequential end discovery may stop
at proven unused space or an unallocated next segment. Missing required
WAL, short responses, changed snapshots and corrupt records are fatal.
The narrow v3 bootstrap reader is not this route.

## Extending the contract

Add a versioned capability when implementing its
[first consumer](wal-access-paths.md). Avoid empty callbacks in the
initial table. Check capabilities at startup
for configured features and at entry for runtime operations. Reject
unsupported use before changing state. Never dispatch a missing operation
to the native provider for an externally bound cluster.

| Later capability | Semantics |
| --- | --- |
| Inventory | Look up a segment or enumerate a consistent range by timeline, including valid length, completion state and oldest retained segment. |
| Read handles | Pin a segment generation and readable range, read by offset, release on close, error or client death. A handle is opaque, not an OS descriptor. |
| Multi-timeline retention | Extend single-timeline removal to timeline-specific horizons, archive completion and concurrent reader pins. |
| Timeline branch | Atomically install a child timeline's inherited prefix at a fork LSN without mutating the parent. |
| Receive and restore | Resume a received stream or stage, validate and atomically install a named segment. Offset-write authority on a primary does not authorize replacing segment history. |
| Export | Stream a pinned range to a consumer or materialize a temporary standard segment for a path-only interface. Build on reads rather than requiring a second storage engine. |

Open, close, create, copy, rename, truncate and unlink in the native path
are implementation mechanisms. Map each to the logical operation above:
for example, switching segments completes one range and starts the next;
recycling is not permission to overwrite bytes visible to a reader.
