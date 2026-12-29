# Bootstrap and recovery

**Installed extension:** the [version 3 provider](postgresql-wal-api.md#native-pass-through-api)
supplies the fresh bootstrap checkpoint and checks its recovery end over IPC.
Subsequent startup reads and crash redo still use local files.
**Local WAL remains authoritative in normal installations.** Only the
[disposable cutover test](#postmaster-cutover-test) converts a cluster.
The existing [bounded reader](postgresql-wal-api.md#recovery-evidence)
and [append-store tail cut](wal-storage.md#recovery-tail-publication) are
prototype mechanisms. External recovery uses segment images and leaves
the end-of-WAL decision in PostgreSQL.

The [first external primary](../design.md#initial-scope) is a fresh,
disposable, single-timeline cluster. It uses three
[provider operations](postgresql-wal-api.md#initial-provider-contract)
(`start`, `read` and `resume`) to recover from a pinned set of
[durable segment images](wal-storage.md#external-segment-semantics).

## First-start bootstrap

Both staging and the [test-only external mode](#external-activation-design)
start with native `initdb`, the preloaded provider, the
[external profile](../design.md#external-mode-admission) and an empty target.
Start the service before PostgreSQL. Use the same first-start import in
tests and deployment, not an offline conversion tool. The modes diverge
**before the first post-import write**: staging keeps native authority;
external mode retires native segments and never writes them again.

### Run the staging prototype

After `just init`, rebuild the extension and service from the same checkout.
Use Linux 5.3+ with pidfds, the same user and PID namespace, and `/proc`
access to the postmaster's working directory. Use a fresh, disposable
directory and the repository-local PG19 binaries:

```bash
just install
cargo build --locked -p pg_wspd_io
export PATH="$PWD/.pgrx/pg19/bin:$PATH"
work=$(mktemp -d)
initdb -D "$work/data" --no-locale --wal-segsize=1
mkdir -m 700 "$work/ipc" "$work/target"
target/debug/pg_wspd_io stage "$work/target" --ipc-dir "$work/ipc" \
    --capacity-bytes 33554432
```

Leave the service running. In a second terminal, use the same `work`
path and PG19 binaries. Append these settings to `postgresql.conf`,
substituting the actual absolute paths. Do **not** set `pg_wspd.store_id`
or `pg_wspd.generation`, or run `pg_wspd_io init` for this mode.

```ini
listen_addresses = ''
unix_socket_directories = '/absolute/path/to/work'
fsync = on
wal_level = minimal
max_wal_senders = 0
max_replication_slots = 0
max_prepared_transactions = 0
archive_mode = off
summarize_wal = off
sync_replication_slots = off
shared_preload_libraries = 'pg_wspd'
pg_wspd.ipc_directory = '/absolute/path/to/work/ipc'
pg_wspd.bootstrap = on
```

```bash
pg_ctl -D "$work/data" -l "$work/postgres.log" start
psql -h "$work" -d postgres -c 'CREATE EXTENSION pg_wspd' \
    -c 'SELECT * FROM pg_wspd_ipc_status()'
pg_ctl -D "$work/data" stop
```

The [extension](../../crates/core/src/bootstrap.rs) requires a clean
timeline-1 primary without `postmaster.opts` on first import. That file
is a guard against accidental reuse, not proof of freshness. PG19's
[native reader](../../postgres/src/backend/access/transam/walstorage.c)
validates complete records from the checkpoint segment through the
shutdown checkpoint, including any continuation on the next segment.
The snapshot starts at that segment's first byte and ends at the reader's
aligned `EndRecPtr`. Recycled future files are not appended. The extension
uploads bounded chunks, flushes, and compares every byte read back over IPC.

The [staging service](../../crates/io/src/stage.rs) owns `target/owner`
and `target/snapshot/`. PostgreSQL writes `pg_wspd.binding.pending` under
`PGDATA` before upload, then renames it to `pg_wspd.binding` after verification.
This [binding](#binding-and-ownership) covers staging only. It does **not**
activate external WAL. Matching pending imports verify the existing prefix
before continuing. One-sided or conflicting records fail closed. Legacy
`pg_wspd.stage` receipts cannot establish ownership; use a fresh test pair.

On restart, reuse the same service target and capacity. You may turn
`pg_wspd.bootstrap` off: the preloaded extension detects the binding,
acquires a new generation and verifies the original snapshot without
copying current WAL. Missing or corrupt snapshots stop startup.

No local segments are removed. Later PostgreSQL writes and recovery use
native files only; the snapshot is neither a mirror nor a current backup.
`CREATE EXTENSION` is for diagnostics only. Stop the service with Ctrl-C
after PostgreSQL stops. `just test` runs this workflow automatically.

### IPC record validation

After the byte comparison on import, and after the snapshot checksum
check on each restart, the postmaster runs a separate read-only
[PG19 WAL reader](../../crates/core/src/reader.rs). Its only page source
is the pinned IPC client. It never opens a local WAL segment, runs redo
or moves the service tail. A failed first validation leaves the bootstrap
binding pending, not complete.

`XLogFindNextRecord` skips any leading continuation from a recycled segment.
`XLogReadRecord` then checks WAL page headers, record links and CRCs up to
the original shutdown checkpoint. The callback checks the timeline and
reports only real bytes from the final partial page. Every reply must
still describe the bound range and durable end. A failed read, short
page, invalid record or mismatched checkpoint stops startup.

On success the server log reports the decoded record count, checkpoint
LSN and aligned end. These match the **staged** snapshot even if native
WAL has advanced. They are not a recovery decision or authorization to
resume writes. The [integration tests](../../crates/io/tests/service/postgres.rs)
exercise recycling of the original native segment and inject a bad record
CRC, a service read failure and a changed durable end.

### Fresh checkpoint startup

Only the postmaster that just imported and verified the native shutdown
WAL publishes a fresh checkpoint in shared memory. The startup process
attaches its own pinned IPC client and registers the
[bootstrap reader](postgresql-wal-api.md#bootstrap-reader) before checkpoint
lookup. The log reports `pg_wspd startup reading fresh checkpoint` when
the first page arrives. This is a real startup read, separate from the
postmaster's independent record validation above.

The reader supplies only the segment header and pages required by that
one clean shutdown record, including a continuation if needed. A short
read, service failure, changed range, wrong timeline or mismatch against
`pg_control` stops startup without trying local WAL. The extension checks
the final page prefix against a CRC computed from the verified source:
PostgreSQL reuses those bytes when it initializes its native write buffer.

Before insertion, `finish_recovery` requests [complete-prefix evidence](postgresql-wal-api.md#recovery-evidence)
over IPC. It requires the original checkpoint and timeline, matching record
and insertion ends, and no aborted record or missing continuation.
The startup process redeems a [one-use ticket](ipc.md#bootstrap-staging-service)
to confirm that exact end with the service. A changed range, integrity
failure or lost reply stops startup. This `resume` is **non-mutating**:
it neither activates the store nor authorizes live writes. The extension
also checks that the required native segment paths
still name the same files of the expected size. **Do not remove local WAL.**

An existing completed binding never restores the fresh flag, even with
`pg_wspd.bootstrap=on`. On a clean restart, crash restart or shared-memory
reset the postmaster still validates the fixed snapshot via IPC, but
PostgreSQL reads the current checkpoint and replays WAL from native files.

### Postmaster import test

`just recovery-test` includes a separate [ownership fixture](../../crates/io/tests/service/recovery.rs)
using a real PG19 postmaster and an independently started service.
The uninstalled `recovery-test` adapter requires `PG_WSPD_TEST_OWNER=1`,
`wal_storage_provider=pg_wspd` and, for a new reservation, `pg_wspd.bootstrap=on`.
It refuses the synthetic handoff, live writer, manual store/generation IDs
and staging markers. **Use only disposable clusters:** the reservation
blocks native startup even though every local WAL file remains intact.

During shared-memory initialization, before children start, the postmaster:

1. Validates the fresh shutdown checkpoint and source range using the
   native bootstrap reader. For a new claim it checks that the service is
   available and the target empty with room for the required whole segments.
2. Syncs the [Pending guard](#external-admission-guard), `global/pg_wal.inventory`
   and an unassigned `global/pg_wal.binding`. The inventory records each
   segment's start LSN, device, inode, size and CRC32, including unused
   preallocations and recycled files, plus the original `pg_control` CRC32.
   The binding ties the inventory checksum to
   the physical directory, conversion ID, source checkpoint, validated
   end and range checksum. The Pending guard has a zero store ID.
3. Uses the [reservation protocol](ipc.md#external-service-protocol) to
   obtain the store ID, generation and transition ID and confirm the
   published binding. Only the importing postmaster can upload bytes
   from the checkpoint segment start through the shutdown record end.
4. Flushes once at that exact end. Compares all bytes and coverage against
   the source and verifies the remaining segment suffix is unwritten zero
   space. Runs [PG19's decoder](../../crates/core/src/reader.rs) again on
   the pinned IPC snapshot, not local files. Reopens the native inventory
   and rejects any replacement or modification before confirming verification.
5. Requires the service's durable `external.verified` receipt before
   publishing the local Verified guard with the assigned store ID.
   **The test adapter deliberately raises `FATAL` here.** It does not
   retire files, launch children or grant a recovery or live writer ticket.

A retry revalidates the source and both records, even if the bootstrap
flag remains set. A confirmed generation advances; an interrupted proposal
with the old local generation is reissued exactly after owner death.
Before the single barrier, recovery discards uncommitted images via undo.
After it, retry is read-only: reverify the same snapshot without a second
upload, including if only the service recorded verification. An unpaired
initial guard, missing inventory, missing assigned target or Verified
guard without its service receipt fails closed. Use fresh disposable
fixtures; earlier test formats lack the complete source inventory.

### Postmaster cutover test

**This test deletes native WAL segments.** `just recovery-test` creates
isolated disposable clusters. Only the uninstalled `recovery-test` build
with `PG_WSPD_TEST_OWNER=cutover` continues past Verified. The synthetic
handoff and live-test switch are incompatible with this mode. The installed
provider cannot activate a cluster or reopen one after cutover.

The [postmaster](../../crates/core/src/bootstrap.rs) completes the
[ordered conversion](#import-and-activation) before launching children:

- **Retiring:** Recheck the entire local inventory and control file, then
  durably publish intent. Recheck each file's identity, length and CRC32,
  unlink in segment order and sync the directory after each removal.
  Preserve `pg_wal`, `archive_status` and `summaries`. Publish
  `global/pg_wal.retired` only after verifying that the directory contains
  just those two subdirectories.
- **Active:** The service checks that receipt and the pinned import,
  renames `external.verified` to `external.active` and syncs its target.
  Only after the acknowledgement does the postmaster publish its Active
  guard. Startup must pin the snapshot and complete ordinary recovery
  before `resume` authorizes the first external write.

On a Retiring retry, validate the full service image through the original
shutdown checkpoint without relying on any missing native segment. Only
a missing prefix of the inventoried names is explainable. Reject modified
or replaced survivors. If the service is already Active, require the
local retirement receipt and unchanged import before completing activation.

Active restarts use the latest retained service snapshot, not the import
end or local files. No second upload occurs even with bootstrap still on.
After a backend crash, the postmaster can surrender its generation to the
same service during shared-memory recreation. A replacement service
requires a new postmaster. The [fixtures](../../crates/io/tests/service/recovery.rs)
exercise both transitions, interrupted unlink and activation, checkpoint
reclamation of the original segment, crash redo and clean shutdown.

### Active ownership fencing

The [cutover failure tests](../../crates/io/tests/service/failures.rs) run
competing postmasters while one SQL session keeps committing. A cold copy
fails the local directory check. Even if the copy presents its own directory
identity with the current generation and transition, the service rejects
the claim without changing the owner record or disrupting the writer.
The original directory also cannot restart from a stale binding.

If publication of the local binding fails, restart must finish the exact
pending proposal. If the proposed binding reached disk but confirmation
did not, restart must advance again. After a postmaster kill with the
service still running, the dead owner's generation cannot attach, and an
already attached client cannot write after takeover. The replacement
primary must recover acknowledged rows and commit new ones.

### Mode separation and bootstrap safeguards

The [mode tests](../../crates/io/tests/service/modes.rs) use the same
postmaster path as cutover. Before conversion, disabled bootstrap, a bad
shutdown checkpoint CRC, nonzero bytes after the checkpoint or a populated
target must leave the cluster unbound. The fixture computes the shutdown
end from native `initdb` WAL, checks the snapshot pinned and resumed by
startup, and reads the imported prefix and coverage back over IPC after
local retirement. Later startup writes may already extend beyond that end.

The standalone and staging services cannot answer segment requests.
An actual staged cluster and its snapshot cannot be promoted, and staging
cannot open an external target. An Active cluster rejects a native selector,
missing preload, native-only or import-only provider, mixed test handoff
and incompatible recovery or writer API versions.

With bootstrap still on, neither an empty replacement target nor a physical
copy of the store can take over. Refusal leaves the binding and control file
unchanged. Restoring the original target must allow a new generation to
recover the committed data without a second import.

### Startup WAL after a shutdown checkpoint

PG19's default `initdb` records `wal_level=replica`. On the first `minimal`
start, [`XLogReportParameters`](../../postgres/src/backend/access/transam/xlog.c)
inserts and flushes `XLOG_PARAMETER_CHANGE` **before** updating the stored
parameters or marking the cluster `DB_IN_PRODUCTION`. A crash after that
flush left a clean shutdown marker next to additional durable WAL. Native
PG19 starts at the shutdown checkpoint and can generate the change again.
External recovery correctly refused that inconsistent boundary.

For external WAL only, after any end-of-recovery checkpoint and before
`XLogReportParameters`, startup changes `DB_SHUTDOWNED` to
`DB_IN_CRASH_RECOVERY` under `ControlFileLock` and syncs `pg_control`.
This costs one extra control-file sync on that path. It neither enables
other writers nor moves the final `DB_IN_PRODUCTION` transition. A crash
now forces ordinary redo even if the checkpoint record is a shutdown
checkpoint. Normal shutdown still leaves a clean marker.

The [startup tests](../../crates/io/tests/service/failures.rs) compare
native and external PG19. The uninstalled adapter exits only the startup
process, not the checkpointer, at the selected I/O completion:

- On first start, interrupt the parameter flush. `pg_waldump` must find
  the shutdown checkpoint and parameter change while the stored WAL level
  is still `replica`. External restart must replay the record with the
  flush fault still armed, proving it did not generate a replacement.
- Also interrupt the external write **before** the flush. Recovery must
  undo it, complete a new end-of-recovery checkpoint and try the parameter
  change again. Interrupt that flush too, then verify replay and subsequent
  commits across another crash.
- For ordinary `minimal` to `minimal` crash recovery, changing
  `track_commit_timestamp` updates the control file without a startup
  flush. Both providers complete the checkpoint and retain committed rows.
  Revisit the other startup WAL producers before enabling `replica`.

### Allocator abort recovery

`just recovery-test` runs [`allocator_abort_recovery`](../../crates/io/tests/service/failures.rs).
The uninstalled [test adapter](../../crates/core/src/external.rs) makes a
single allocation at the armed request boundary and returns null from the
selected backend's allocator. This does not depend on IPC loans allocating.
The test requires the Rust allocation failure diagnostic and `SIGABRT` for
that backend, not a simulated I/O error or a Rust panic.

- With `restart_after_crash=on`, fail before the first write, before a second
  chunk after a successful 64 KiB write, and before the flush. PG19
  must reset all children, pin the previous durable snapshot on the same
  service and resume in the next generation. A stale client cannot write
  and the unflushed transaction must be absent.
- With automatic restart disabled, allow the flush but lose the reply
  after publication by crashing the service. Fail allocation while handling
  the client error. A replacement service and new postmaster must recover
  the transaction even though the client saw no success.

After each failure the fixture compares recovered rows against the durable
client log, commits another batch and checks that a further crash preserves
the results without local WAL.

### External failure tests

The [failure fixtures](../../crates/io/tests/service/failures.rs) use real
postmaster ownership. After an online checkpoint whose redo pointer precedes
the checkpoint record, concurrent clients commit rows and sync the returned
IDs to a separate file. The test kills both the postmaster and the service,
reopens the same target, requires crash redo and compares the recovered
rows with that file. A second clean restart must preserve them too.

With the `fault-injection` build only, the test service exits after a
selected operation succeeds but **before** sending its reply. Tests cover
an import chunk and barrier, activation, startup `resume`, a 64 KiB live
write chunk, commit and checkpoint barriers, and segment retirement.
The postmaster must refuse an uncertain startup; an uncertain live write,
flush or removal must cause `PANIC`. These fixtures disable automatic
crash restart so the harness can inspect the stopped cluster.

- Before checkpoint control-file publication, the prior redo segment must
  still exist. After a committed removal, the new redo location must be
  durable and the obsolete file absent.
- The transaction whose durable flush reply was lost is present after
  recovery even though the client received no success. Treat its outcome
  as unknown until checked, not as permission to replay it.
- A separate case kills the service with a backend already attached.
  Recovery under a replacement service must retain all acknowledged rows.

The fixtures also interrupt recovery itself on converted clusters:

- **Redo:** The test adapter exits the startup process on a page read
  once PG19's last **applied** record reaches the first batch's flush LSN.
  A large record separates that batch from the next, so the initial
  coverage scan cannot trigger the crash. The service stays up. The old
  client cannot write, the manifest stays unchanged and a fresh generation
  must replay the same snapshot and recover both batches.
- **Missing continuation:** The service exits after flushing a segment
  boundary inside a large record. On successive starts it loses the first
  `OVERWRITE_CONTRECORD` write reply, then the flush reply. The first
  interruption must leave the published image unchanged. The second must
  leave a durable marker that PG19 replays rather than emits again.
  The test checks the preceding segment, marker bytes, zero suffix and
  insertion LSN, then commits more rows and forces another crash restart.
- **Partial switch padding:** With 16 MiB segments and 128 KiB WAL buffers,
  the WAL writer flushes evicted pages while `pg_switch_wal()` is still
  filling the segment. After the first eviction past the switch record, a
  second test backend briefly holds `WALBufMappingLock` in shared mode.
  This prevents further buffer recycling without holding `WALWriteLock`,
  so the test does not depend on which process wins repeated write-lock
  races. The gate ends on fencing or times out after three seconds.
  The service exits after publishing a barrier strictly
  between the complete switch record and the segment boundary. Startup must
  resume at that boundary without submitting any write to the old segment.
  Losing the end-of-recovery checkpoint flush reply before `pg_control`
  advances forces the next replay to cross the switch into the new segment.
  The fixture checks that the switch bytes and padding coverage are unchanged,
  then commits more rows and verifies both batches after immediate shutdown.

These are process-failure tests, not a power-loss durability proof.

### Group commit and flush-only barriers

The [cutover workload](../../crates/io/tests/service/failures.rs) runs with
`synchronous_commit=on` for every `wal_sync_method` listed by PG19 in
`pg_settings`. An independent IPC client observes published snapshots.
Only the uninstalled [test adapter](../../crates/core/src/external.rs)
provides the SQL probes used in this disposable cluster.

- After a checkpoint, four concurrent inserts must need fewer than four
  new service snapshots. The final receipt must match PostgreSQL's insert
  and flush positions. The test also checks for a partial-page rewrite.
- In one backend, run PG19's `XLogBackgroundFlush()` twice with new WAL
  between calls. The first pass flushes; the second writes complete pages
  below the time and size thresholds. Verify that write is ahead of flush,
  then reload `wal_writer_flush_after=0` to wake the WAL writer. Require
  exactly one new snapshot through the backend's write end. The adapter
  counts a WAL writer barrier only if no intervening write or flush occurred.
- Switch segments to align the 128 KiB WAL ring. A 96,000-byte message
  must split a batch across IPC requests. A 350,000-byte message must
  cause buffer eviction, measured by `pg_stat_wal.wal_buffers_full`.
  Commit four more rows, stop PostgreSQL immediately and kill the service.
  After each restart compare all rows to the separately synced client log.

### Incomplete versus corrupt WAL

Two [converted-cluster tests](../../crates/io/tests/service/failures.rs)
use the same PG19 logical message after a checkpoint and a batch of
acknowledged commits. They prepare specific images while both PostgreSQL
and the service are stopped. This is test setup, not a repair procedure.

- **Incomplete payload:** Capture an unacknowledged write before undo,
  reopen the store and publish only the first 1 KiB of the record. Startup
  must choose the preceding complete record's end (`I < F`). Lose the
  first recovery flush reply to inspect the replacement before later writes
  can hide stale bytes. The entire preceding prefix must match, and both
  the new receipt and written coverage must stop at the aligned end of the
  replacement record. The rest of the page must be zero, including bytes
  previously occupied by the fragment. Restart, commit another batch and
  check both batches against the client log after another crash.
- **Corrupt complete record:** Finish the message, commit another batch
  and republish the image with only the message CRC changed. Storage
  checksums remain valid. PG19 must identify the damaged record at its
  exact LSN and fail before `resume`, leaving the entire WAL segment,
  including the later commits, and the manifest unchanged.

### Recovery-only IPC test

`just recovery-test` builds a separate, uninstalled [adapter](../../crates/core/src/external.rs)
with the `recovery-test` feature. It exercises PostgreSQL's **actual**
checkpoint lookup, crash replay, final record read and insertion decision.
The [fixture](../../crates/io/tests/service/recovery.rs) uses disposable
clusters only. It stops a native primary, seeds the external service from
the known WAL range, withholds local segments and surrenders the writer
generation. A standalone coordinator, not the postmaster, owns the service.
It supplies a private one-use handoff tied to the test directory's device
and inode. This is **not** an import or activation mechanism.

The startup process verifies cluster identity and geometry, pins the
snapshot and reads through the [recovery provider](postgresql-wal-api.md#recovery-only-provider).
For crash cases the fixture removes a newly created test relation's file
before recovery. PG redo must recreate it. Reading records without applying
them would not pass. Successful cases require a confirmed IPC `resume`
and a deliberate `FATAL` before insertion, with no new local segment.
The test also rejects leftover local WAL, corrupted records, coverage
gaps, nonzero switch padding and clean-state conflicts before handoff.
One case damages the switch record's CRC before upload, so the storage
checksums pass but PG19 must reject the record rather than skip the segment.

This path modifies the disposable cluster's data and control file during
redo. Never use it on an existing cluster.

### Live IPC test

`just recovery-test` also runs [live writer cases](../../crates/io/tests/service/live.rs).
Only the uninstalled `recovery-test` build accepts the fixture's handoff.
The fixture explicitly requests a [writer](postgresql-wal-api.md#external-writer)
with `PG_WSPD_TEST_LIVE=1` in addition to recovery. The installed extension
does not register either external callback table.

The postmaster publishes the handoff in shared memory. Each WAL process
attaches its own client. Startup pins the recovery snapshot and must
receive the service's `resume` acknowledgement before enabling any write.
The checkpointer can then write the end-of-recovery checkpoint. When
needed, startup emits `OVERWRITE_CONTRECORD` first. The local `pg_wal`
directory has no segments and is not writable during the live test.

The fixture records successful concurrent inserts outside PostgreSQL,
stops the server immediately and requests a new generation from the
surviving service. It verifies the rows after crash replay, then exercises
a fast shutdown, clean restart and smart shutdown. Additional cases
interrupt the service, block manifest publication or exhaust capacity.
The failed request must not succeed or fall back to native files.

The retention case uses three 1 MiB slots and `wal_keep_size=1MB`.
It repeatedly switches WAL and checkpoints, checks the two remaining
physical files against the redo segment and its predecessor, then crashes
with the third slot occupied. With `wal_keep_size` reset to zero on
restart, the end-of-recovery checkpoint must remove two segments and the
next shutdown checkpoint must remove one. Restart uses the retained lower
bound, not the original import location.

The coordinator, not PostgreSQL, still owns the target and issues each
new handoff after the previous postmaster exits. The tests disable
automatic crash restart. They do not implement permanent binding,
automatic cutover or postmaster supervision, and do
not prove power-loss durability.

### External activation design

Use the [core-owned selector](#external-admission-guard) `wal_storage_provider=pg_wspd`
and a dedicated [external service](ipc.md#external-service-protocol).
For an unbound cluster require **both** this selector and `pg_wspd.bootstrap=on`.
Core must reject a missing provider even on first start; an extension-only
GUC could remain an inert placeholder without the preload. The bootstrap
flag authorizes one fresh import, never migration. A completed staging
binding is ineligible even if the cluster now reports a clean shutdown:
the snapshot has no post-bootstrap commits. Use a new `initdb` and a new
target. No runtime mode switch, downgrade or automatic unbind is supported.

The fork checks for external state independently of the selector and
extension. After locking `PGDATA` and loading `pg_control`, the postmaster
resolves the local and service states during
[shared-memory initialization](wal-storage.md#process-initialization),
before launching WAL users. The bootstrap flag cannot override a binding.

| External startup state | Action |
| --- | --- |
| Unbound, valid fresh `initdb` WAL, empty unclaimed target | Import only with explicit authorization; otherwise refuse startup. |
| Unbound, populated or already claimed target | Refuse; never adopt or overwrite it. |
| Staging binding, pending staging import or staging service | Refuse external mode; never reinterpret a staging receipt. |
| Matching pending transition | Reconcile only that transition, never start a new import. |
| Bound, matching initialized store, no local segments | Acquire ownership and recover normally, even if the flag remains on. |
| Missing service, lost store, unexpected segments, inconsistent or unverifiable state | Refuse startup without fallback or automatic cleanup. |

### Import and activation

Two filesystems cannot commit together. Use a unique conversion ID, an
immutable source inventory and ordered, checksummed phase records. Sync
each replacement file, rename and parent directory before advancing. Hold
the data-directory and target locks; do not launch children mid-conversion.

1. **Pending.** Validate fresh timeline-1 shutdown WAL with the native
   bootstrap reader. Record the control checkpoint, segment identities,
   sizes, checksums and validated range, distinguishing recycled files
   from valid bytes. Refuse gaps, `.partial` or unexplained files. Publish
   the [local guard](#additional-requirements-before-external-activation)
   before any removal. Reserve the empty store and persist the matching
   pending identity and generation on both sides before uploading.
2. **Verified.** Only the importing postmaster may write the agreed
   range into zero-initialized segments. Flush and read it back byte-for-byte,
   verify the remaining space is initialized, then decode through the
   exact shutdown end over IPC. Persist the verified end and checksum on
   the service, then locally. All native segments are still intact.
3. **Retiring.** Durably record intent locally before the first unlink.
   From this point forward only the verified store can supply WAL. Remove
   only inventoried, unchanged segments, including unused preallocations;
   sync `pg_wal` and verify no segments remain. Keep `pg_control`,
   `pg_wal`, `archive_status` and `summaries`. Persist local retirement.
4. **Active.** The service commits the binding against that retirement
   receipt, then the postmaster durably marks the local binding active.
   Enter read-only recovery, **not** normal writing. The import end is
   the first barrier position, never a file length or permanent ceiling.

On interruption, reacquire [exclusive ownership](#binding-and-ownership).
Before retirement, verify every source and the accepted upload prefix.
During retirement, revalidate the entire durable import before continuing;
only inventoried removals are explainable. An active service and matching
retired local receipt can finish local activation without another upload.
Permit only these ordered phase differences for the same conversion.
Missing records, mismatched IDs, changed files or an uncertain store block
startup. Never roll back to native WAL or infer completion from an empty
directory. Never remove external state to retry a failed startup.

## From native initialization to external writes

The same sequence applies after cutover, clean shutdown, a crash during
redo, or a postmaster shared-memory reset. The store is **current because
every post-cutover write goes there**, not because restart copies `pg_wal`.

```text
postmaster    start(active binding) -> generation G, segment snapshot S, ticket
startup       read checkpoint and redo pages from S; PostgreSQL determines I
startup       resume(G, S, protect_before=I, ticket) -> write grant for G
PostgreSQL    initialize WAL buffers at I; emit any required recovery WAL
WAL users     write segment offsets; flush before publishing durable progress
next startup  new generation, latest published images; no native segment lookup
```

1. **Freeze the files.** Revoke and drain the prior generation, reconcile
   [durable removals](wal-storage.md#durable-segment-removal), undo unpublished
   writes and verify the retained images even if the service survived
   PostgreSQL. Pin snapshot `S` and the service incarnation in shared
   memory. Do not require the original bootstrap segment after retirement.
   The binding identifies the store, not the end of WAL.
   Only startup may redeem the ticket. Early auxiliary processes may
   attach but cannot write.
2. **Locate the checkpoint.** In [InitWalRecovery](../../postgres/src/backend/access/transam/xlogrecovery.c),
   use local `pg_control` to locate the checkpoint **in the service**.
   Require the expected timeline, system ID, geometry, checkpoint payload
   and a retained redo pointer. Validate any earlier `XLOG_CHECKPOINT_REDO`
   record. A clean startup requires a shutdown checkpoint with no subsequent
   WAL, not a checkpoint at physical EOF. A dirty cluster must replay even
   when its last checkpoint was a shutdown record. Never skip later writes
   based on the checkpoint type alone or tolerate missing required WAL.
3. **Replay.** Route checkpoint lookup, `PerformWalRecovery`, prefetch,
   `FinishWalRecovery` and evidence reads through the same
   [segment page source](postgresql-wal-api.md#external-dispatch).
   PG19 applies records from the checkpoint's redo position, which can
   precede the checkpoint itself. Require replay through the checkpoint
   and all required consistency points. Local data-directory sync and
   redo's WAL-before-data checks still apply; redo cannot modify `S`.
4. **Resume.** PostgreSQL [validates the stop](#validating-the-end-of-wal)
   and chooses `I`, not necessarily its last complete record end. Require
   the [write grant](ipc.md#external-service-protocol) for `S`
   and `I` before initializing insert, write and flush progress. This
   changes permission, not files. On a partial page retain exactly the
   verified prefix before `I`; at a missing continuation start a new page
   and let PG19 emit and flush `OVERWRITE_CONTRECORD` first.
5. **Open for writes.** Preserve PG19's startup-only insertion phase.
   [Mark the cluster for replay](#startup-wal-after-a-shutdown-checkpoint)
   before startup can flush a parameter change. All subsequent WAL, including
   recovery actions, checkpoints and shutdown, uses the
   [external write path](wal-storage.md#write-and-commit-path).

If `pg_control` says `DB_SHUTDOWNED` but the snapshot contains later WAL,
stop before `resume` without modifying the snapshot. The startup marker
prevents a new conflict; it does not authorize discarding WAL or repairing
an existing conflict.

If `resume` or its reply is interrupted, abort startup. A new owner must
pin the published images and replay again. Until the first post-recovery
barrier publishes a successor, the same fragments must lead PG to the
same missing page. Never reuse the old ticket. A crash after durable WAL
but before a local checkpoint update replays from the older valid
checkpoint; the service retains its WAL. After the control-file update,
interrupted cleanup can leave extra old segments. Rebuild removal accounting
from confirmed retirements, not the last checkpoint's proposed cutoff.
Never remove a segment just because replay passed it.

Route required server reads through the provider and explicitly reject
[unsupported consumers](../deferred.md) rather than letting them see empty
local storage. Copying `PGDATA` alone is not a backup. See
[archive, restore and backup](wal-access-paths.md#archive-restore-and-backup)
for the later recovery paths.

## Binding and ownership

### Implemented for staging

The [ownership service](../../crates/io/src/ownership.rs) checks the IPC
node's process ID, the physical `PGDATA` directory via `/proc/PID/cwd`,
and `postmaster.pid`. It pins the owner with a Linux pidfd and records
the boot ID, PID and process start ticks for restart checks. A lost port
or a timeout does not release a live owner's claim. This is fencing for
cooperating processes on one host, not authentication against other
programs running as the database user.

The [binding](../../crates/protocol/src/stage.rs) contains the cluster
system ID, generated store ID, device and inode, WAL geometry, timeline,
snapshot range and checksum, import token, generation and transition ID.
The service additionally records the target directory identity. Both
sides use CRC-protected records and sync the file, rename and directory.

1. The service serializes requests and rejects stale bindings, copied
   directories and competing owners before changing state. It fences
   the old generation and durably records the previous and proposed
   bindings before returning a grant.
2. The postmaster publishes the grant locally and confirms it. The service
   checks the on-disk binding and commits the matching transition before
   admitting clients. A backend crash reset explicitly surrenders the
   previous generation to the same service after old children exit.
3. After owner death, a pending proposal with the old binding still on
   disk can be reissued unchanged. If PostgreSQL already published the
   proposal, advance from that generation rather than reusing it. Any
   other mismatch blocks startup. A service restart requires a new
   postmaster; existing clients cannot switch server ports.

### External admission guard

The fork checks for `global/pg_wal.guard` and `global/pg_wal.binding`
independently of provider support. Neither is a staging receipt. The
[server](../../postgres/src/backend/access/transam/waladmission.c)
checks after locking the data directory and reading `pg_control`, including
on shared-memory reset. Bootstrap mode checks before initializing storage.
The default `wal_storage_provider=native` refuses **either** file, even
if empty or damaged. The fork's `pg_resetwal`, `pg_rewind` and `pg_upgrade`
also refuse either file before mutation, including in rewind sources and
both upgrade directories. Stock binaries do not have these checks.

`wal_storage_provider=pg_wspd` requires a provider-enabled build and
postmaster startup. The fork checks for paired metadata, validates the
guard if present and enforces the [startup profile](../design.md#external-mode-admission).
After preload, it rejects both missing registration and native-only API v3
before staging can claim a target. **No production path creates these
files or admits external startup yet.** The [import test](#postmaster-import-test)
stops at Verified; the [cutover test](#postmaster-cutover-test) proceeds
through Active. Reloads cannot
turn off `fsync` or enable WAL summarization or slot synchronization
while the external selector is active.

The 72-byte guard uses native byte order like `pg_control`: eight bytes
`PGWALG01`, five 64-bit words (system ID, two conversion ID words, two
store ID words), then six 32-bit words (provider ID 1 for `pg_wspd`, phase
1 through 4 in [conversion order](#import-and-activation), WAL segment
size, WAL block size, timeline and CRC32C of the preceding 68 bytes).
Only the pending phase may omit the store ID. Test fixtures exercise
this format; never construct metadata by hand to authorize a conversion.

### Additional requirements before external activation

Keep the detailed generation and transition record in `global/pg_wal.binding`.
Verify it against the guard and the service before admitting a cluster.
Do not change the native `pg_control` layout. The guard remains after activation.
Deleting both records or rolling back a store outside this protocol is
unsupported; the guard is not protection against administrative tampering.

Only the matching provider may reconcile a pending bootstrap. Reject missing or
mismatched provider, store, system identifier or WAL geometry. An active
cluster must not contain `standby.signal`, `recovery.signal`, `backup_label`
or local WAL segment files, including `.partial` files. Fail before
recovery; never import unexpected files or delete them automatically.

For the same-host prototype, register the physical data directory
(filesystem and directory identity) with the store at import. A copied
binding is not sufficient authority, even if its generation is current.
Relocation and restoring a copy in place are unsupported. `postmaster.pid`
alone cannot protect a store shared by two different directories.

- Serialize `start` at the service. Check the registered directory and
  expected generation against durable store state. Reject stale bindings
  and competing live owners without disturbing the current writer. Verify
  postmaster liveness using a process identity that survives PID reuse;
  a timeout or lost IPC connection is not proof of death.
- Allow transfer only after verified owner exit or explicit surrender by
  the same postmaster after its old children have exited during crash
  restart. Fence the old generation and drain outstanding I/O before
  exposing the recovery snapshot. If ownership is uncertain, refuse startup.
- Persist a monotonically increasing generation in both the store and
  binding. Record a pending transition with the old and new generations
  and a unique transition ID before updating the binding. Durably replace
  the binding, then commit the matching transition in the store before
  admitting clients. After interruption, finish only a verified matching
  transition for the registered directory; never accept an arbitrary
  out-of-date binding or roll the counter back.

## Validating the end of WAL

**PostgreSQL decides where WAL ends.** Its reader works on the same
immutable snapshot throughout replay and verification. Segment size says
which offsets are addressable. The last barrier `F` says which flush was
acknowledged. Neither says which record is last. File reads can return
initialized zeros beyond `F`; zero bytes alone do not establish EOF.

Preserve the failed decoder position through `FinishWalRecovery()`.
Recheck the last complete record, CRC, page headers, previous-record links
and insertion-page prefix against `S`. Use integrity-checked coverage to
distinguish real record fragments from unwritten space, including split
headers and continuations. Require every intervening byte to be accounted
for by records, alignment, headers or PG-defined padding. Never treat an
unexplained gap inside a promised flush or before later WAL as a normal end.

| PG19 observation | PostgreSQL's decision |
| --- | --- |
| Complete records followed only by unused space or an unallocated next segment | Resume at the normal aligned end. |
| Complete `XLOG_SWITCH` with only part of its padding written | Follow [PG19's switch rule](../../postgres/src/backend/access/transam/xlogreader.c) to the next segment boundary. Validate the remaining padding against the initialized file image. Continue reading if the next segment exists; otherwise `I` is that boundary, even when `I > F`. |
| Provably incomplete final header or payload | Require that the available header or its validated length needs bytes beyond the last written fragment, with no later WAL. Use PG's insertion point, even when `I < F`. Preserve `missingContrecPtr` and `OVERWRITE_CONTRECORD` semantics for interrupted continuations. |
| Invalid complete record, missing required bytes, corrupt file, changed snapshot, short I/O or ambiguous stop | Fail before `resume`. A CRC error or a missing-continuation pointer alone never authorizes replacement. |

Never move behind a required consistency point or discard a complete
record. The [v3 evidence helper](postgresql-wal-api.md#recovery-evidence)
rejects a logical record end beyond its supplied byte limit. The external
reader supplies the coverage-derived end, extended to a switch boundary
only after verifying the switch record and zero padding. It never passes
the flush receipt as a general byte limit. The service needs no switch-specific
operation or record decoder. Only later [offset writes and barriers](wal-storage.md#crash-safe-offset-writes)
can replace an incomplete suffix or publish a new segment.
