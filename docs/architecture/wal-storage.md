# WAL storage and durability

In [external mode](../design.md#storage-boundary), the service owns WAL
segments. A successful `write` transfers bytes to the service; a successful
`flush` makes them recoverable. Both operations are part of the
[initial provider contract](postgresql-wal-api.md#initial-provider-contract).

## Standalone POSIX store

**Implemented prototype, not the external contract.** Standalone and
staging mode use a contiguous append cursor, prefix manifest and bounded
reads. The [external design](#external-segment-semantics) keeps the raw
segment layout but replaces these rules with file-offset I/O.

The [storage library](../../crates/storage/src/lib.rs) implements the byte
store independently of PostgreSQL. A [separate IPC service](ipc.md)
owns one instance of the library. PostgreSQL decodes complete records. The service
manages [staging ownership](recovery.md#binding-and-ownership) separately
from the storage engine. PostgreSQL still delegates to native files.

`WalStore::create` requires a new directory on a local filesystem. The
caller supplies a unique store ID, system identifier, timeline, PG19 WAL
block and segment sizes, starting LSN and logical byte budget. `open`
requires the same configuration and never initializes a missing store.
Both take a nonblocking exclusive directory lock. Keep the directory
private and stationary; the lock coordinates cooperating owners only.

| Operation | Observable behavior |
| --- | --- |
| `write(lsn, bytes)` | Accept only the next nonempty, segment-local range. Reject gaps, overlaps, overflow and capacity exhaustion before mutation. |
| `read(lsn, out)` | Read exactly, including across blocks and segments, through `written_end()`. `UnexpectedEof` means past the known tail; a missing segment, short stored data or a failed checksum is `InvalidData`. |
| `flush(through)` | Reject positions outside the written range. Already durable requests are idempotent. A new barrier publishes all accepted bytes and returns the actual exclusive durable end. |
| `resume(recovery)` | Recheck a fixed durable snapshot. Only a trusted recovery coordinator with evidence of an incomplete final record can shorten it. |
| Drop and reopen | Drop never commits. Rebuild the index and set both ends to the validated manifest boundary. Never infer durability from file length. |

### Native segment layout

The [segment format](../../crates/storage/src/format.rs) stores raw WAL
in a private `pg_wal` directory, separate from the server's `PGDATA`.
For example, with 16 MiB segments on timeline 1:

```text
store/
  manifest
  pg_wal/
    000000010000000000000001
    000000010000000000000002
```

Names follow PostgreSQL's [XLogFileName](../../postgres/src/include/access/xlog_internal.h):
eight uppercase hexadecimal digits each for timeline, high 32 bits of the
LSN, and segment index within that 4 GiB range. Each file has the configured
segment length. WAL bytes go at `lsn % segment_size` without framing or
embedded storage checksums. Unwritten space reads as zero and may be sparse.
Capacity counts retained WAL payload, not filesystem allocation.

The engine does not synthesize WAL headers or records. With complete
PostgreSQL input, `pg_waldump` can read the recovered files directly.
Do not point PostgreSQL at the store as a data directory. The store does
not support live file readers, recycling or upgrading version 1 framed
stores. Reopen rejects the old format without modifying it.

### Append durability and recovery

1. Before the first append to a published partial segment, save its
   durable end and the preceding bytes sharing the final WAL block or
   4 KiB sector, whichever is larger. Sync `tail.next`, rename it to
   `tail` and sync the store directory before modifying the segment.
   An aligned append still records the boundary for suffix cleanup.
2. Sync completed segments before switching files. At the barrier sync
   the active segment and `pg_wal` directory before writing `manifest.next`.
   The little-endian manifest contains the version, configuration, durable
   end, CRC32 of the raw retained prefix and its own CRC32. Store IDs that
   fit in 64 bits retain the 68-byte v2 format. The 76-byte v3 manifest
   adds the upper 64 bits of a wider store ID before the manifest CRC.
3. Sync the new manifest, rename it to `manifest` and sync the store
   directory before retiring the tail journal and acknowledging. An
   uncertain I/O failure fences the handle until reopen.
4. [Recovery](../../crates/storage/src/recovery.rs) ignores a journal older
   than the published end. For a matching journal it verifies the entire
   reconstructed prefix against the manifest **before** replacing the
   partial segment with its valid bytes and a zero suffix. Remove only
   unpublished segments in the store's timeline and range. Sync `pg_wal`
   before removing the journal so recovery can itself be interrupted.
   Never shorten the published prefix to work around corruption.

The prototype retains all published WAL. Restart scans the durable bytes
and rebuilds an in-memory CRC32 index per protected block for live reads.
It assumes a local filesystem with directory locking, atomic rename,
file/directory sync and no torn writes beyond the protected unit.
The [crash tests](../../crates/storage/src/crash_tests.rs) cover process exit
before and after publication, not power loss.

### Recovery tail publication

This describes the existing append-store experiment only. Its record-aware
tail cut is **not** the proposed external `resume` operation.

[`WalStore::resume`](../../crates/storage/src/resume.rs) rejects a changed
timeline, stale durable end, outstanding writes or inconsistent insertion
positions. It checks every protected block and the published manifest.
For a complete prefix the insertion point must equal the durable end.
This is the only case used by [fresh startup](recovery.md#fresh-checkpoint-startup).

The library also accepts explicit [incomplete-record evidence](recovery.md#validating-the-end-of-wal)
from a trusted caller. The caller must already have validated the checkpoint
and preceding records. The store cross-checks the partial header, available
record bytes and any additional page headers using PG19's native layout
with 8-byte alignment. A record that fits cannot be treated as incomplete.
For an interrupted continuation the insertion point must be the missing
page, not the last complete record end. Only PostgreSQL can emit the
subsequent `OVERWRITE_CONTRECORD`.

1. Save the superseded bytes (at most one WAL page) as
   `superseded.<insert>.<old-end>.<index>` outside `pg_wal`. Sync the file
   and directory without replacing previous copies.
2. For a partial segment, persist a tail journal at the new insertion point.
   The old manifest ignores this earlier journal. No active bytes change yet.
3. Publish the shorter manifest by atomic rename and directory sync. Run
   normal recovery under the same lock to reconstruct the retained segment,
   zero unused space and remove unpublished segments. A crash before or
   after publication selects the old or new prefix by manifest alone.

Archives are not reclaimed or charged to the active WAL byte budget.
Physical I/O failures fence the handle. The PG19 [evidence helper](postgresql-wal-api.md#recovery-evidence)
and incomplete-record publication are tested separately. No IPC mode
accepts an incomplete-record transition yet.

## External segment semantics

**Implemented in the [SegmentStore library](../../crates/storage/src/segments.rs)
and [external IPC service](ipc.md#external-service-protocol), with
[live PG19 tests](recovery.md#live-ipc-test).** A handle is scoped to one
timeline. Callers select a segment number and byte offset; PostgreSQL
will interpret the bytes. The staging store cannot be opened as this format.

| File operation | Service behavior |
| --- | --- |
| Create | On first authorized write, create a full `wal_segment_size` segment initialized to zero. Sparse storage is fine if unwritten bytes reliably read as zero. Never recreate a missing published file. |
| Read | Return the exact in-segment range, including initialized zeros beyond the last write. A read never creates a file. Distinguish an unallocated next segment from damage to an existing one. |
| Write | Replace bytes at the specified offset, preserving the rest. Allow overlaps, page rewrites and nonadjacent offsets; reject out-of-bounds requests, stale owners and changes to protected bytes. |
| Sync | Publish a crash-consistent version of all earlier dirty ranges and segment metadata across clients. An acknowledgement covers the requested PG flush position, not an inference from the largest offset touched. |
| Remove | Retire the oldest segment only on PostgreSQL's explicit request. Unlink it and sync the directory before reusing capacity. |

`SegmentStore::create` requires a new directory, a segment-aligned starting
LSN and capacity for at least one whole file. Charge the full segment size
even for sparse allocations; reserve additional disk space for metadata
and undo. Allocate segment identities consecutively, but allow nonadjacent
offsets within them. `read` returns written spans clipped to the requested
range in segment offsets. `NotFound` identifies the unallocated next
segment, never a missing file inside the inventory.

`create`, `open` and `recover` return the store to read-only state. After
revoking the previous writer, a surviving service can call `recover` without
dropping the directory lock. `resume(snapshot_id, protect_before)` permits
one write handoff; only the caller can attest to generation, ticket and
record validity. `write` compares and skips any protected prefix. A nonzero
zero-suffix length must reach exactly the end of the final WAL page.
`flush(through)` publishes all dirty images, not just the bytes before
`through`. It protects bytes before the requested position; it does not
prove the caller supplied every intervening WAL record.

Keep three quantities separate:

- `S` is a durable snapshot: retained bounds, segment identities, versions, checksums and
  coverage distinguishing bytes written by PG from initialized zero space.
  Both are readable. A stored zero byte is not evidence of unused space.
- `F` is the logical LSN covered by a successful PostgreSQL flush barrier
  in that generation. It is neither physical EOF nor a record boundary.
- `I` is the insertion LSN chosen by PostgreSQL during recovery. It can
  precede `F` for an incomplete tail or exceed it after a segment switch.
  `resume` grants write ownership; it does not resize files, create padding,
  rewind a manifest or set the old generation's flush receipt to `I`.

For example, in a 16 MiB segment a complete switch record near 4 MiB
can be durable with writes through only 8 MiB. The rest of the existing
file already reads as zero. [PG19 advances to 16 MiB](recovery.md#validating-the-end-of-wal)
and writes offset zero of the next segment. No service-side switch
parser, synthetic append or special flush of the unused 8 MiB is needed.

## Write and commit path

**Implemented in the [live test adapter](recovery.md#live-ipc-test).** Once [recovery hands off](recovery.md#from-native-initialization-to-external-writes)
at `I`, the first physical write may start **before** `I` on the same
page. New logical WAL starts at `I`. There is no native write,
local spool or asynchronous forwarding step. The service is the sole
destination for every backend, auxiliary process and shutdown writer.

1. PostgreSQL waits for insertions to finish and serializes writers with
   `WALWriteLock` as today. A backend, WAL writer or checkpointer may do the
   work for other processes. There is no IPC per inserted record.
2. Address the physical batch at `B = segno * segment_size + offset`.
   Check `B <= start_lsn < end_lsn <= B + nbytes` without overflow.
   Copy the stable image `[B,end_lsn)`, including the unchanged page prefix,
   not just `[start_lsn,end_lsn)`. If progress moves from byte 300 to 500
   on a page, PostgreSQL may rewrite bytes 0 through 499 at the same offset.
   Only 200 bytes advance logical progress. Never copy concurrently changing
   buffer bytes past `end_lsn`. For a partial final page, explicitly reset
   its unused suffix to initialized zeros in the same batch, so old fragments
   cannot reappear after recovery. Include actual page headers and switch
   padding supplied by PG. Split at ring, segment and 64 KiB IPC boundaries.
3. The extension copies each range into a bounded shared-memory loan and
   waits for exact offset and length acknowledgements. The service owns
   accepted bytes and never retains PostgreSQL buffer pointers. PostgreSQL
   must account for every required range; a later write cannot prove that an
   earlier request succeeded.
4. At a segment boundary or requested flush, core asks the provider to
   flush through the **actual** write end it intends to publish. A different
   process may issue this barrier from the one that wrote the bytes.
   Only after success may core advance the flush position and wake waiters.

PostgreSQL preserves `flush <= write <= insert`. Initialize progress at
the validated `I` backed by `S`; every subsequent flush advance needs a
matching barrier in this generation. A page's physical end cannot advance
logical progress. This protects both synchronous commits and the WAL-before-data
rule for dirty buffers. `synchronous_commit=off` retains PostgreSQL's usual
loss window; an IPC enqueue is never a durable acknowledgement. Require
`fsync=on` in external mode. Local `wal_sync_method` optimizations must
never skip a provider barrier.

### Checkpoint and shutdown ordering

Keep PG19's data-page sync and checkpoint algorithm. A dirty buffer cannot
reach disk ahead of the required service barrier. Flush the checkpoint
record through its actual end before publishing its pointer and copy in
local `pg_control`. A crash before publication therefore leaves an older
usable redo point, not a pointer into unflushed WAL. Retain everything
needed by that earlier checkpoint until the new one is durable. Then apply
[PG19's retention cutoff](wal-access-paths.md#checkpoints-retention-and-recycling).
Segment switches trigger checkpoint scheduling, not permission to delete.

On smart or fast shutdown, retain the service and clients through the
shutdown checkpoint barrier, durable `DB_SHUTDOWNED` update and any
post-checkpoint removals. Only then release ownership. Immediate shutdown,
service loss and process crashes do not publish a clean shutdown or
implicitly flush a pending tail.
The next [generation](ipc.md#external-service-protocol) recovers
from the manifest, not the last in-memory write acknowledgement.

## Service and persistence

Start with one ordered writer and a private POSIX-backed store outside
`PGDATA`. Key segments by cluster system identifier, timeline and segment
number. Negotiate protocol version, WAL block and segment sizes, store ID
and service incarnation. Bind each request and reply to the server
generation and request ID. Use one client per PostgreSQL process, not a
connection inherited across `fork()`. Keep PostgreSQL APIs out of the
protocol and storage engine. A later SPDK backend must pass the same tests.

### Crash-safe offset writes

The [offset engine](../../crates/storage/src/segments/journal.rs)
uses alternating `WSPDSEG5` manifest slots separate from the append-store
manifest. Each payload records the device and inode of the undo file
and each segment, one segment checksum per `max(wal_block_size, 4096)`
bytes and sorted written spans. The prototype limits the serialized
manifest to 64 MiB. Recovery
reads only a reconciled snapshot and ends before live writes begin. Live
reads see accepted writes. No other process may read the private store
directly while it is active.

1. `resume` adopts the recovery baseline `S` and protects retained bytes before `I`.
   An overlapping write must match the protected portion byte-for-byte.
   PG may replace an incomplete suffix only after [validating the stop](recovery.md#validating-the-end-of-wal).
   Each successful barrier extends protection in the **current** generation.
2. Before first modifying a published block since the last barrier, verify
   and save its complete preimage, including for initialized-zero blocks.
   Protect at least the WAL page or storage write unit, whichever is larger.
   Record new-file creation intents too. Bind each undo batch to the manifest
   version and sync the journal file before changing any affected block.
   Never replace a preimage with a later unflushed rewrite.
3. At a barrier, sync all dirty segments. If any segment is new, sync
   `pg_wal` once after those files and before manifest publication. Sync the
   next manifest slot with inventory, coverage, block checksums and barrier
   receipt, then sync its publication record before acknowledging or
   reusing the journal. A same-offset rewrite is dirty even if the
   largest offset did not change. Never skip it based on LSN equality.
4. On restart or ownership change, reconcile before granting any reads.
   With the old manifest, restore protected blocks and undo only journaled
   creations. Verify the reconstructed image and sync files and directories
   before clearing undo state; repeating recovery must be safe. With the
   new manifest, ignore the superseded journal. Reject ambiguous metadata,
   missing or short published files and any unexplained checksum failure.
   Never infer initialization from a filesystem hole.

A crash must expose the old or new image, never a mixture across pages or
segments. A lost reply may leave the new image durable. This is atomic
barrier publication, **not** atomic insertion of a whole WAL record.
`SyncDataDirectory()` cannot provide this guarantee for an external store.
The prototype syncs each undo batch and scans all retained images
on recovery. [Subprocess tests](../../crates/storage/src/segments/crash_tests.rs)
exercise process death and interrupted rollback, not hardware power loss.

For live writes, the service uses `fdatasync` for undo slots within the
allocated journal and segments already in the published inventory. This
persists data and the mappings needed to read it, including newly written
sparse blocks. Recovery does not depend on inode timestamps. The service
still uses `fsync` on undo creation and growth, on each new segment's
first barrier, on restored segment data and on changed directories.
Existing-file rewrites and receipt-only advances still open `pg_wal`
without following symlinks but skip its `fsync`: they change no names.
Retirement and recovery retain their own directory syncs. The
[matched comparison](../benchmarks.md#data-sync-for-existing-files)
changes the sync method, not the number or order of barriers.

### Alternating manifest slots

`WSPDSEG5` requires a fresh disposable cluster and an empty target.
`WSPDSEG2` through `WSPDSEG4` are rejected before reconciliation; there is
no upgrade path. Creation allocates `segments.0` and `segments.1` in
64 KiB extents, initializes the first snapshot in slot 1, and syncs the
files and their parent directory. Each slot can grow independently to
64 MiB. Its 8-byte header holds the little-endian JSON length and CRC32.
Bytes left over from a longer previous payload are not part of the record.

For snapshot `N`, overwrite slot `N % 2` and `fdatasync` it. Only then
overwrite and `fdatasync` the 40-byte publication record (`segments`).
It contains `WSPDSEG5`, the 128-bit store ID, 64-bit snapshot ID, payload
CRC32 and record CRC32. This record is a durable **lower bound**, not
permission to fall back to whichever slot still parses. No rename or
store directory sync is needed per data barrier. The independent retention
record still uses atomic rename and directory sync.

On open or ownership reset, stabilize both slot files before replay.
Validate each complete payload's configuration, slot parity and inventory.
Two valid slots must have consecutive IDs and the same undo file identity.

- If the next write was interrupted and its slot fails checksum validation,
  the remaining slot must match the publication record exactly. Losing the
  acknowledged slot is fatal, even if undo could reconstruct the older one.
- A complete next payload can survive without an acknowledgement. Its WAL
  was synced before the payload write, so advance the publication record
  before reconciling undo. Never select by WAL position: a rewrite can
  change the image without changing the receipt.
- A torn publication record is repairable only with both consecutive
  slots intact, a failed record checksum, and bytes consistent with a mix
  of those two records. A valid but unrelated record is rejected.

Recovery syncs the selected publication record before touching undo. As
before, verify every retained segment before permitting reads. The
[matched comparison](../benchmarks.md#alternating-manifest-slots) measures
the change in publication cost, not power-loss behavior.

### Reusable undo journal

The store uses a single [undo file](../../crates/storage/src/segments/undo.rs)
named `undo` for both preimages and creation intents.

Creation preallocates 1 MiB with `posix_fallocate` and syncs the file and
its parent before publishing the initial manifest. The file grows in 1 MiB
extents as required. A slot is two write units. The first holds a complete
preimage; the second holds a header **only at the start of a batch**.
Writing a continuation never touches its header unit, even when reusing
slots from an older snapshot. At most one slot per retained unit is needed;
a new segment needs just its creation intent. Budget up to twice the
whole-segment capacity for the journal **in addition to** the segment files.

Each 48-byte little-endian header contains the 128-bit store ID, 64-bit
snapshot ID, starting slot and base block LSN, a 32-bit mask and a CRC32
of those fields. Bit `i` selects the unit starting `i` units after the
base. Only first modifications set bits. Pack the selected preimages in
consecutive slots in increasing bit order. A zero mask denotes a one-slot
creation intent at the start of a segment.

The writer verifies all affected units before changing any in the batch.
One 64 KiB IPC write fits in a batch even when unaligned (one extra unit).
Larger direct storage calls use bounded batches. Write the continuations,
then the first preimage and header, and sync the journal once before
writing any segment bytes in that batch. Rewrites using only already
protected units need no new undo sync.
Only after the next manifest slot and publication record are durable can it
reset the in-memory cursor. No undo files are renamed, unlinked or truncated
on the live flush path. A shorter subsequent batch can leave older slots,
including records for retired segments. These are not retained WAL and are
not securely erased.

Recovery stabilizes the observed manifest and undo file before replay. It
requires contiguous current-version batches, checks store and slot identity,
rejects duplicate preimages, and ignores valid older headers. Before replaying
a batch, check **all** its preimages against the published segment checksums.
An interrupted final append can leave a torn header or multiple incomplete
preimages in any persistence order. Discard that batch only if no later
current header exists and verification of every retained block and the
inventory succeeds after replay of the earlier batches. A damaged last
batch cannot excuse a missing preimage needed to reconstruct the snapshot.

Rollback can resume writing under the **same** snapshot ID. After restoring,
verifying and syncing the complete inventory, recovery truncates and syncs
the journal if it saw current records or a torn tail. A crash before that
reset can repeat rollback; the next writer preallocates space again on
demand. With only older or unused slots, recovery preserves the allocation.
See the [matched measurements](../benchmarks.md#batched-undo-synchronization).

### Durable segment removal

Separate **logical retirement** from physical unlink. On one timeline,
persist the first imported segment and a monotonically advancing oldest
retained segment `L`. Initialize `L` at import. Bind this checksummed
retention record to the store and timeline. Keep it independent of the
data manifest so cleanup cannot commit concurrent unflushed writes or
invalidate their undo journal. The manifest and retention record together
define the recovery snapshot.

The POSIX engine requires a `retention` file (`WSPDRET1`, 128-bit store
ID, 32-bit timeline, 64-bit imported and retained segment numbers, CRC32;
little-endian integers). It refuses older `WSPDSEG1` targets rather than
assuming an absent record means no retirements. Use a new disposable
target. Only the retained bound changes on removal; the data version
and barrier receipt do not. Undo keys remain absolute block LSNs.

1. Serialize `remove(tli, L)` with writes, barriers and ownership changes.
   Require a published, unpinned segment whose end is at or before the
   protected write boundary. Never retire a dirty segment, the current
   writable segment or one needed by undo.
2. Atomically publish `L + 1` by syncing the replacement record, renaming
   and syncing its directory. Only now acknowledge logical retirement.
   Reads below the new bound report removal; writes cannot resurrect a
   retired identity. Later manifests can omit retired entries.
3. Unlink the retired file and sync the segment directory, or privately
   recycle it. Count space as reusable only after reclamation. Before
   publishing a recycled allocation under a new identity, reset its bytes,
   coverage and checksums as for a new zero-initialized segment.
4. Before a new `start`, reconcile both records under the target lock.
   With the old bound the file must still exist. With the new bound finish
   any pending reclamation, even if the old manifest still lists the file.
   Only identities in `[first_imported, L)` count as retired. Missing
   metadata or a missing retained segment is an error.

The current implementation replies only after the unlink and directory
sync. A cleanup failure fences the handle. Reopen to finish cleanup
without moving `L` backwards. Reclamation limits growth but does not guarantee free
space: allow headroom for checkpoint, recovery and journal writes.
Never evict required WAL to satisfy a capacity limit.

## Process initialization

Version 3 uses PG19's shared-memory initialization and a per-process
hook for the [optional IPC probe](ipc.md#postgresql-lifecycle-probe) or
[first-start staging](recovery.md#run-the-staging-prototype). The latter
imports and verifies a fixed snapshot and supplies the
[first shutdown checkpoint](recovery.md#fresh-checkpoint-startup), not live WAL.
Both paths and the [external test adapter](recovery.md#postmaster-cutover-test)
require an independently launched service. [Managed supervision](ipc.md#managed-service-lifecycle)
is a separate proposal.

In the external adapter, on initial
startup and after a shared-memory reset, the
[postmaster](../../postgres/src/backend/postmaster/postmaster.c) completes
the `start` handshake under [startup IPC deadlines](ipc.md#external-ipc-deadlines)
before launching WAL users. On an authorized
[first start](recovery.md#first-start-bootstrap) this includes import and
activation; a shared-memory reset is not permission to import again. The checkpointer
can start before the startup process. Publish the generation and recovery
snapshot in shared memory, not an open IPC client. Close all temporary
transport resources before forking.

The fork invokes the provider initialization hook in
[BaseInit](../../postgres/src/backend/utils/init/postinit.c) alongside
`InitXLogInsert()`, after `MyProc` exists and before any WAL use. This
covers regular backends, autovacuum and background workers as well as
[auxiliary processes](../../postgres/src/backend/postmaster/auxprocess.c)
such as startup, checkpointer and WAL writer. In external mode each WAL user must attach to
the published generation, reserve bounded request buffers and wait
resources, and register process-exit cleanup. Keep them across transaction
boundaries. Initialization failure is `FATAL` before the process can
generate WAL; never defer connection setup to a write callback. Startup
is special: its `BaseInit()` hook does not open an ordinary client. After
core checks the local inventory, startup redeems its one-use ticket before
the first recovery read and keeps that port through `resume`.

The [readiness fixtures](../../crates/io/tests/service/readiness.rs) trace
successful attachments by PID, role and generation, including I/O workers,
background workers and both autovacuum roles. The adapter rejects attachment
inside a critical section. The tests also check:

- Insufficient client capacity stops the postmaster before it claims a
  generation. A stale generation sent by startup, the checkpointer, the
  background writer or the WAL writer produces `FATAL`, not a critical I/O
  `PANIC`. With `restart_after_crash=off`, the test waits for postmaster
  exit and checks the unchanged manifest before restarting. PG19 may
  report readiness before the WAL writer attaches.
- A rejected client backend cannot run SQL. A previously attached session
  still writes a 350,000-byte first record using its original port. PG19's
  per-backend statistics must show one record and buffer eviction before
  that session commits a row. Crash replay must recover that row but not
  the rejected connection's attempted insert.

## Critical sections and failures

The [PG19 writer](../../postgres/src/backend/access/transam/xlog.c) holds
`WALWriteLock` across buffer eviction, commit or background write batches
and their required barriers. It publishes progress only after the callbacks
return successfully. The [Rust writer](../../crates/core/src/external.rs)
checks the write grant and generation fence on entry, checks the fence
between chunks (checkpoint cleanup can run concurrently), and checks again
before returning success. A failed operation returns zero to core. A drop
guard also fences the generation on Rust unwind before `pg_guard` translates
the panic into a PostgreSQL error.

On a normal callback failure, the test adapter fences first, then makes
one best-effort write to standard error before returning zero. Look for
`pg_wspd[PID] external WAL <operation>:` alongside the PostgreSQL `PANIC`.
The line identifies an admission or fencing failure, or gives the I/O error
kind and its message or OS error number. It uses a 512-byte stack buffer,
does not dump the request, and does not enter PostgreSQL error handling.
The diagnostic is not an acknowledgement. It can be missing after an
allocator abort, unwind, process death or stderr failure.

The adapter prepares one PostgreSQL wait set per process at attachment.
Critical and checkpointer waits enable only the [reply socket](ipc.md#external-ipc-wakeups)
and postmaster-death events, with a 10 ms maximum interval to recheck
the response queue and service liveness. They neither reset the backend
latch nor run interrupt handlers. Other backend waits also enable the
latch and check for interrupts. The [failure tests](../../crates/io/tests/service/failures.rs)
pause the service and cancel a backend during a split write. Cancellation
must take effect after the critical wait, without losing the generation.
A separate test induces a Rust unwind outside PG's critical section so
another session can observe the shared fence before the next write panics.

**Allocation review.** [Attachment](../../crates/protocol/src/client.rs)
preallocates a static payload pool and pins the service process and port.
External exchanges check the pidfd and single-server count rather than
allocating a fresh server list. The server rejects a mismatched port before
dispatch; the client verifies the response origin and echoed request.
The [IPC test](../../crates/io/tests/service/external.rs) measured nine
Rust heap allocations for two writes and a flush before this change and
three afterward with iceoryx2 0.10.1. The test caps these requests at three
allocations. Error construction can also allocate. This is **not** an allocation-free path.
Allocator aborts do not unwind or run the fence guard. Instead, PostgreSQL
terminates the other children before resetting shared memory. The service
revokes the previous generation and rolls back unpublished writes before
granting a new recovery snapshot. The [allocator-abort test](recovery.md#allocator-abort-recovery)
checks this path separately from Rust unwinding, including an error after
durable publication. This covers a backend allocation failure, not host-wide
memory exhaustion.

`XLogWrite()` runs in a critical section while holding `WALWriteLock`.
Assert client readiness at entry; missing state is a critical failure.
Callbacks must not use SQL, consult catalogs, generate WAL, unwind Rust
through C, or wait for another PostgreSQL process that might need the lock.
Use the [ordinary IPC deadline](ipc.md#external-ipc-deadlines) for live WAL
writes and flushes. Respect interrupt holdoff and detect postmaster death.
Preallocate shared-memory loans and wait resources at attachment. Do not
reuse the probe's interruptible wait unchanged inside a critical section.
Check the shared fence before submission and before publishing a result.
Keep the same lock across split requests; never publish a partially
completed batch or allow another process to fill a gap after failure.

On timeout, short acknowledgement, service restart, out-of-space or I/O
error, fence the cluster's external I/O. Return failure to core; a failed
critical write or flush is a `PANIC`, not a transaction-level retry.
Never reconnect and replay an ambiguous write, advance progress on failure
or switch to local files. Before [recovery](recovery.md), revoke the
previous generation and drain or invalidate its outstanding work,
including late completions.
