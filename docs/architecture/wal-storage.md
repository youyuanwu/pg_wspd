# WAL storage and durability

In [external mode](../design.md#storage-boundary), the service owns WAL
segments. A successful `write` transfers bytes to the service; a successful
`flush` makes them recoverable. Both operations are part of the
[initial provider contract](postgresql-wal-api.md#initial-provider-contract).

## Standalone POSIX store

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

## Write and commit path

**Proposed external mode only.** Once [recovery hands off](recovery.md#from-native-initialization-to-external-writes)
at `I`, the first append starts exactly at `I`. There is no native write,
local spool or asynchronous forwarding step. The service is the sole
destination for every backend, auxiliary process and shutdown writer.

1. PostgreSQL waits for insertions to finish and serializes writers with
   `WALWriteLock` as today. A backend, WAL writer or checkpointer may do the
   work for other processes. There is no IPC per inserted record.
2. For each contiguous batch, core supplies only the new valid bytes to
   the external provider. PG19 writes whole pages locally and can rewrite
   the last partial page. If a page was written through byte 300 and the
   next request reaches byte 500, send `[300, 500)`, not the whole page.
   For a physical batch beginning at `B = segno * segment_size + offset`,
   check `B <= start_lsn < end_lsn <= B + nbytes` with checked arithmetic.
   Send `pages[start_lsn-B .. end_lsn-B]` only. Track the previous logical
   write end separately from the page end.
   Include actual WAL headers and switch padding; split at segment, ring
   buffer and 64 KiB IPC payload boundaries. Never expose an unfinished suffix.
3. The extension copies each range into a bounded shared-memory loan and
   waits for an exact acknowledgement. The service rejects gaps, overlaps
   and invalid ranges. It must not retain PostgreSQL buffer pointers.
4. At a segment boundary or requested flush, core asks the provider to
   flush through the **actual** write end it intends to publish. A different
   process may issue this barrier from the one that wrote the bytes.
   Only after success may core advance the flush position and wake waiters.

The invariant is `published flush <= service durable end <= service written
end` during normal operation. PostgreSQL must also preserve `flush <= write
<= insert`. This protects both synchronous commits and the WAL-before-data
rule for dirty buffers. `synchronous_commit=off` retains PostgreSQL's usual
loss window; an IPC enqueue is never a durable acknowledgement. Require
`fsync=on` in external mode. Local `wal_sync_method` optimizations must
never skip a provider barrier.

### Checkpoint and shutdown ordering

Keep PG19's data-page sync and checkpoint algorithm. A dirty buffer cannot
reach disk ahead of the required service barrier. Flush the checkpoint
record through its actual end before publishing its pointer and copy in
local `pg_control`. A crash before publication therefore leaves an older
usable redo point, not a pointer into unflushed WAL. Keep all segments,
including the one containing that earlier redo point. Segment switches
still trigger native checkpoint scheduling, not local file allocation.

On smart or fast shutdown, retain the service and clients through the
shutdown checkpoint barrier and durable `DB_SHUTDOWNED` update. Only then
release ownership. Immediate shutdown, service loss and process crashes
do not publish a clean shutdown or implicitly flush a pending tail.
The next [generation](ipc.md#external-service-protocol-proposed) recovers
from the manifest, not the last in-memory write acknowledgement.

## Service and persistence

Start with one ordered writer and a private POSIX-backed store outside
`PGDATA`. Key segments by cluster system identifier, timeline and segment
number. Negotiate protocol version, WAL block and segment sizes, store ID
and service incarnation. Bind each request and reply to the server
generation and request ID. Use one client per PostgreSQL process, not a
connection inherited across `fork()`. Keep PostgreSQL APIs out of the
protocol and storage engine. A later SPDK backend must pass the same tests.

Persist WAL bytes before publishing a durable end. For example, sync
append-only data and any new directory entries, then durably publish a
checksummed manifest identifying the recoverable ranges. Protect the
bytes of each durable range with an integrity check as well as its
metadata, including any partial last page. Acknowledge the barrier only
after both steps. An interrupted update must not damage a
previously acknowledged prefix. On reopen, validate the manifest and data,
ignore uncommitted suffixes and reject missing or corrupt durable ranges.
`SyncDataDirectory()` cannot provide this guarantee for an external store.

## Process initialization

Version 3 uses PG19's shared-memory initialization and a per-process
hook for the [optional IPC probe](ipc.md#postgresql-lifecycle-probe) or
[first-start staging](recovery.md#run-the-staging-prototype). The latter
imports and verifies a fixed snapshot and supplies the
[first shutdown checkpoint](recovery.md#fresh-checkpoint-startup), not live WAL. Today both require
an independently launched service. With [managed supervision](ipc.md#managed-service-lifecycle),
the extension registers [postmaster child hooks](postgresql-wal-api.md#postmaster-child-hooks)
at preload and establishes service readiness before either path connects.
In future external mode, on initial
startup and after a shared-memory reset, the
[postmaster](../../postgres/src/backend/postmaster/postmaster.c) completes
the bounded `start` handshake before launching WAL users. On an authorized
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
generate WAL; never defer connection setup to a write callback.

## Critical sections and failures

`XLogWrite()` runs in a critical section while holding `WALWriteLock`.
Assert client readiness at entry; missing state is a critical failure.
Callbacks must not use SQL, consult catalogs, generate WAL, unwind Rust
through C, or wait for another PostgreSQL process that might need the lock.
Use bounded waits that respect interrupt holdoff and detect postmaster death.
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
