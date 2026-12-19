# WAL storage and durability

In [external mode](../design.md#storage-boundary), the service owns WAL
segments. A successful `write` transfers bytes to the service; a successful
`flush` makes them recoverable. Both operations are part of the
[initial provider contract](postgresql-wal-api.md#initial-provider-contract).

## Write and commit path

1. PostgreSQL waits for insertions to finish and serializes writers with
   `WALWriteLock` as today. A backend, WAL writer or checkpointer may do the
   work for other processes. There is no IPC per inserted record.
2. For each contiguous batch, core supplies only the new valid bytes to
   the external provider. PG19 writes whole pages locally and can rewrite
   the last partial page. If a page was written through byte 300 and the
   next request reaches byte 500, send `[300, 500)`, not the whole page.
   Track the previous logical write end separately from the page end.
   Include actual WAL headers and switch padding; split at segment, ring
   buffer and IPC payload boundaries. Never expose an unfinished suffix.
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

On initial startup and after a shared-memory reset, the
[postmaster](../../postgres/src/backend/postmaster/postmaster.c) completes
the bounded `start` handshake before launching WAL users. The checkpointer
can start before the startup process. Publish the generation and recovery
snapshot in shared memory, not an open IPC client. Close all temporary
transport resources before forking.

Add a provider initialization hook in
[BaseInit](../../postgres/src/backend/utils/init/postinit.c) alongside
`InitXLogInsert()`, after `MyProc` exists and before any WAL use. This
covers regular backends, autovacuum and background workers as well as
[auxiliary processes](../../postgres/src/backend/postmaster/auxprocess.c)
such as startup, checkpointer and WAL writer. Each WAL user attaches to
the published generation, reserves bounded request buffers and wait
resources, and registers process-exit cleanup. Keep them across transaction
boundaries. Initialization failure is `FATAL` before the process can
generate WAL; never defer connection setup to a write callback.

## Critical sections and failures

`XLogWrite()` runs in a critical section while holding `WALWriteLock`.
Assert client readiness at entry; missing state is a critical failure.
Callbacks must not use SQL, consult catalogs, generate WAL, unwind Rust
through C, or wait for another PostgreSQL process that might need the lock.
Use bounded waits that respect interrupt holdoff and detect postmaster death.

On timeout, short acknowledgement, service restart, out-of-space or I/O
error, fence the cluster's external I/O. Return failure to core; a failed
critical write or flush is a `PANIC`, not a transaction-level retry.
Never reconnect and replay an ambiguous write, advance progress on failure
or switch to local files. Before [recovery](recovery.md), revoke the
previous generation and drain or invalidate its outstanding work,
including late completions.
