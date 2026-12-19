# PostgreSQL WAL provider API

This is a proposed interface for the [PG19 fork](../design.md), not an
upstream extension API. It separates PostgreSQL's WAL scheduling from the
[storage and durability contract](wal-storage.md).

## Where to change PostgreSQL

In [xlog.c](../../postgres/src/backend/access/transam/xlog.c), `XLogFlush()`,
`XLogBackgroundFlush()` and WAL buffer eviction converge on `XLogWrite()`.
Keep that scheduling and batching. Dispatch the actual segment I/O there,
including segment completion **and** a flush with no new writes. Hooking
only `pg_pwrite()` misses durability; hooking only `issue_xlog_fsync()`
misses writes and paths where PostgreSQL assumes a synchronous file open.

Expose a PG19-specific callback table, copied at registration during
`shared_preload_libraries` processing. Select one provider at server start.
Reject late or duplicate registration, incompatible versions, missing
required callbacks and an unavailable configured provider. The native
implementation keeps its file descriptors, open flags and sync methods
private. External providers need neither a file descriptor nor a fake one.

## Initial provider contract

Only these five operations are needed for the first external milestone
(semantics, not a final C ABI):

| Operation | Contract |
| --- | --- |
| `start(binding, expected_generation, owner)` | Conditionally acquire [exclusive ownership](recovery.md#binding-and-ownership) once per server generation. Return the new generation, retained range and fixed recovery durable end. Never evict a live owner. |
| `write(tli, segno, offset, bytes)` | Accept the exact next range within one segment. Success means all bytes are owned by the service, not necessarily durable. |
| `flush(tli, end_lsn)` | Make the contiguous stream through the exclusive end durable and recoverable, including segment metadata. Covers writes by all PostgreSQL processes. |
| `read(tli, segno, offset, length)` | Return exact stored bytes, distinguishing the known end of WAL from a hole, corruption or I/O failure. |
| `resume(tli, expected_durable_end, end_lsn, stop_reason)` | Atomically activate the [validated insertion point](recovery.md#validating-the-end-of-wal) for the current generation and recovery snapshot. Reject stale or unexplained tail changes. This is not a general truncate operation. |

`start` is not a client connection. The fork also invokes a
[process initialization hook](wal-storage.md#process-initialization) for
local IPC setup. It cannot claim ownership, advance a generation or
change WAL. Only the startup process can issue `resume`; normal writes
are disabled until it succeeds.

Core retains segment arithmetic, switch records, checkpoint triggers, WAL
statistics and publication of shared write/flush positions. Move file
creation, preallocation, close, recycling and directory scans behind the
native path where applicable. The external store creates segments on first
write and initially retains all of them. Do not infer retention from an
empty `pg_wal`. The service must never evict WAL autonomously to free space.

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
| Retention | Retire eligible identities, report actual removals and reclaim bytes only after pins drain. Allocation, preallocation and physical reuse are provider choices. |
| Timeline branch | Atomically install a child timeline's inherited prefix at a fork LSN without mutating the parent. |
| Receive and restore | Resume a received stream or stage, validate and atomically install a named segment. Do not turn ordinary primary writes into random overwrites. |
| Export | Stream a pinned range to a consumer or materialize a temporary standard segment for a path-only interface. Build on reads rather than requiring a second storage engine. |

Open, close, create, copy, rename, truncate and unlink in the native path
are implementation mechanisms. Map each to the logical operation above:
for example, switching segments completes one range and starts the next;
recycling is not permission to overwrite bytes visible to a reader.
