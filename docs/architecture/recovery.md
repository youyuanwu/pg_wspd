# Bootstrap and recovery

**Current implementation:** the [version 3 provider](postgresql-wal-api.md#native-pass-through-api)
delegates startup page reads to PostgreSQL and reports its recovery
positions. Local WAL remains authoritative. The external recovery protocol
below is not yet enabled: it requires independent evidence of the durable
end and the reason for a failed record read.

The [first external primary](../design.md#initial-scope) is a fresh,
disposable, single-timeline cluster. It uses three
[provider operations](postgresql-wal-api.md#initial-provider-contract)
(`start`, `read` and `resume`) to recover from the service's
[durable end](wal-storage.md#service-and-persistence).

## From native initialization to external writes

1. Run native `initdb`. With PostgreSQL stopped cleanly, use an offline
   tool to import the bootstrap WAL through the validated shutdown end,
   not the length of a preallocated segment. Verify the checkpoint and
   durable bytes before activation. Persist a cluster-to-store binding in
   `PGDATA` and remove local segment files from the active path. An
   interrupted conversion must block startup until resolved.
2. Check [admission](../design.md#external-mode-admission) and acquire
   [ownership](#binding-and-ownership) before launching WAL users. Keep
   `pg_control` and required `pg_wal` directory scaffolding local. Attach
   before `StartupXLOG()` needs its first checkpoint read, without relying
   on a database connection or `CREATE EXTENSION`.
3. In [xlogrecovery.c](../../postgres/src/backend/access/transam/xlogrecovery.c),
   replace the local segment lookup, open/read/close assumptions in
   `XLogFileReadAnyTLI()` and `XLogPageRead()` for external mode. Read a
   stable snapshot through the service's durable end. Only the suffix of
   the final partial page may be zero-filled for the page reader. Never
   interpret a transport error or missing required bytes as end of WAL.
4. PostgreSQL validates page headers, record CRCs and checkpoint references,
   performs normal redo and [validates the end of WAL](#validating-the-end-of-wal).
   Call `resume` before publishing the new insertion state or writing
   recovery WAL. Run shutdown checkpoint writes through the same provider.

Route required server reads through the provider and explicitly reject
[unsupported consumers](../deferred.md) rather than letting them see empty
local storage. Copying `PGDATA` alone is not a backup. See
[archive, restore and backup](wal-access-paths.md#archive-restore-and-backup)
for the later recovery paths.

## Binding and ownership

The fork checks the binding even without the extension. Reject missing or
mismatched provider, store, system identifier or WAL geometry. A bound
cluster must not contain `standby.signal`, `recovery.signal`, `backup_label`
or local WAL segment files, including `.partial` files. Fail before
recovery; never import unexpected files or delete them automatically.
The fork's `pg_resetwal`, `pg_rewind` and `pg_upgrade` must refuse to
mutate a bound cluster even when the server is stopped. Unmodified tools
cannot enforce this rule.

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

Let `D` be the exclusive durable end returned by `start`. It is a byte
boundary, not necessarily a record boundary. Verify the service's range
integrity through `D` independently of PostgreSQL's record checks. Record
the reason reading stopped, the first rejected record's start, its length
when available, and the first unavailable byte. Preserve this evidence
through `FinishWalRecovery()`; `EndOfLog` alone is not proof of a safe tail.

- **Complete prefix:** accept the normal PG19 insertion point when the
  validated stream accounts for all bytes through `D`, including record
  alignment, page headers and segment-switch padding.
- **Incomplete final record:** allow an earlier insertion point only if
  the verified prefix reaches the last record and the first missing byte
  is exactly `D`. The record header must itself straddle `D`, or its
  validated length and page layout must require bytes beyond `D`. Never
  count zero-filled bytes as evidence. Preserve PG19's `missingContrecPtr`
  and `OVERWRITE_CONTRECORD` handling in
  [StartupXLOG](../../postgres/src/backend/access/transam/xlog.c).
- **Anything else:** a hole, failed integrity check, invalid complete
  record, unmet checkpoint requirement or ambiguous stop fails startup.
  Do not call `resume`, shorten WAL or advance the active tail. A CRC
  failure or `missingContrecPtr` alone does not prove a torn final record.

The service checks the generation, timeline and expected `D` again at
`resume`. Publish the new tail atomically, preserving the valid last-page
prefix and retaining any superseded suffix outside the active stream.
After a crash, recovery must see either the old snapshot or the complete
new one, never a partially overwritten acknowledged prefix.
