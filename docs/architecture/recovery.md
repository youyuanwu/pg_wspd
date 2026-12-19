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

## First-start bootstrap

Run native `initdb`, configure the preloaded provider and the
[external profile](../design.md#external-mode-admission), start the service
with an explicitly provisioned empty target, then start PostgreSQL.
Use this same sequence in the [test fixture](../../crates/io/tests/service/postgres.rs).
There is no offline import command or test-only conversion path.

Proposed settings in addition to the external profile (not available in
the [current probe](ipc.md#postgresql-lifecycle-probe)):

```ini
shared_preload_libraries = 'pg_wspd'
pg_wspd.ipc_directory = '/absolute/private/path/to/ipc'
pg_wspd.store_id = '41'
pg_wspd.bootstrap = on
```

`pg_wspd.bootstrap` is a postmaster-only authorization, **off by default**.
It authorizes one fresh import, not migration of an existing database.
Neither a clean shutdown nor the presence of `pg_wal` proves that a cluster
is new. Never infer permission from files, missing metadata or service
unavailability. Native and pass-through startup remain unchanged.

After the postmaster locks `PGDATA` and loads `pg_control`, the extension
coordinates bootstrap during [shared-memory initialization](wal-storage.md#process-initialization),
before any WAL users launch. Check admission and resolve the local and
service states **before** considering the bootstrap flag:

| External startup state | Action |
| --- | --- |
| Unbound, valid fresh `initdb` WAL, empty unclaimed target | Import only with explicit authorization; otherwise refuse startup. |
| Unbound, populated or already claimed target | Refuse; never adopt or overwrite it. |
| Matching pending transition | Reconcile only that transition, never start a new import. |
| Bound, matching initialized store, no local segments | Acquire ownership and recover normally, even if the flag remains on. |
| Missing service, lost store, unexpected segments, inconsistent or unverifiable state | Refuse startup without fallback or automatic cleanup. |

### Import and activation

1. PostgreSQL checks the clean shutdown state and validates the checkpoint,
   required WAL range and shutdown record using PG19 WAL rules. Reject gaps,
   corruption, `.partial` files and unexplained WAL. Derive the exclusive
   end from the validated record and alignment, not the preallocated segment
   length. The extension supplies the system identifier, checkpoint timeline,
   WAL geometry and physical directory identity; the service supplies the
   initial generation, not an operator setting.
2. As part of `start`, exclusively reserve the empty target and durably
   record a unique pending transition in the store and `PGDATA` before
   copying bytes. Bind it to the owner, directory, store, cluster, geometry,
   source segment inventory and validated range. Block native startup,
   other claimants and ordinary writes during conversion.
3. The service imports the specified raw byte range into its private store
   and flushes data and metadata. Verify the durable range byte-for-byte
   against the source and recheck the checkpoint through the service.
   Keep local WAL intact until verification succeeds.
4. Persist the verified binding as pending activation. Retire only the
   recorded local segments from the active path and sync the affected
   directories. Preserve `pg_control`, `pg_wal` and its required subdirectories.
   Commit the matching ownership transition and mark the binding active
   before launching children. The service is now the only WAL source.

After interruption, verify both transition records and the recorded phase
under [exclusive ownership](#binding-and-ownership). Recheck already copied
bytes before continuing; after retirement begins, require the verified
durable copy and account for every remaining source file. Never replay an
ambiguous request blindly. A one-sided or conflicting transition blocks
startup until resolved. A crash reset must not reimport an active store.

## From native initialization to external writes

1. Resolve [bootstrap or the existing binding](#first-start-bootstrap) and
   acquire [ownership](#binding-and-ownership) before launching WAL users.
2. Attach the startup process before `StartupXLOG()` needs its first checkpoint
   read, without relying on a database connection or `CREATE EXTENSION`.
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

The fork checks pending and active bindings even without the extension.
Only the matching provider may reconcile a pending bootstrap. Reject missing or
mismatched provider, store, system identifier or WAL geometry. An active
cluster must not contain `standby.signal`, `recovery.signal`, `backup_label`
or local WAL segment files, including `.partial` files. Fail before
recovery; never import unexpected files or delete them automatically.
The fork's `pg_resetwal`, `pg_rewind` and `pg_upgrade` must refuse to
mutate a pending or active cluster even when the server is stopped.
Unmodified tools cannot enforce this rule.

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
