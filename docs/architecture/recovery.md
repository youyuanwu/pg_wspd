# Bootstrap and recovery

**Current implementation:** the [version 3 provider](postgresql-wal-api.md#native-pass-through-api)
supplies the fresh bootstrap checkpoint and checks its recovery end over IPC.
Subsequent startup reads and crash redo still use local files.
**Local WAL remains authoritative.** The external recovery protocol
below is not yet enabled. PG19 can [validate a recovery boundary](#validating-the-end-of-wal)
and the storage library can [publish a shorter tail](wal-storage.md#recovery-tail-publication),
but neither IPC mode exposes tail shortening.

The [first external primary](../design.md#initial-scope) is a fresh,
disposable, single-timeline cluster. It uses three
[provider operations](postgresql-wal-api.md#initial-provider-contract)
(`start`, `read` and `resume`) to recover from the service's
[durable end](wal-storage.md#service-and-persistence).

## First-start bootstrap

Run native `initdb`, configure the preloaded provider and the
[external profile](../design.md#external-mode-admission), and provision an
empty target. Start the service before PostgreSQL today. In proposed
[managed mode](ipc.md#managed-service-lifecycle), start only PostgreSQL;
the preloaded extension launches the service in the postmaster before bootstrap.
Use this same sequence in the [test fixture](../../crates/io/tests/service/postgres.rs).
There is no offline import command or test-only conversion path.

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

### External activation design (future)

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

### Additional requirements before external activation

The fork must check pending and active external bindings even without the extension.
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

The clean bootstrap implements the complete-prefix case only. For incomplete
records the [PG19 tests](../../postgres/src/test/modules/test_wal_storage/t/001_provider.pl)
use a disposable primary and an explicitly bounded page source. The
[storage checks](../../crates/storage/src/resume.rs) still run separately.
External crash redo must use the same pinned snapshot throughout replay
and verification. Never use native redo results against an older snapshot.

Let `D` be the exclusive durable end returned by `start`. It is a byte
boundary, not necessarily a record boundary. Verify the service's range
integrity through `D` independently of PostgreSQL's record checks. Record
the reason reading stopped, the first rejected record's start, its length
when available, and the first unavailable byte. Preserve this evidence
through `FinishWalRecovery()`; `EndOfLog` alone is not proof of a safe tail.

The fork saves the failed decoder position when the prefetcher delivers
the error, before the final re-read resets the reader. The
[evidence helper](postgresql-wal-api.md#recovery-evidence) uses a separate
PG19 reader to verify the last complete record's position, CRC, aligned
end and insertion-page prefix against the snapshot. If bytes remain, it
walks their page headers and continuation lengths from the rejected
position through `D`. It checks available header fields, including split
previous-record links, without allocating the declared payload or parsing
error messages. A short provider response anywhere inside `D` is fatal.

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
