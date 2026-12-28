# Standalone WAL service and client

The [service](../../crates/io/src/main.rs) owns one POSIX store and serializes
requests from multiple Rust clients. `serve` and `stage` use the
[append store](wal-storage.md#standalone-posix-store); `external` uses the
[segment engine](wal-storage.md#external-segment-semantics).
It does not start PostgreSQL, intercept server WAL or require pgrx.

## Managed service lifecycle

**Proposed, not implemented.** `pg_wspd.service_mode` selects who launches
`pg_wspd_io`, not where PostgreSQL writes WAL. `external` preserves today's
operator-launched service. In `managed` mode the extension runs in the
postmaster and launches one direct child for the lifetime of the instance.
It watches that child through the [postmaster hooks](postgresql-wal-api.md#postmaster-child-hooks),
without a watchdog worker, polling loop or dedicated backend type. This contract
applies even during [snapshot staging](#bootstrap-staging-service), when
native WAL is still authoritative. Neither mode enables live external WAL.

### Startup and supervision

1. During shared preload, the extension registers child-exit and shutdown
   hooks. During [postmaster initialization](wal-storage.md#process-initialization)
   it launches the installed executable directly with the storage directory,
   capacity, store ID and IPC directory. No shell or detached launcher.
   The service must not inherit listener sockets or descriptors that keep
   the postmaster's liveness pipe open.
2. Record the PID and `starting` state before allowing exit dispatch.
   Keep them in postmaster-local state, not resettable shared memory.
   Require a bounded readiness handshake tying the child to the IPC server
   port, then check the store identity and mark it `running`. Never adopt
   an existing endpoint. Finish bootstrap or ownership checks before
   launching WAL users. A failed start must stop and reap the child even
   if the postmaster has not entered its main event loop.
3. On an unrelated backend crash, keep the healthy service running while
   PostgreSQL recreates shared memory. Revalidate the same child and port;
   never launch a second service. This does not bypass the
   [generation and ownership checks](recovery.md#binding-and-ownership).

### Exit and shutdown

**Any exit before the shutdown hook explicitly requests service shutdown is
fatal**, including exit codes 0 and 1, signals and crashes. This includes
exits during startup, an idle cluster, backend crash recovery or a requested
PostgreSQL shutdown while WAL users still need the service.

The extension's exit hook matches only its recorded PID, clears it on
delivery and returns a terminal action for unexpected death. The postmaster
does not need to know about WAL service configuration or wait for another
IPC request. It logs the exit status and enters terminal shutdown: stop
accepting connections, fence service I/O, terminate and reap PostgreSQL
children without a shutdown checkpoint, then exit nonzero. Do not restart
the service, reinitialize PostgreSQL even with `restart_after_crash=on`,
or fall back to another WAL source. Recovery requires a new postmaster.

For smart or fast shutdown, keep the service available through the final
checkpoint, flush and exit of all WAL users. Only then does the shutdown
hook request a stop. The exit hook may accept a clean exit only for that
child with `stop_requested` set. A forced stop, signal death or nonzero exit is
not a clean shutdown. Immediate shutdown skips the checkpoint. If the
postmaster itself dies, the service must detect parent death independently,
stop accepting requests and exit rather than become an orphaned writer.

## Run a disposable store

From the repository root on Linux, use the pinned Rust toolchain and
`just`. The values below are decimal byte positions and example IDs, not
a PostgreSQL cluster binding.

```bash
cargo build --locked -p pg_wspd_io
work=$(mktemp -d)
mkdir -m 700 "$work/ipc"
store=("$work/store" --store-id 41 --system-id 57 \
       --start-lsn 16777216 --capacity-bytes 67108864)
target/debug/pg_wspd_io init "${store[@]}"
target/debug/pg_wspd_io serve "${store[@]}" --ipc-dir "$work/ipc" --generation 1
```

`init` requires a new store. `serve` opens and verifies an existing one;
use the same configuration on restart. Defaults are timeline 1, 16 MiB
segments and 8192-byte WAL blocks. Use `--timeline`, `--segment-size`
and `--block-size` to override them. The IPC directory must be an absolute
path to a private directory owned by the current user. Keep it separate
from the store and use one directory per service.

Stop with Ctrl-C or SIGTERM. Shutdown does **not** implicitly commit
unflushed WAL. Reuse the same directories on restart. The service uses
iceoryx2's domain-specific node cleanup; its small global management
segment can outlive the ports. Do not remove IPC resources while clients
or a service are running.

## Bootstrap staging service

Use [`pg_wspd_io stage`](recovery.md#run-the-staging-prototype) instead
of `init` and `serve` to accept a single initial shutdown snapshot. The
service locks a target directory, initially empty. The first `Stage`
request supplies the cluster identity and WAL geometry, directory device
and inode, import token, checkpoint, end and source checksum. Zero store
ID and generation are valid only for a fresh claim. The service checks
capacity, generates a random 128-bit store ID and proposes generation 1.
Later requests supply the exact previous [binding](recovery.md#binding-and-ownership).
`Confirm` must come from the proposing port after the postmaster persists
the service's grant. No data requests are admitted during the handoff.

Only the accepted upload port can append to the snapshot or request the
final barrier. No append can pass the declared end. A matching continuation
supersedes the old port. A completed snapshot supports status and read-back,
not new WAL. Every operation checks the pinned server and generation.
The staging service also checks the owner's Linux pidfd before dispatch.
The [staged record reader](recovery.md#ipc-record-validation) checks each
page reply against the snapshot's exact start, written and durable ends.
Unlike an ordinary live read, it rejects a changed range even when the
requested bytes are still available.

After independent validation, only the fresh uploader may send
`PrepareResume(end, ticket)`. This seals the upload and registers a random
128-bit ticket for the current generation. The postmaster passes it to
startup in shared memory, never in the binding. A different port must send
`Resume(end, ticket)` with the same identity and end. Both replies must
match the snapshot's exact range. The service consumes the ticket once,
checks the durable snapshot again and leaves the bytes unchanged. A new
ownership grant discards the ticket; `Verify` cannot prepare one.
This is a cooperative startup handoff, not authentication against the
database user. There is no IPC request for shortening staged or standalone
WAL. Rebuild client and service together for these additional v2 operations.

## External service protocol

**Standalone service, with [PostgreSQL test integration](recovery.md#live-ipc-test).** Launch the
[segment service](../../crates/io/src/external.rs) independently:

```sh
cargo build --locked -p pg_wspd_io
work=$(mktemp -d)
mkdir -m 700 "$work/ipc" "$work/target"
target/debug/pg_wspd_io external "$work/target" \
    --ipc-dir "$work/ipc" --capacity-bytes 33554432
```

The service waits for an [external client](../../crates/protocol/src/external/requester.rs)
on `pg_wspd/segments/v3`. Rebuild the client and service together.
An import-only v2 service cannot be selected for destructive cutover.
It never opens a `pg_wspd/wal/v2` append or staging target.
Use the [process test](../../crates/io/tests/service/external.rs) for a
complete disposable coordinator and client example. Run it directly with
`cargo test --locked -p pg_wspd_io --test service external::`.

There are two mutually exclusive claim types:

**Postmaster import.** The [import fixture](recovery.md#postmaster-import-test)
uses `CheckEmpty` on the pinned service before creating the local intent.
This is a preflight, not a lock: `Start` repeats admission and capacity checks against the
target and requires a matching [Pending binding](../../crates/protocol/src/external/reservation.rs)
in the claimant's physical PGDATA. `ConfirmReservation` on the same port
checks the published grant again and commits the generation. It returns
neither startup nor checkpointer tickets. Ordinary attaches are rejected.
Only this postmaster port can issue contiguous `Write` requests without
zero suffixes followed by one `Flush` at the bound end and CRC32. After
the barrier, only snapshot-bound reads and `VerifyImport` are allowed.
The latter echoes the conversion ID, snapshot ID, end and checksum. The
service syncs the verification receipt before replying and seals the image.
Every import request uses the startup deadline. The service never parses
PostgreSQL WAL records or converts an import claim to a synthetic one.

**Postmaster activation and restart.** Only the same verified port can
send `Activate` with the conversion and snapshot IDs. The service checks
the [local retirement receipt](recovery.md#postmaster-cutover-test) in
the live owner's PGDATA, then durably renames its receipt and returns
one-use startup and checkpointer tickets. Startup cannot pin the image
until the local guard is Active. A later Active `Start` and `Confirm`
acquire a new generation on the same store, with a fresh snapshot and
tickets, without enabling import operations.

**Synthetic primary.** This claim reserves an empty segment store for the
[live tests](recovery.md#live-ipc-test).
The coordinator has a private working directory, a matching `postmaster.pid`
and a conversion ID. It persists `external.binding` there before confirmation.
The service stores the checksummed owner proposal in `external.owner` and
segment images in `images/` under the locked target. Both sides must match
on subsequent claims, including the physical directories. A matching
interrupted proposal can be reissued after owner death. A live coordinator
can surrender its generation only to the same running service.

The standalone coordinator claim refuses PostgreSQL directories and staging markers.
It never reads or creates a real cluster's activation guard, imports native
WAL or retires local files. The test coordinator can pass a pinned startup
ticket to a disposable PostgreSQL instance for reads and `resume`.
The live fixture also uses that generation for writes, barriers and
[checkpoint-driven removal](wal-storage.md#durable-segment-removal).
Empty synthetic snapshots must not authorize a PostgreSQL startup.

Each recovery handoff includes a separate random checkpointer ticket. The test adapter
redeems it at checkpointer attachment, binding one port for the generation.
An ordinary attach cannot retire WAL. This is cooperative role separation,
not authentication against the database user. The port can attach during
recovery but cannot remove anything until `resume`. An explicit deferral
must return the unchanged bound; a successful removal must return exactly
the requested segment number plus one.

The [wire format](../../crates/protocol/src/external.rs) uses typed integer
headers with an echoed request, server and client port IDs, request number,
cluster and store identity, generation, timeline and geometry. Each read or
write fits in one segment and carries at most 64 KiB of data. A read reply
appends `ceil(length / 8)` coverage bytes: bit `i % 8` of byte `i / 8` is
set for WAL-supplied byte `i`, including literal zeros. Unallocated next
segments have a distinct error; missing published data is not EOF.
An immutable recovery read requires the pinned startup port and snapshot.
The startup adapter keeps one aligned 64 KiB batch and its 8 KiB coverage
bitmap for that pin only. It returns one page and the corresponding bits
per PostgreSQL callback, including during the full coverage scan. A batch
never crosses a segment, and a failed read supplies no pages. The adapter
discards the batch before `resume`; live reads do not use it.
A successful flush returns the published version and exact requested LSN.

### PostgreSQL integration contract

The postmaster coordinates [binding and ownership](recovery.md#binding-and-ownership)
through Active in the disposable cutover fixture.
`start` is a conditional transaction, not a backend attach. Its internal
grant, local publication and confirmation steps reuse generation fencing.
`start` on a new target also drives the [one-time import](recovery.md#import-and-activation).
The service serializes these transitions with data requests:

| State | Permitted operations |
| --- | --- |
| Unclaimed | One authorized fresh reservation on an empty target. |
| Importing | Matching postmaster only: bounded import, flush, verification and activation. No ordinary writers. |
| Bound, no writer | Verify binding, prior owner exit or surrender, then acquire the next generation. Never reopen writable based on disk state alone. |
| Recovering | Attach, status and immutable startup reads. One startup port can present the generation's resume ticket. |
| Writable | Ordered writes, cross-client flushes and checkpointer-only removal for the confirmed generation. No recovery read handles or further resume. |
| Fenced | Reject ordinary requests. Require verified recovery under a new generation; uncertain storage I/O requires reopening the engine. |

1. **Pin.** Drain earlier I/O and revoke old ports, including after a
   PostgreSQL-only crash. Under the target lock reconcile the journal
   and validate the manifest and retention record. Return the immutable snapshot ID,
   retained segment bounds, last barrier receipt, generation, timeline,
   service incarnation and a fresh one-use startup ticket. Publish these
   in shared memory, never a live connection.
2. **Read.** Bind each recovery request to that snapshot. Echo the segment,
   offset and length. Return exact bytes plus a bounded description of
   written and initialized-zero spans in the request. Never encode a
   missing or failed read as zero bytes. Pin the ticket to the startup
   client, not the upload port. Ordinary attaches grant no resume rights.
3. **Resume.** Check the pinned snapshot, owner liveness, generation,
   timeline, startup port and ticket. Accept PG's protection boundary `I`
   within the retained file span, including the boundary just after the
   last segment. Consume the ticket and acknowledge the writable generation,
   snapshot and `I` together. `I` need not equal the last flush. Never
   accept a truncate request or interpret a PG record or stop tag.
4. **Write and flush.** Serialize requests across clients, one outstanding
   per process. Validate segment and offset bounds, including any explicit
   zero-fill range. Acknowledge the exact request after taking ownership
   of its bytes. A flush publishes a new [durable version](wal-storage.md#crash-safe-offset-writes)
   including all earlier writes, even rewrites by another port. Validate
   the barrier receipt separately from write lengths. A disconnect is not
   cancellation: fence on ambiguous completion, never retry on a new port.
5. **Remove.** Only the confirmed generation's checkpointer may request
   [retirement](wal-storage.md#durable-segment-removal). Check owner,
   incarnation, generation, timeline and exact segment number. Reject
   attempts to skip the oldest segment, remove the active one or mutate
   a recovery snapshot. A busy segment stays retained; defer cleanup to
   a later checkpoint. Confirm the retired identity and new lower bound
   only after durable publication. An already retired identity must not
   advance the bound again. On a lost reply, fence the uncertain client
   and reconcile the bound at the next `start`, never blindly replay.

Writable permission is volatile. Service restart, owner death or surrender
invalidates it. On detected service failure, fence all PostgreSQL clients;
a replacement service requires a new postmaster. An unrelated backend
crash may reuse the **same** service only after all old children have
exited and a new generation has completed recovery. Immediate detection
of an idle service exit is a separate [supervision proposal](#managed-service-lifecycle).

### External IPC wakeups

The external service and its clients use nonblocking Linux Unix datagrams
as readiness hints. All requests and completions still travel through
iceoryx2. The service locks the private IPC directory and binds
`segments.wake` before exposing its server port. It can reclaim a stale
socket after a crash, but rejects a non-socket at that path. A short
`/proc/self/fd` path keeps the socket usable in deeply nested directories.
Each client connects an abstract socket named by its unique port ID to
that service. Its address disappears when the port's socket closes.

After sending a request, the client wakes the service. The service drains
available requests before sleeping and targets only the originating port
after sending a reply. The client consumes a pending hint **before** checking
the response queue, never between an empty check and sleep. Hints carry no
WAL, identity proofs or completion status. Full queues are already readable;
an interrupted or missing hint costs at most one 10 ms recheck interval
before another queue probe, subject to scheduling. Neither case authorizes
a retry. The v2 staging and append services retain their polling loop.

### External IPC deadlines

The external client uses two deadlines:

| Request | Deadline per exchange |
| --- | --- |
| Ordinary IPC, including backend attachment, reads, writes, flushes and removals | 30 seconds |
| Startup and store recovery, including ownership negotiation, journal reconciliation, snapshot verification, recovery reads and `resume` | 5 minutes |

Use a monotonic deadline for each request, not a time limit on the entire
bootstrap or redo pass. Notifications and latch wakeups do not reset it. Fail
immediately on a confirmed disconnect, service replacement or postmaster
death. A timeout does not prove owner death or cancel outstanding I/O.
Follow the [fencing rules](wal-storage.md#critical-sections-and-failures)
without retrying an ambiguous mutation. These deadlines do not change the
current v2 probe or staging prototype. The external client also watches
the pinned service process with a Linux pidfd; an abandoned shared-memory
port alone is not proof of liveness. The live test adapter uses a
[critical-section wait and shared fence](wal-storage.md#critical-sections-and-failures).

Run the real-time test separately (about 80 seconds). It accepts a
45-second start and a 5-second flush, then withholds a response to check
the 30-second limit and permanent client fencing:

```sh
cargo test --locked -p pg_wspd_protocol --test deadline external_per_exchange_deadlines -- --ignored
```

## PostgreSQL lifecycle probe

This is an opt-in, read-only connectivity check, **not external WAL**.
Native `pg_wal` remains authoritative. The [Rust provider](../README.md#rust-pass-through-provider)
sends only `Attach` and `Status`; no IPC runs under `WALWriteLock`.
Use a disposable primary and a dedicated service. Instead of the example
system ID `57`, use the cluster's `Database system identifier` from
`pg_controldata`. Match the checkpoint timeline, segment size and WAL
block size too. The store can be empty; the probe does not validate its
contents against the cluster.

Start the service first. With the provider installed, set all three
probe settings in `postgresql.conf` or omit all three to disable it:

```ini
shared_preload_libraries = 'pg_wspd'
pg_wspd.ipc_directory = '/absolute/private/path/to/ipc'
pg_wspd.store_id = '41'
pg_wspd.generation = '1'
```

Restart PostgreSQL, install `CREATE EXTENSION pg_wspd` if needed, then
run `SELECT * FROM pg_wspd_ipc_status();`. The result contains the
service port ID as decimal text and the store's start, written end
and durable end in LSN notation. These are **not** PostgreSQL's WAL
positions. The function errors if the probe is disabled.

Postmaster shared-memory initialization checks capacity (`MaxBackends`
plus all auxiliary slots), attaches, pins the server port ID and drops
the temporary client before forking. A crash reset rechecks the same
pin. [Each process](wal-storage.md#process-initialization) attaches
independently and releases its client on normal exit. Children poll
with PostgreSQL latch waits, interrupt checks and postmaster-death
detection. The postmaster sleeps between polls. Each exchange has a
two-second deadline, excluding discovery and resource setup.

Missing or mismatched services prevent startup. An attachment or status
I/O failure terminates the affected process and fences other probes and
new connections in that shared-memory instance. Existing sessions still
use native WAL. Restart the postmaster to accept a replacement service,
even with the same generation. This pin is not persistent ownership.

`just test` exercises startup rejection, multiple sessions, shared-memory
recreation after a backend crash, service replacement and a stalled reply.

## Client example

Use the same IPC directory and identity in each process. For the empty
example store, the following writes illustrative bytes, not WAL records:

```rust
use pg_wspd_protocol::{Client, Identity};
use std::{io, path::Path, time::Duration};

fn round_trip(ipc: &Path) -> io::Result<()> {
    let id = Identity {
        store_id: 41, system_id: 57, generation: 1, timeline: 1,
        segment_size: 16 * 1024 * 1024, block_size: 8192,
    };
    let timeout = Duration::from_secs(2);
    let mut writer = Client::connect(ipc, id, timeout)?;
    let mut other = Client::connect(ipc, id, timeout)?;
    let start = writer.status()?.written_end;
    writer.write(start, b"abc")?;
    other.flush(start + 3)?;
    let mut bytes = [0; 3];
    other.read(start, &mut bytes)?;
    assert_eq!(&bytes, b"abc");
    Ok(())
}
```

## Protocol and failure boundaries

The following describes the implemented v2 standalone and staging protocol,
not the separate external segment protocol above.

- [Version 2](../../crates/protocol/src/lib.rs) uses [iceoryx2](../../Cargo.toml)
  request/response, fixed-layout integer headers and raw byte slices.
  This is a same-host interface for matching builds. No process-local
  pointers or Rust-owned containers cross the shared-memory boundary.
- One server accepts up to 192 clients, each with one outstanding
  request. Requests and replies are bounded, with no lossy overwrite.
  Split data into nonempty chunks of at most 64 KiB. A write must stay
  within one segment. Reads may cross segment boundaries.
- `connect` attaches to an existing owner. Every request targets the
  original server port and includes the store and system IDs, timeline,
  geometry, generation, client port and request number.
  The [server](../../crates/protocol/src/server.rs) checks the target and
  request shape before dispatch. The client verifies reply origin, echoed
  request, progress and length before copying any returned WAL.
- Status reports the retained start and exclusive written and durable
  ends. Writes become readable on success; only a successful flush through
  a position guarantees its durability. A barrier covers earlier writes
  by **all clients**, and may publish beyond the requested end.
  Concurrent writers must coordinate LSN order; the service never queues
  out-of-order appends to fill a gap later.
- The standalone client polls with a monotonic deadline per exchange.
  Discovery, cleanup and filesystem calls are not cancellable waits.
  A timeout, transport failure, malformed reply or owner change permanently
  disables that client. A timed-out operation may already have executed.
  Do not retry it blindly. After controlled recovery, explicitly attach
  a new client and inspect the recovered positions. Storage I/O failures
  fence the store, including status and new attachments, until reopen.
- Only `stage` negotiates persistent postmaster ownership. Standalone
  `init`/`serve` and the read-only probe keep their explicit IDs and
  generation checks. A replacement service always has a different port ID.
  Rebuild both ends together: the v2 IPC namespace and headers are not
  compatible with v1.

Run `just ipc-test` for the [service lifecycle tests](../../crates/io/tests/service.rs),
[deadline test](../../crates/protocol/tests/deadline.rs) and request validation.
The crash test kills the writer service after a cross-client flush and a
further unflushed append. It checks both recovered reads and native segment
bytes. This tests process loss, not power-loss durability.
