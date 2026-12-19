# Standalone WAL service and client

The [service](../../crates/io/src/main.rs) owns one [POSIX store](wal-storage.md#standalone-posix-store)
and serializes requests from multiple [Rust clients](../../crates/protocol/src/client.rs).
It does not start PostgreSQL, intercept server WAL or require pgrx.

## Managed service lifecycle

`pg_wspd.service_mode` selects who launches `pg_wspd_io`, not where
PostgreSQL writes WAL. `external` (default) leaves the service under
operator control. `managed` currently requires [bootstrap staging](recovery.md#run-the-staging-prototype)
on Linux. The [extension](../../crates/core/src/managed.rs) runs in the
postmaster and launches one direct child for the lifetime of the instance.
It watches that child through the [postmaster hooks](postgresql-wal-api.md#postmaster-child-hooks),
without a watchdog worker, liveness polling loop or dedicated backend type.
Neither mode enables live external WAL.

### Startup and supervision

1. During shared preload, the extension registers child-exit and shutdown
   hooks. During [postmaster initialization](wal-storage.md#process-initialization)
   it runs `pg_wspd_io stage` from the PostgreSQL binary directory without
   a shell. The child runs in its own process group. Linux `close_range`
   with `CLOSE_RANGE_CLOEXEC` (Linux 5.11+) prevents inheritance of
   postmaster descriptors beyond standard I/O.
2. The extension records the child PID in postmaster-local state. After
   binding IPC and installing signal handlers the child reports its server
   port ID over a private socket on stdin. The extension waits up to two
   seconds for that ID and pins it before issuing the first staging request.
   It never adopts an existing endpoint. Core checks the PID before launching
   WAL users and reaps the child on startup failure, including failures
   before the main event loop.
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
not a clean shutdown. Core allows five seconds for `SIGTERM` before
escalating to `SIGKILL`. Immediate shutdown skips the checkpoint. The child
sets Linux `PR_SET_PDEATHSIG` to `SIGKILL` and rechecks its parent before
exec so abrupt postmaster death cannot leave an orphaned writer.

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
service locks an existing empty target directory. The first `Stage`
request supplies the cluster identity and WAL geometry, directory device
and inode, transition token, checkpoint, end and source checksum. The
service checks the configured store ID and capacity before claiming it.
Generation zero is reserved for staging; it is not an ownership lease.
Normal services still require a nonzero generation and reject staging.

Only the accepted upload port can append to the snapshot or request the
final barrier. No append can pass the declared end. A matching continuation
supersedes the old port. A completed snapshot supports status and read-back,
not new WAL. The server checks the stored claim on subsequent handshakes.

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

- [Version 1](../../crates/protocol/src/lib.rs) uses iceoryx2 0.10.1
  request/response, fixed-layout integer headers and raw byte slices.
  This is a same-host interface for matching builds. No process-local
  pointers or Rust-owned containers cross the shared-memory boundary.
- One server accepts up to 192 clients, each with one outstanding
  request. Requests and replies are bounded, with no lossy overwrite.
  Split data into nonempty chunks of at most 64 KiB. A write must stay
  within one segment. Reads may cross segment boundaries.
- `connect` attaches to an existing owner. Every request targets the
  original server port and includes the store and system IDs, timeline,
  geometry, operator-supplied generation, client port and request number.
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
- The nonzero generation is a caller-provided check, not a persistent
  ownership protocol. Even with the same generation a replacement server
  has a different port ID. [Persistent postmaster ownership](recovery.md#binding-and-ownership)
  and critical-section WAL transport are future work.

Run `just ipc-test` for the [service lifecycle tests](../../crates/io/tests/service.rs),
[deadline test](../../crates/protocol/tests/deadline.rs) and request validation.
The crash test kills the writer service after a cross-client flush and a
further unflushed append. It checks both recovered reads and native segment
bytes. This tests process loss, not power-loss durability.
