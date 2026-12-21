# Deferred WAL storage work

This checklist tracks the safety checks for the [first external primary](design.md#initial-scope)
and acceptance criteria for [later WAL access paths](architecture/wal-access-paths.md#later-increments).
Checked items have test coverage. The [backend access audit](architecture/wal-access-paths.md#pg19-backend-access-audit)
covers the supported primary profile, not arbitrary extension file access.
Repeat the audit when updating the PostgreSQL pin.

## Next steps for the external primary

Keep external WAL test-only until the production activation decision.

Phase 5e functional validation is complete for the disposable test adapter.
The [primary acceptance checks](#required-before-enabling-the-first-external-primary)
do not establish power-loss durability or authorize production use.

### Phase 6: validate durability and performance

- [x] **Review [critical-section safety](architecture/wal-storage.md#critical-sections-and-failures).**
  Checked allocation, IPC waits, interrupt handling and Rust error paths under
  `WALWriteLock`. Tested cancellation, unwinding and lost mutation replies.
- [x] **Demonstrate [safe generation recovery after allocator aborts](architecture/recovery.md#allocator-abort-recovery).**
  Tested actual backend allocation failures on write, split and flush loans
  and while constructing a lost-reply error. The IPC path still allocates.
- [ ] **Diagnose the [commit delay sweep write panic](benchmarks.md#short-commit-delay-sweep).**
  The published WAL checksums and commit count matched the completed client
  samples. The [100,000-insert endurance run](benchmarks.md#disk-backed-endurance)
  did not reproduce the failure. Capture the
  [callback diagnostic](architecture/wal-storage.md#critical-sections-and-failures)
  and matching PostgreSQL `PANIC` on recurrence. Preserve generation
  fencing and never retry an ambiguous write.
- [ ] **Validate power-loss durability.** Interrupt power around data sync,
  manifest publication and barrier acknowledgement on the target storage.
  Compare recovered transactions with a separately persisted client log.
  Process-kill tests alone do not establish this guarantee.
- [ ] **Benchmark native and external WAL** with the same workload and
  durability settings. Compare commit latency, throughput, WAL lock waits,
  IPC and flush costs, and recovery time. The [fixed-work runner](benchmarks.md)
  measures whole transactions, WAL I/O, CPU and clean restart. See the
  [WSPDSEG5 comparison](benchmarks.md#wspdseg5-comparison-2026-12-20),
  [group commit and sampled WAL lock waits](benchmarks.md#group-commit-and-wal-lock-waits),
  [conditional commit delay](benchmarks.md#requiring-an-active-sibling)
  and [original service-side sync breakdown](benchmarks.md#single-client-trace-results).
  Add commit-only latency, exact lock wait times, isolated IPC and crash-redo measurements.
- [ ] **Decide whether to enable production activation.** Review the
  acceptance results, durability evidence, benchmarks and unresolved risks,
  including any changes to [startup WAL ordering](#end-of-recovery-crash-window).
  Record the decision and any blockers before changing the installed extension.

## Managed service supervision

- [ ] Verify [child-exit dispatch](architecture/postgresql-wal-api.md#postmaster-child-hooks)
  handles a matching PID exactly once, even on immediate exit before
  readiness. Test multiple exits per `SIGCHLD`, unrelated children and
  no subscribers. Preserve core's own child handling and untracked fallback.
- [ ] Verify [managed startup](architecture/ipc.md#managed-service-lifecycle)
  launches one direct child before bootstrap. Reject launch failure,
  readiness timeout and an unrelated endpoint without leaking a process.
  Verify a backend crash reset preserves the same healthy child.
- [ ] Force service exits with status 0, status 1 and `SIGKILL`, including
  while idle, during recovery and before the shutdown checkpoint completes.
  With `restart_after_crash=on`, verify all sessions terminate, the
  postmaster exits nonzero and neither process restarts automatically.
- [ ] Verify orderly shutdown keeps the service through the last flush,
  then reaps it. An exit pending before the stop request must not count
  as a clean stop. Test immediate shutdown, a stuck service and abrupt
  postmaster death. Check for orphan processes and retained store locks.
  Confirm externally launched services are not signalled by PostgreSQL.

## Required before enabling the first external primary

Feature support can wait; preventing silent access to stale or absent WAL
cannot. These checks apply only to external mode.

**Delivery order:** implement the binding guard and external protocol,
then snapshot-based startup/redo and resume, then live write/flush and removal
dispatch. Test each behind the gate. Enable first-start cutover only once
the combined path passes below. A dual-write mode, importing an existing
staging snapshot or restoring local segments is not an intermediate step.

- [x] Test the [admission guard](architecture/recovery.md#external-admission-guard)
  independently of the service: feature-disabled binaries, missing preload,
  native-only provider, damaged or unpaired metadata and offline mutators.
- [x] Exercise a real [postmaster reservation](architecture/recovery.md#postmaster-import-test).
  Interrupt generation publication, restart the
  service and finish the same proposal. Reject a stale binding, copied
  PGDATA, changed source evidence, missing store and native fallback.
- [x] Import a fresh shutdown range into external segments with the test
  adapter and retain native files. Interrupt the Verified guard publication,
  then revalidate without another upload. Reject replaced source files,
  missing service receipts, marked suffix bytes and decoder-only corruption.
- [x] Run a [real postmaster cutover](architecture/recovery.md#postmaster-cutover-test)
  in the disposable adapter. Interrupt after unlink and after service
  activation, reject changed survivors and missing receipts, then resume
  without reimport. Verify committed rows after immediate stop, backend
  crash reset and restart with a replacement service.
- [x] Prove [mode separation](architecture/recovery.md#mode-separation-and-bootstrap-safeguards)
  with the external provider: keep native and staging tests passing. Reject
  a staged target, standalone service, wrong provider version and any
  attempt to disable external mode on a bound cluster.
- [x] Exercise [first-start bootstrap](architecture/recovery.md#first-start-bootstrap)
  with native `initdb` and the same startup path as the external primary.
  Verify the imported bytes through the shutdown end, not segment EOF,
  and the first external checkpoint read. Reject disabled bootstrap,
  invalid source WAL and a populated target. Leave the flag on across
  restarts and prove there is no reimport, including after store loss.
- [x] Interrupt reservation, import, flush, binding publication, segment
  retirement and activation. Verify local WAL survives until the external
  copy is durable and verified. Only a matching pending transition can
  continue; native builds and mutating tools must refuse pending clusters.
- [x] [Audit backend segment opens, reads, writes, syncs and directory scans](architecture/wal-access-paths.md#pg19-backend-access-audit).
  Route every path reachable in the supported configuration through the
  provider or reject the operation before it touches local segments.
  Test with no local segments during normal operation, checkpoint, shutdown
  and crash recovery.
- [x] Trace [generic WAL reads](../postgres/src/backend/access/transam/xlogreader.c)
  and [local page reads](../postgres/src/backend/access/transam/xlogutils.c).
  In particular, [two-phase transactions](../postgres/src/backend/access/transam/twophase.c)
  can read WAL during normal operation. Require `max_prepared_transactions=0`
  until supported. Check [repack](../postgres/src/backend/commands/repack_worker.c)
  and [pg_walinspect](../postgres/contrib/pg_walinspect/pg_walinspect.c) too.
- [x] Enforce the [external mode profile](design.md#external-mode-admission).
  Exercise each rejection and verify native clusters remain unaffected.
  Test that genuine capacity exhaustion fails explicitly without evicting
  required WAL.
- [x] Exercise [checkpoint-driven removal](architecture/wal-access-paths.md#checkpoints-retention-and-recycling)
  across online, end-of-recovery and shutdown checkpoints. Generate more
  WAL than the target can hold cumulatively, with space for the live set
  and checkpoint overhead. Verify obsolete files are reclaimed, the redo
  segment survives and `wal_keep_size` can move the cutoff earlier. Restart
  after the bootstrap segment is gone. Replay alone must never remove WAL.
- [x] Interrupt storage [retirement](architecture/wal-storage.md#durable-segment-removal)
  before publication, after publication and after unlink but before directory
  sync. Verify pending cleanup finishes without publishing unrelated dirty bytes.
  Reject stale generations, wrong timelines, skipped identities, active
  segments and ordinary backend requests. A duplicate must not remove the
  next segment. Verify recovery pins block deletion.
- [x] Interrupt PostgreSQL cleanup before and after `pg_control` publication
  and lose the IPC reply after a committed retirement. Verify fencing and
  successful replay with the durable bound. If recycling is added, verify
  it exposes no prior bytes.
- [x] Verify [ownership fencing](architecture/recovery.md#active-ownership-fencing)
  with competing starts, a copied directory, a stale generation, interrupted
  ownership changes and postmaster crash restart. A rejected claimant must
  not disrupt the current writer.
- [x] Exercise [library file semantics](architecture/wal-storage.md#external-segment-semantics)
  against a native fixed-size file. Write at nonadjacent offsets, read the
  zero-filled space between them and rewrite a partial page at its original
  offset. Reject a changed protected prefix and out-of-segment access.
  Confirm an unwritten range is readable but a missing published file,
  truncated segment or damaged block is never reported as zeros.
- [x] Crash the storage engine between offset writes and during [barrier publication](architecture/wal-storage.md#crash-safe-offset-writes).
  Check old-or-new images across multiple segments, including a same-offset
  rewrite that does not increase the high-water mark. Crash again while
  restoring the undo journal. Confirm `resume` alone changes no file
  bytes, snapshot ID or durable flush receipt.
- [x] Exercise offset I/O, coverage, one-use startup tickets, cross-client
  barriers, ownership change and service loss through the standalone
  [external IPC service](architecture/ipc.md#external-service-protocol).
- [x] Inject a lost barrier reply after publication through external IPC
  and verify PostgreSQL fences all clients without replaying the request.
- [x] Run [PG19 recovery through IPC](architecture/recovery.md#recovery-only-ipc-test)
  with no local segments, including real redo from before the checkpoint,
  partial headers and payloads, a split header, missing continuation and
  a switch with incomplete padding. Require validated handoff before the
  deliberate stop. Refuse gaps, corrupt records and clean-state conflicts.
- [x] Run [live IPC tests](architecture/recovery.md#live-ipc-test) with
  synthetic ownership, no writable local segment directory and a surviving
  service. Verify concurrent acknowledged commits across crash replay,
  clean restart after shutdown, startup continuation handling, reload
  restrictions and critical failure on service loss, failed publication
  or capacity exhaustion.
- [x] With 16 MiB segments and small `wal_buffers`, force a barrier after
  a complete switch record but [inside the padding](architecture/recovery.md#external-failure-tests),
  then crash before the switch finishes. Resume at the next segment without
  uploading padding. Interrupt the recovery checkpoint to force replay across
  the switch, then commit more rows and verify all commits after another crash.
  [Reject a corrupt switch](architecture/recovery.md#recovery-only-ipc-test)
  rather than skipping the rest of that segment.
- [x] Distinguish a partial final header or continuation from a
  [corrupt durable record](architecture/recovery.md#incomplete-versus-corrupt-wal)
  followed by acknowledged commits. The latter must fail
  startup without changing the WAL bytes. Test `I < F` for a genuine
  incomplete tail and verify the first page rewrite preserves every
  earlier complete record and clears stale bytes beyond the new end.
- [x] Run [end-to-end recovery](architecture/recovery.md#from-native-initialization-to-external-writes)
  with no local segments. Force a checkpoint whose redo precedes the
  checkpoint record, then commit **after** it. Stop immediately, restart
  against the surviving service and verify those rows. Repeat after killing
  both processes. Observe IPC checkpoint, redo and final-page reads from
  the new generation, with no second import or local WAL reads.
- [x] Record successful synchronous commits in a separate durable client
  log. Exercise [group commits](architecture/recovery.md#group-commit-and-flush-only-barriers),
  WAL buffer eviction, rewrites of
  partial pages, batches over 64 KiB, switches and cross-process flush-only
  barriers under supported sync methods. Compare the recovered database
  with every acknowledged transaction; a lost reply is not proof of abort.
- [x] [Lose replies](architecture/recovery.md#external-failure-tests) between
  chunks, after barrier publication, after activation, during `resume` and
  on both sides of checkpoint control-file publication. Verify recovery
  from published images without a native fallback.
- [x] [Interrupt redo and the first overwrite-continuation record](architecture/recovery.md#external-failure-tests).
  Verify bounded failure, no blind retry, and no writes by rejected generations.
- [x] Verify smart and fast shutdown flush the shutdown checkpoint through
  the service and restart cleanly without creating native segments.
  If a clean-shutdown marker conflicts with later WAL, verify startup
  refuses to grant write access or discard those bytes.
- [x] Verify [client readiness](architecture/wal-storage.md#process-initialization)
  for all WAL users, including startup and buffer eviction on first use.
  Inject attachment failure before a critical section.
- [x] Test both [external IPC deadlines](architecture/ipc.md#external-ipc-deadlines)
  in the standalone client.
  A 5-second flush and a 45-second store recovery request should succeed.
  An unanswered request must expire at its own deadline despite wakeups.
  Confirmed disconnects must fail promptly without waiting for expiry.
- [x] Reject local segments and `.partial` files at bound-cluster startup.
  Test refusal by the fork's [pg_rewind](../postgres/src/bin/pg_rewind/parsexlog.c),
  [pg_resetwal](../postgres/src/bin/pg_resetwal/pg_resetwal.c) and
  [pg_upgrade](../postgres/src/bin/pg_upgrade/pg_upgrade.c) before mutation.
  Verify refusal leaves local and service state intact.

## End-of-recovery crash window

- [x] Compare [native and external startup](architecture/recovery.md#startup-wal-after-a-shutdown-checkpoint)
  under `wal_level=minimal`. Reproduced a durable parameter change after
  a clean `initdb` checkpoint. External startup now persists a replay
  marker first. Verified recovery after crashes before and after the flush,
  including a second interruption after an end-of-recovery checkpoint.
- [ ] Before enabling `replica`, recheck startup WAL from parameter changes,
  logical decoding status changes and concurrent WAL producers.

## Segment lifecycle and readers

- [ ] **Extended retention.** Apply slot, summarization, archive and backup
  constraints as those features are enabled. Test multiple timelines,
  concurrent pinned readers and delayed physical reuse. Single-timeline
  removal is required above; recycling and preallocation remain optional.
- [ ] **Online WAL readers.** Support cross-segment reads without a kernel
  file descriptor. Test prepared transaction commit and rollback before
  and after checkpoint and restart, concurrent repack, and inspection at
  the live WAL tail. Distinguish unavailable future WAL from removed WAL
  and storage failure.
- [ ] **Discovery and diagnostics.** Keep
  [pg_ls_waldir()](../postgres/src/backend/utils/adt/genfile.c) local and
  expose a separate inventory of service segments.
  Verify reported timelines, sizes and retained ranges after cleanup.
- [ ] **WAL summarization.** Adapt [the summarizer](../postgres/src/backend/postmaster/walsummarizer.c)
  to find and read retained segments. Verify summaries against native WAL
  and restart summarization across a segment boundary.

## Replication, recovery and backups

- [ ] **Physical streaming.** Route [sender reads](../postgres/src/backend/replication/walsender.c)
  and [receiver writes and flushes](../postgres/src/backend/replication/walreceiver.c)
  through the provider. The receiver bypasses `XLogWrite()`. Test streaming
  across a switch, disconnect and standby crash; never report a flush LSN
  beyond the standby service's durable end.
- [ ] **Promotion and timelines.** Handle `XLogInitNewTimeline` and segment
  prefix copying in [xlog.c](../postgres/src/backend/access/transam/xlog.c).
  Inject a crash between service branching and local
  [timeline history](../postgres/src/backend/access/transam/timeline.c)
  publication. Restart and verify the parent prefix is preserved without
  exposing the old timeline's suffix.
- [ ] **Logical decoding and slots.** Adapt [decoding reads](../postgres/src/backend/replication/logical/logical.c)
  and [slot retention](../postgres/src/backend/replication/slot.c). Verify
  decoding resumes from a retained restart LSN after a crash and cleanup
  cannot remove WAL needed by a valid slot.
- [ ] **Archiving and point-in-time recovery.** Define how the
  [archiver](../postgres/src/backend/postmaster/pgarch.c) obtains a complete
  segment and how [archive restore](../postgres/src/backend/access/transam/xlogarchive.c)
  imports it. Test failed archive retries, retention until archive success
  and recovery to a target on a new timeline.
- [ ] **Online backups.** Replace direct segment enumeration and file opens
  in [basebackup.c](../postgres/src/backend/backup/basebackup.c). Specify
  how a restored cluster acquires its own store binding. Restore a backup
  taken during writes into an isolated store and recover without the
  original service. Test incremental backups after summarization works.

## Offline tools and later storage work

- [ ] **Export and maintenance.** Verify a consistent export with
  [pg_waldump](../postgres/src/bin/pg_waldump/pg_waldump.c) and
  [pg_verifybackup](../postgres/src/bin/pg_verifybackup/pg_verifybackup.c).
  Require a provider-aware migration or rebuild before lifting the
  first-milestone restrictions on mutating tools.
- [ ] **SPDK and pipelining.** Establish the POSIX service baseline first.
  Run the same durability, ordering and recovery tests for each new backend
  or submission policy. Measure commit latency and throughput at equivalent
  durability; validate power-loss behavior separately from process crashes.
