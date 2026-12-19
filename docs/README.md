# pg_wspd documentation

Start with the [design overview](design.md) for the architecture and scope.
The current fork supports **native pass-through only**. Use the
[Rust provider](#rust-pass-through-provider) to observe writes and flushes
or [test the fork independently](architecture/postgresql-wal-api.md#testing-the-native-provider)
using its C test module.

| Question | Document |
| --- | --- |
| Where does the PostgreSQL fork dispatch WAL I/O? | [PostgreSQL WAL provider API](architecture/postgresql-wal-api.md) |
| When are writes visible and commits durable? | [WAL storage and durability](architecture/wal-storage.md) |
| How does a cluster start and recover without local segments? | [Bootstrap and recovery](architecture/recovery.md) |
| Which PostgreSQL consumers need to use the provider? | [WAL access paths](architecture/wal-access-paths.md) |
| What must be checked before enabling each feature? | [Deferred work and acceptance checklist](deferred.md) |

## Rust pass-through provider

From the repository root, use rustup with the [pinned toolchain](../rust-toolchain.toml),
`just`, a C toolchain, make, bison, flex, zlib headers, Perl with `IPC::Run`
and matching Clang and libclang versions. Use the fork, not stock PG19:
pgrx generates the callback types from its installed headers.

```sh
git submodule update --init postgres
cargo install cargo-pgrx --version 0.20.1 --locked --jobs 2
just init
just check
```

`just init` builds PG19 with assertions and WAL provider support, installs
it under `.pgrx/pg19` and registers its `pg_config`. The default `PGRX_HOME`
is repository-local; use a dedicated location if overriding it. Re-run
`just init` after changing PostgreSQL sources. Builds default to two jobs.

`just check` runs formatting, Clippy and `just test`. The latter installs
the extension and uses PostgreSQL's TAP harness to start an isolated
cluster, test late-load rejection, observe callbacks across sessions and
verify committed data after an immediate stop and crash recovery.

For a disposable cluster using this build, run `just install`, set
`shared_preload_libraries = 'pg_wspd'` in `postgresql.conf` and restart.
Do not preload the C test provider alongside it. Registration is
cluster-wide; installing the SQL extension exposes diagnostics only.

```sql
CREATE EXTENSION pg_wspd;
SELECT * FROM pg_wspd_wal_stats();
```

`writes` counts completed batches. `logical_bytes` counts newly written
WAL, while `physical_bytes` includes whole-page rewrites. `flushes` counts
completed barriers, not necessarily system calls; `segment_flushes` is
the subset ending on segment boundaries. Counters are shared across
processes and reset when PostgreSQL recreates shared memory. Each counter
is sampled independently, so concurrent writes can affect comparisons.
