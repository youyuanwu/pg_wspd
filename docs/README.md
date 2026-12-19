# pg_wspd documentation

Start with the [design overview](design.md) for the architecture and scope.
The current fork supports a **native pass-through provider only**.
[Build and test the prototype](architecture/postgresql-wal-api.md#testing-the-native-provider)
before working on external storage.

| Question | Document |
| --- | --- |
| Where does the PostgreSQL fork dispatch WAL I/O? | [PostgreSQL WAL provider API](architecture/postgresql-wal-api.md) |
| When are writes visible and commits durable? | [WAL storage and durability](architecture/wal-storage.md) |
| How does a cluster start and recover without local segments? | [Bootstrap and recovery](architecture/recovery.md) |
| Which PostgreSQL consumers need to use the provider? | [WAL access paths](architecture/wal-access-paths.md) |
| What must be checked before enabling each feature? | [Deferred work and acceptance checklist](deferred.md) |
