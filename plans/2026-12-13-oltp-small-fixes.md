# OLTP small fixes: pgwire folder lock, DuckDB staging, log handle

## Goals

- Stop `PgServerMain` and a Wvlet process from opening the same OLTP folder, which would run two sequencers over one log.
- Stop a query on DuckDB from copying a whole OLTP table when its filter names a key range, point keys, or an indexed value.
- Make `SegmentCommitLog` fail clearly on an append after `close()`, and close its file handle when the constructor fails.

## Background

- `OltpConnector` takes `LOCK` in the store folder through a JVM-only `FileChannel.tryLock`. `PgServerMain` lives in the shared (JVM + Native) sources and takes no lock; design/oltp.md warns about it.
- On the wvlet engine, an OLTP scan reads only the rows `KeyFilters` allows, in one shared transaction per store. On DuckDB, `stageTable` reads the whole table through `catalog.scan`, in its own transaction, and copies it as JSON lines.
- After #3207, an append after `close()` no longer throws an NPE: `handle == null` makes it open a new segment and keep writing. That is a silent write after close, so it still needs a clear error.
- `open()` opens the last segment's handle and then may zero a torn tail and sync; a failure there leaks the handle.

## Design

- Lane: Express — clear diagnoses, small fixes, no always-gate area.
- **Folder lock:** move the lock into a shared `.jvm-native` helper (`java.nio` `FileChannel.tryLock`, which Scala Native's javalib implements), used by both `OltpConnector` and `PgServerMain`. `PgServerMain` takes it before opening the store and exits with the same "open in another process" message. Remove the warning from design/oltp.md.
- **DuckDB staging:** when the staged table is an OLTP table, copy the rows `KeyAccess` selects, read through the statement's `SharedKeyedTransaction`. All copies of one store in a statement then read one version, as on the wvlet engine, and a write statement's reads join its transaction.
- No `Optimization` toggle: the change is in the runner's staging, not the engine or its plans, and DuckDB still applies the whole filter, so results cannot change.
- **Log handle:** `append` after `close()` throws `UNEXPECTED_STATE` ("log is closed"); `open()` closes the handle when it fails.
- Tests: a second `PgServerMain` open of a locked folder fails; a DuckDB query over an OLTP table stages only the matching rows; append-after-close error; a constructor failure after the handle opens leaves no handle open.

## Alternatives and Why Not?

- Add a lock primitive to uni: right long-term home, but needs a uni release; the `.jvm-native` helper follows `PgTransportCompat`.
- Push the filter into DuckDB SQL over the full copy: still moves every row.
