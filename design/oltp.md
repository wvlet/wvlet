# OLTP engine

`wvlet-oltp` (JVM and Native) is a log-as-database transactional key-value store: the commit log is the database, and the LSM, replicas, and mirrors are views of a prefix of it. It owns the commit path, reads at a version, client replicas, the batch mirror of its tables into L-Store (`wvlet.lang.oltp.mirror`), and a PostgreSQL wire front end (`wvlet.lang.oltp.pg`). The [system map](../ARCHITECTURE.md) places the module; the [OLTP plan](../plans/2026-12-12-oltp-engine.md) and its milestone plans hold the reasons and measurements.

- L-Store stays the catalog and the analytical store. OLTP doesn't write L-Store tables row by row; L-Store takes OLTP changes in batches through the mirror.
- `wvlet-oltp` depends on `wvlet-engine` (for the mirror's `LogWarehouse`), so the engine must never depend on `wvlet-oltp`. Wvlet queries reach OLTP tables through the `oltp` connector (`wvlet-oltp/.jvm`, registered with `ConnectorFactoryProvider`), which the runner sees only as `wvlet-connector`'s `KeyedTableStore`; see [Language path](#language-path).

## Commit path

```mermaid
flowchart LR
  T[Transaction<br/>reads at its version] -->|CommitRequest| S[Sequencer]
  S --> R[Key-range resolvers]
  R -->|accepted, next versions| L[Commit log<br/>one append + sync per group]
  L --> M[LSM keyed by key, version]
  M --> A[Acknowledge]
  L -.->|truncateBefore| AR[(Object-store archive)]
```

- `OltpStore` runs one sequencer thread. It checks requests in order, gives the accepted ones consecutive versions, appends them to the `CommitLog` as one group with one sync, applies them to the LSM, and only then acknowledges them. A commit is acknowledged only after it is durable in the log.
- `Resolver` splits the key space into key ranges. Each range checks its part of a request: the read set under SSI, the write set under SI. A request commits only when every range accepts it, and only then do the ranges record its writes, so any split decides as one resolver would (`resolvers_decide_same`). Don't let a range record writes before the others decide.
- The resolvers keep the writes of the last `resolverWindow` versions. A read version older than that, or older than the resolvers' first check (such as before a restart), is rejected like a conflict: both fail with `COMMIT_CONFLICT`, and the client retries the transaction.
- The log is either `SegmentCommitLog` (local segment files) or `ReplicatedCommitLog` on 3 `LogNode`s over uni HTTP. An append returns once a majority synced it.
- `SegmentCommitLog` writes each group inside a zero-filled region ahead of its records, extended in steps (`preallocateBytes`, 4 MB), so a commit's fdatasync flushes data without committing a new file size: one device flush instead of a journal commit. Don't append at EOF on the commit path.
  - The records of a segment end at the first position that doesn't decode; zero bytes never decode. On open, everything from there to the end of the last segment is the torn tail of the one unsynced group, whose pages may have reached the disk in any order: it is zeroed, not reported, because it was never acknowledged. An earlier segment must hold only zeros after its records, or the open fails with `CORRUPTED_LOG_RECORD`.
  - Builds before this layout read the zero tail of a rolled segment as damage, so they can't open a log written by a newer build. The OLTP store has no release yet, so there is no protocol feature for it.
- Epochs fence old writers. A writer takes epoch e by creating `epochs/<e>` in the `LogArchive` with put-if-absent, after `epochs/<e-1>` exists, so each epoch has one writer. It then seals a majority of the nodes, recovers from the most up-to-date log among them, and makes that log durable in the new epoch. A node sealed by a later epoch answers "fenced", and an append that can't reach a majority stops the store. `EpochWriter` has the steps of `Epoch.step` as methods.
- The archive holds only acknowledged prefixes, as segments created once with put-if-absent. Truncation archives the records below the cut first; reads of old versions read the archive first, one segment at a time and only as far as the range they read.
- `LsmStore` keys entries by (key, version): a memtable, then sorted runs with non-overlapping, decreasing version ranges, so a point read stops at the first source with an entry. A background thread flushes, truncates the log behind the flushed version, and compacts; commits never wait for it.
- Secondary indexes (`IndexedTable`, `SecondaryIndex`) are entries in the same key space, written in the same write set as their row. There is no asynchronous index maintenance; a row write that skips its index entries breaks `index_consistent`.

## Reads and replicas

- A transaction reads a snapshot at its read version without locks; a read at v returns the log prefix up to v (`replica_reads_prefix`). `beginAt(v)` reads at an older version and fails with `VERSION_EXPIRED` below the oldest one kept.
- `LogPins` names versions after which the log keeps every record (a subscriber's last applied version). Truncation never passes a pin, and a store with a folder keeps pins in a file so a restart honors them.
- A client replica (`ClientReplica`, connected by `ReplicaClient`) starts from a `Checkpoint` of runs the store published to object storage, fetches their blocks only when a read needs them, and applies log tail batches from `ReplicaServer` into a memtable. It serves reads from the checkpoint's horizon to the newest version it applied, rejects a batch that skips versions, and moves to a newer checkpoint when the store no longer holds its next version, when its tail grows past `maxTailBytes`, and at least every `checkpointLookMillis` (10 s). A checkpoint switch waits while a transaction reads below the new horizon.
- Published checkpoints and runs are collected under leases (`Checkpoints.lean`, `reads_published`: no replica reads a deleted run). Each tail request names the replica and its current checkpoint, which renews its lease in `CheckpointLeases` for `CheckpointRetention.leaseMillis` (30 s). After each publish, `CheckpointCollector` deletes the checkpoints below the oldest of the newest `keepCheckpoints` (2), every checkpoint superseded less than `graceMillis` ago (10 min, for readers without a lease), and every live lease, then every run no kept checkpoint names. `noCollection()` turns it off.
  - A replica leases a checkpoint before it reads it, then reads the checkpoint object again; only one still there is safe, since the lease keeps it from then on. A switch needs no new lease: the lease names the older current checkpoint. Don't report a lease above the checkpoint a replica reads.
  - A collection fixes its floor under the lease table's lock, and from then on the store refuses a renewal below that floor (the tail answer says so), so leasing and collecting never interleave. A refused replica stops reading and moves to the latest checkpoint.
  - Leases live in the store's memory, so a store collects nothing until one lease period after it started. A replica stops reading a tenth of the lease before the store can drop it (reads fail with `VERSION_EXPIRED`), and after such a lapse (judged once the tail answer is back) it renews and checks that its checkpoint survived before it reads again. A run that is gone reads as `VERSION_EXPIRED`.
  - `checkpoints/latest` holds the newest version, so `CheckpointStore.latest` reads two objects instead of listing; it lists only when the pointer is missing or names a collected checkpoint.
- Commits from a replica go to the store's sequencer. A commit returns once the replica applied it, and `begin` with a session token waits until the replica reached it, so a client reads its own writes (`read_your_writes`).

## L-Store mirror

`MirrorSubscriber` mirrors OLTP tables into an L-Store database. The format and the commit rule are on [L-Store format: mirrored tables](lstore-format.md#mirrored-tables); this section is the subscriber's side.

- A cut at the store's latest version V applies every whole transaction after the mirror's version as one L-Store commit: for each changed table, a delete file of the changed keys and a file of their new rows (`AddDeletes` + `AddFiles`, [L-Store delete files](lstore-format.md#delete-files)), `wvlet.oltp.version` = V on every mirrored table of the source, and `"oltp:<id>": V` in the commit's `reads`. A cut never splits a transaction. It reads no data file, so its cost follows the rows it changes, not the table size (`Mirror.morCut`).
- `MirrorConfig.withCopyOnWrite()` keeps the keyed rewrite instead: every file whose visible rows hold a changed key is rewritten without them (`Mirror.cowCut`). The two kinds of cut may follow each other on one mirror.
- After a cut lands, a table whose delete files hold more rows than `MirrorConfig.compactAt` of its data files' rows (default 0.2, `withCompactAt`, `noCompactAt()`) is compacted in a commit of its own: `rewrite_files` with delete coverage 0 rewrites every data file a delete file is dated after, and retires every delete file. Any writer may commit a compaction under the `oltp_mirror` rule, and it never conflicts with a later cut, whose delete file still hides the compacted rows (`Mirror.compact`, `compactSince`). A failed compaction only warns.
- Run one subscriber per source. A second one, or a retry after an unknown commit result, can't corrupt the mirror: the `oltp_mirror` rule rejects a cut at or below the mirror's version (`WvletFormal/Oltp/Mirror.lean`).
- The mirror's version is the store pin `mirror:<id>`, moved after the L-Store commit lands, so the log keeps every change the next cut reads.
- A mirror more than `MirrorConfig.maxCatchUpVersions` versions behind (default 1M, `withMaxCatchUpVersions`) catches up in several cuts of at most that many versions. Each moves the pin, so a catch-up's memory stays bounded and a restart resumes from the last cut.
- When the log no longer holds the mirror's next version (a dropped pin, or a new subscriber on an old mirror), a replicated store reads it from the archive (`Mirror.feed`). Only an archive that is empty or starts after that version is `VERSION_EXPIRED`, and the subscriber re-seeds from a snapshot. A hole in the archive, or between the archive and the log, is `CORRUPTED_LOG_RECORD` and fails the cut. A single-node store has no archive, so it re-seeds.
- Conformance: `MirrorSubscriberConformanceTest` replays the `mirror` traces, `MirrorFilesConformanceTest` the `mirrorFiles` traces of cuts of both kinds, re-seeds, and compactions from older bases and delete-file retirements (through `LogWarehouse.rewriteFilesAt`), comparing the rows and the model's data and delete files at every step, and `MirrorFeedConformanceTest` the `feed` traces.

## PostgreSQL front end

`PgServer` serves tables declared with `CREATE TABLE` DDL (`PgSchema`) to Postgres drivers and psql over the simple and extended query protocols; `PgServerMain` runs it on a store folder or in memory.

- Scope: point and secondary-index lookups (`SELECT ... WHERE` an equality on every primary key column, or on one indexed column), `INSERT`, `UPDATE` and `DELETE` by primary key, `BEGIN`/`COMMIT`/`ROLLBACK`, `SET`, and `SHOW`. It is not a SQL engine; analytical queries go to the mirror.
- A primary key may span several columns, and indexes cover one column outside it. A key of several columns escapes every column's encoding but the last (`PgCodec.compositeKey`), so keys can't collide and a leading part of the key is a byte prefix of the keys it starts; a range scan on that prefix depends on it. Single-column keys keep their plain encoding, so existing stores read the same.
- Sessions map onto OLTP transactions: outside `BEGIN`, the statements of one query message share an implicit transaction; inside, they share one until `COMMIT` or `ROLLBACK`.
- SQLSTATE contracts (`PgError`): a commit conflict or an expired read version is 40001, so clients retry as they would under SERIALIZABLE; valid SQL outside the subset (a statement, type, or setting) is 0A000, with the supported subset in the message. Drivers and clients depend on these codes.
- The listener uses `java.net` sockets behind `PgListener` ([platforms](platforms.md)).

## Language path

`OltpConnector` (`type: oltp`) opens a store in this process from `schema` (a file of `create table`/`create index` statements, as `PgServerMain` takes) or `ddl`, and `path` (the folder; in memory without it). The plan is [plans/2026-12-13-oltp-language-path.md](../plans/2026-12-13-oltp-language-path.md).

- One process opens a folder: the connector and `PgServerMain` hold `LOCK` in it (`StoreLock`) and fail fast otherwise.
- A query reads OLTP tables on the wvlet engine as staged source tables. All scans of one store in a statement share one transaction, so they read one version. A filter right above a scan of a table the statement reads once narrows it (`KeyFilters`): equalities on the leading key columns and a range on the next unless it is text (keys sort text as UTF-8 bytes, the engine as UTF-16), or an equality on an indexed column. Scans share the transaction one at a time (`SharedKeyedTransaction.read`), since a `Transaction` isn't thread-safe and engine scans may run in parallel. Only literals of the column's own type narrow it, and the engine still applies the whole filter, so the rows read are a superset of the answer; keep it that way. On DuckDB, the same access selects the rows copied into the staging table (`SourceTableStaging.stageKeyedTable`), read in the statement's shared transaction, which the copies hold until every table is copied.
- `append to <connector>.<table>`, `append … on`, `update`, and `delete` on an OLTP table run in `QueryExecutor.executeSave` as one store transaction, whichever engine is active (`KeyedWrites`). The engine computes the rows to write, and its scans of the store read in that same transaction, so the statement's reads and writes commit together at one version or fail with `COMMIT_CONFLICT`; a statement is never re-run. Inside `transaction { … }`, `QueryExecutor.KeyedBlock` holds one transaction per store, begun at the block's first read or write of it; every statement of the block, direct writes and engine scans, uses it, so the block reads its own writes, and it commits at the block's end only when no test failed. A conflict fails the block with `COMMIT_CONFLICT`, never re-run (L-Store blocks still re-run). With no engine session (DuckDB, Snowflake, a remote server), `executeTransaction` runs the block in a `KeyedBlock` alone, and any other write in it (save, DDL, SQL, flow) fails with `NOT_IMPLEMENTED` before the commit (`checkOnlyKeyedWrites`). A block writes one store: a second OLTP connector, or an L-Store database (`WvletEngineSession.writesDatabase`) next to an OLTP one, fails before anything commits. Write targets resolve through `Connector.keyedTables`, never the read-only catalog adapter.
- `in` on the key, with every other key column fixed by an equality or `in`, reads point gets (`KeyAccess.Keys`, at most `KeyFilters.maxPointKeys` keys); a point get records a read of that key only, not a range.
- Per-call overhead: `StatementPlans` caches compiled plans for `WvletScriptRunner` and for an embedded engine opened with a profile by statement shape (`StatementPlanCache`): the text with the varying characters of each number and plain quoted string masked, so a shape keeps every token's offset and its plan's spans stay valid for each statement of the shape. A shape is cached only when the statement is a query or write whose every table is an OLTP table, or a `transaction { … }` block of only such statements (`QueryExecutor.touchesOnlyKeyedTables`; OLTP schemas don't change while the process runs), there is no access policy (a policy is refreshed and checked per compile), and binding is exact: the compiled plan of the statement with every literal changed equals the cached plan with those literals bound. Any other statement but a query empties the cache, as does an edited source file. Keep the probe: it is what makes binding sound when a literal also shapes the plan (an alias, a folded expression).
- `WvletEmbed.open(baseDir, profile)` reaches OLTP tables on the JVM through the same `QueryExecutor` ([embedding](embedding.md#profiles)).
- `append … on` must name the primary key columns. Plain `append` reads each key first and fails on one that exists; that read makes a concurrent insert of the key conflict, so keep it. `IndexedTable` changes of a table without secondary indexes skip the old-row read (blind writes); a table with indexes must read the old row to remove its entries (`Index.lean`).

## Gates

- **Protocol changes start in Lean.** A change to the resolvers or their check sets, the version window, replica reads or GC, client replica checkpoints, tail batches, read-your-writes, or checkpoint collection and leases, index maintenance, the log tier's epochs (seal, recover, fencing), or the mirror's cuts, compaction, and change feed updates `formal/WvletFormal/Oltp/` first, then regenerates `oltp-traces.json` with `cd formal && lake build && lake exe oltp-traces`, then runs the conformance tests that replay it. The model-to-test map is in [formal verification](formal-verification.md).
- **Run the simulator.** A change to the commit path, the log tier, replicas, or recovery also runs `./sbt "oltpJVM/testOnly *OltpSimulationTest"` (the CI seed set plus the regression seeds), and keeps the simulator's re-implementation in step ([OLTP simulation](#simulation)).
- **I/O goes through uni.** File and object-store access uses uni (`FileSystem`, `IOPath`, `ObjectStore`), so the module builds on Native ([platforms](platforms.md)). Keep `oltpJVM/Test/compile` and `oltpNative/Test/compile` green.
- **L-Store format changes** to the mirror's properties, `reads` keys, or the `oltp_mirror` rule follow the [L-Store format gate](lstore-format.md).

## Simulation

`OltpSim` (test package `sim`) runs log nodes, writers, sequencers, replicas, and clients (or, with the `records` workload, only the log tier under dense appends) in one thread on simulated time, network, and disks (`SimFileSystem`), and each seed draws its own fault rates. It checks the log tier's steps against a transcription of `Epoch.step`, the history against `Commit.accept` and serial execution in version order, index entries against rows, and that no acknowledged commit is lost.

- CI runs a fixed seed set plus the seeds of past bugs (`OltpSimulationTest.regressions`). A failure prints its seed and `OLTP_SIM_SEEDS=<seed> ./sbt "oltpJVM/testOnly *OltpSimulationTest"`; a bug fix adds its seed to `regressions`.
- The simulator re-implements the orchestration of `ReplicatedCommitLog` and `OltpStore` (quorum waits, truncation, group commit) as events. A change to those keeps `LogTierSim` and `TxnSim` in step, and a change to an Epoch or Commit model step updates `EpochModel` or `TxnSim.finalCheck`.
- Long sweeps run on a DGX Spark: `wvlet-oltp/scripts/sim-sweep.sh <from> <to> [chunk] [--records]` takes `~/wvlet-bench.lock` per chunk, so it doesn't overlap benchmarks.

## Known limits

- Commit latency is bound by the log's sync: one sync per group locally, a majority of syncs when replicated. Group commit amortizes it; nothing hides it.
- Commits are optimistic. Under hot keys, conflicting transactions fail with 40001 / `COMMIT_CONFLICT` and retry; there are no locks or waits.
- The replicated log has been benchmarked only with all nodes on one host, so cross-host latency is unmeasured.
