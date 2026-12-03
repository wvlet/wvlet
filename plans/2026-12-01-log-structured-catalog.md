# L-Store: a log-oriented database for the Wvlet catalog

Status: accepted for the hackathon (2026-12-02). Implementation starts with the PR chain under [Day-by-day tasks](#day-by-day-tasks). Measurements below come from a throwaway spike.

## Requirements

### L-Store

L-Store is a log-oriented database. Its log is the source of truth: a commit is one log append, and every other state (tables, indexes, segments) is derived by replaying the log and can be rebuilt from it.

**Terms**

| Term | Meaning |
| --- | --- |
| Database | One log at one location (a folder or an object prefix). It is the unit of transaction and of versioning |
| Table | A relation in a database, with a key and a schema. A database holds many tables |
| Version | The `seq` of a committed batch. Versions of a database are dense and totally ordered: 1, 2, 3, … |
| Snapshot | A database or table read at a version. A named snapshot is a label for a version |
| Branch | A named, writable line of versions inside a database. `main` is the default branch. A branch starts from a parent branch at a version (`fork_seq`) and has its own log after it |
| Transaction | A set of operations on tables of one database, committed at one version or not at all |

**Functional requirements**

- **R1. A database is the unit of transaction.** A transaction may change any number of tables in one database, and it commits atomically at one version. A transaction never writes to two databases.
- **R1a. Multi-table commits.** Several table updates commit in a single commit: create, `save to`, `append to`, drop and schema changes on any tables of the database, from one statement or from several. Changes are staged first, invisible to readers, and then committed to the catalog in one log append. Readers see all of them at one version or none of them. Examples:
  - a `wvlet build` that refreshes ten models publishes all ten at once
  - an agent that writes a fact table and its summary table never exposes one without the other
- **R2. A database contains many tables.** Tables are created, dropped and renamed by transactions. A dropped name can be reused, and the reuse is a new table.
- **R3. Sequential versioning.** Every commit gets the next version of its database, as Iceberg snapshots do for one table, but across all tables of the database. Versions are never reused or renumbered.
- **R4. Snapshot reads.** Any version still retained can be read: every table of the database as of that version, including tables since dropped and old schemas. A read pins one version and sees nothing committed after it.
- **R5. Branches.** A branch is created from a branch of the same database at a version, without copying data or log. Commits to the branch and to its parent are not visible to each other. A transaction writes to one branch. Merging a branch back is not supported: a branch is for isolated work, such as an agent's sandbox, and is read or dropped, never merged.
- **R6. Isolation by validation.** A transaction states conditions on what it read. It commits only if they still hold at the version before its own. Blind appends carry no conditions, so concurrent appends never conflict.
- **R7. Reads of one's own writes.** A commit returns its version, and a reader in any process can wait for that version.
- **R8. Several databases in one session.** A session attaches databases by path and joins their tables. Each database is pinned to its own version for a statement.
- **R9. Queryable state.** Every table of a database, including the catalog's own tables, is readable with the same query language and engine as user data.

**Non-functional requirements**

- **N1. Durability.** A commit is acknowledged only after its log record is durable: `fsync` on local disk, the object store's acknowledgement remotely.
- **N2. No server needed.** One format and protocol work on a local folder and on an object store, with put-if-absent as the only concurrency primitive. A service may be added later as an optimization, never as a requirement for correctness.
- **N3. Crash safety.** A crash at any step leaves either a committed batch or no batch. A reader never sees a partial batch, and a committer never reports a commit that did not happen.
- **N4. Deterministic replay.** Replaying the same log gives the same state in every process and on every platform.
- **N5. Scale.** Millions of tables per database, and millions of data files per table. Targets from the spike: replay of 1M table creations in about 1 s; name lookup p99 under 1 us.
- **N6. Throughput.** Group commit carries throughput: local disk does about 120 log appends/s, and about 65K commits/s with 1,024 clients at a p99 near 22 ms. Commit latency on S3 is to be measured.
- **N7. Platforms.** JVM, Scala Native and Node.js. The browser reads a database but does not commit.
- **N8. Open data.** Data and index files are plain Parquet, so other engines can read them by path.

### Applications

- **A1. Table catalog.** The catalog is an L-Store database whose tables describe user tables: `system.tables`, `system.columns`, `system.snapshots` and `system.commits`. The catalog is stored in L-Store itself, so its history, snapshots and branches come from R3–R5 with no extra mechanism.
- **A2. Partition file index.** Each user table's data files are rows of `system.partitions`, with row count, size, schema version and per-column min / max / null count. Large tables attach Parquet entry files by pointer (`system.entry_files`). Pruning is a query on these tables at the pinned version.
- **A3. Table data.** User rows are Parquet data files referenced by the partition index. Adding and retiring files are catalog operations, so data changes and catalog changes commit in one transaction (R1), and snapshots and branches cover data without copying it.

**Not required in the first version**

- User rows stored in the log. Small writes inlined in the log and compacted later, as DuckLake and LTAP do, may come later.
- Merging branches.
- Deletes and updates of rows, and data file compaction.
- Garbage collection of retired files and old versions.
- Replication over the network, an HTTP service, and access control.
- Transactions across databases, and branches or clones across databases.
- Replacing the SQLite and PostgreSQL stores of flow runs and activity items.

## Goals

- A catalog for the wvlet engine in which the log is the database: a commit is one log append, and all other state is derived by replaying the log.
- Table creation and lookup at millions of tables, with a history of each table's schema.
- Ingestion in which concurrent appends never conflict.
- One session reads and writes several catalogs at different paths, and joins their tables.
- Table snapshots and writable zero-copy clones, whose cost does not depend on the table's size.
- The catalog is a database itself: its state is a set of relations that users query at any `seq`, in the same language and with the same engine as their data.
- Partition entries (one per data file) kept as columns with min / max / null count per data column, and pruned by the query engine.

## Non-goals for the first version

Replacing the SQLite and PostgreSQL stores of flow runs and activity items. Deletes and updates, data file compaction, garbage collection, merging branches, replicas over the network, an HTTP service, access control, transactions that write to several catalogs, and clones across catalogs. The Iceberg warehouse stays as it is.

## Background

- The `warehouse` connector property stores Iceberg tables in folders, and the folder listing is the catalog. A session registers every table when it starts, so it cannot hold millions of them. Each commit rewrites metadata files.
- #1959 (SQL catalog) and #2372 (single-writer store with file locks) were closed unmerged. This plan keeps #2372's global sequence number, `added_seq` / `removed_seq` visibility, and columnar segments. It replaces its file locks with put-if-absent objects, so it needs no new uni primitives.
- uni has `ObjectStore.putIfAbsent` for S3, GCS, and Azure, and its dataset writer returns the files it wrote.

## Design

| Aurora | Here |
| --- | --- |
| The log is the database; the writer ships only redo records | A commit appends one batch to the log; nothing else is written on the commit path |
| LSN | `seq`, the batch number |
| Storage quorum makes the log durable | `fsync` locally, the object store's durability remotely |
| Volume epoch fences a stale writer | `log/<seq>` is put-if-absent, so a stale writer cannot take a taken `seq` |
| Storage nodes apply redo to pages in the background | Appliers replay batches into relations; a background job writes them as Parquet and publishes a root |
| Read replicas consume the log | Any process follows the log; a read is pinned to a `seq` |
| Crash recovery without a redo pass at the writer | Load the latest root, then replay the tail |

### Layout

One folder (or object prefix) per catalog. Catalogs commit independently, and a snapshot of several tables exists only within one catalog.

| Path | Content |
| --- | --- |
| `catalog.json` | Catalog id (UUID) and format version. Put-if-absent, so two processes cannot create two catalogs at one path |
| `log/<seq>` | One batch: batch id, then transactions (transaction id, operations), with CRC32C. Immutable |
| `root/<seq>` | Which Parquet segments hold each relation's state up to `seq`. Put-if-absent, so any process may write it |
| `segments/<relation>/<id>.parquet` | Rows of a system relation |
| `entries/<table_id>/<id>.parquet` | Partition entries written by a client or by compaction |
| `data/<table_id>/<id>.parquet` | Data files, shared by every branch |
| `staging/<tx_id>` | A staged changeset: base version, branch, operations, conditions. Removed on commit or discard |
| `branches/<name>/branch.json` | Parent branch and `fork_seq`. Put-if-absent, so a name is created once |
| `branches/<name>/log/<seq>`, `branches/<name>/root/<seq>` | The branch's own batches (from `fork_seq + 1`) and roots. `main` uses `log/` and `root/` at the top |

### Layers

- **L-Store** (generic log store): the log, put-if-absent, replay, relations defined by a schema, keyed upserts and removes with conditions, `seq` pinning, roots. It knows nothing of tables, files, or snapshots.
- **Catalog** (on the log store): the relations below and the meaning of its operations.
- Each consumer has its own log. This keeps the store usable for other state later without a rewrite.

### Commit

1. The client uploads data files, then submits a transaction: operations, plus conditions on what it read.
2. A committer collects waiting transactions. It validates each against the state at `seq - 1` plus the earlier transactions of the batch.
3. It puts `log/<seq>` if absent. On success every transaction in the batch is committed at `seq`.
4. If another process took `seq`, it replays that batch, validates its transactions again, and tries `seq + 1`. Appends pass again without new uploads; a transaction whose condition no longer holds is rejected.

- **One log order, with one preferred committer.** Any process may commit, and put-if-absent orders them. A process should batch its commits through one committer, since competing processes lose races. A later service may choose a preferred committer by lease; the lease is only an optimization, and correctness never depends on it.
- **A used `seq` is never freed.** If `log/<seq>` were deleted, a writer that stopped before it could take it again and believe it committed. In the first version log files are never deleted, and the object store has no lifecycle rule on `log/`. Truncation later replaces old batches with tombstones or adds a floor that writers check.
- Only committed transactions are in the log, so replay never decides anything. Replay must be deterministic: no clock, random value, or hash iteration order. Timestamps are in the record.
- **Unknown result.** A put that times out may still land. The committer reads `log/<seq>` and compares the batch id. Until that is settled it retries the same bytes at the same `seq`, and never reports failure: the client gets success, conflict, or "unknown" with its transaction id.
- Locally, put-if-absent is: write a temporary file, `fsync`, hard-link it to `log/<seq>` (fails if it exists), `fsync` the folder. A reader therefore never sees a partial batch.

Operations: `CreateTable`, `DropTable`, `RenameTable`, `SetSchema`, `AddFiles` (entries inline), `AttachEntries` (a pointer to a Parquet file of entries), `RetireFiles` and `RetireAll` (used by `save to`), `CreateSnapshot`, `CloneTable`. Operations are logical only: compaction never writes to the log.

### State and reads

- Every entity keeps versions with `added_seq` / `removed_seq`. A read at N sees `added_seq <= N and (removed_seq is null or removed_seq > N)`.
- The applier adds versions and then publishes the applied `seq`, so readers take no locks. A statement pins one `seq` and reads every table at it. A client reads its own writes by waiting for the `seq` its commit returned.
- Names are looked up on demand, and listing is paged. Schemas are interned by content.
- **Schema history.** A table has schema versions, each with the `seq` it starts at. Column ids are never reused, so dropping and adding a name gives a new column. A data file records its schema version. A missing column reads as null, and a widened type is cast.
- **Names and tables are separate.** Recreating a dropped name makes a new table id.

### The catalog as relations

The log's operations are changes to a fixed set of relations. Each relation is stored as recent rows (replayed from the log, in memory) plus immutable Parquet segments, and every row has `added_seq` / `removed_seq`.

| Relation | One row per |
| --- | --- |
| `system.tables` | table, with its name, parent, and `fork_seq` |
| `system.columns` | column of a schema version |
| `system.partitions` | data file: table, path, rows, bytes, schema version |
| `system.entry_files` | Parquet file of partition entries: table, path, entry count, rows, and min / max per column over all its entries |
| `system.snapshots` | named snapshot |
| `system.commits` | transaction: `seq`, author, kind, time |
| `system.partition_stats` | data file and column: min, max, null count as text, for people. A view, not stored |

- **Queries.** A statement pins one `seq` per catalog, for its data and its relations, so a join of `system.partitions` and a table is consistent. Reading at an older `seq` shows the catalog as it was: tables since dropped, old schemas, old files. The first version takes the `seq` or a snapshot name as an option of attaching the catalog, with no new syntax.
- **Read only.** Users change the relations only through DDL and writes, which are checked operations.
- **Bootstrap.** The relations' own schemas are fixed in code and versioned by the root format. Their segments are listed in the root, not in the relations, so reading the catalog never needs the catalog.
- **Point lookups** (a name, a table id) use an in-memory index, not a scan. Scans and filters use the engine. Later, segments sorted by key with Bloom filters can serve cold names without keeping them in memory.

### Roots: compaction is not a commit

- A root at S names segments whose rows equal the replay of the log up to S. A process compacts by writing segments, then `root/<S>` if absent. A reader adopts a root by swapping its base and keeping the recent rows with `seq > S`, including removals of rows that are in the segments.
- Segments keep removed rows with their `removed_seq`, so a read at N < S gives the same result from the root at S.
- Roots are only an access path. Losing one, or having two processes compact differently, changes no query. This replaces both the checkpoint and the index segment commit of an earlier draft, and the race between compaction and removal goes away with them.
- Row identity must not depend on the layout: a file's id is `(seq, transaction, ordinal)`, stored as columns when rows are rewritten.
- Incremental: a root reuses the segments of relations and tables that did not change.

### Partition entries: inline rows or a pointer to Parquet

| Form | Used for | Log cost |
| --- | --- | --- |
| Inline in `AddFiles` | Small commits and small tables | One row per file |
| Pointer in `AttachEntries` | Bulk loads, imports, and compacted tables | One row, whatever the number of files |

- An entry file has one row per data file: `file_id, path, rows, bytes, schema_version`, and typed `c<id>_min, c<id>_max, c<id>_nulls` per data column. Types differ per table, so an entry file belongs to one table.
- **A loader writes the entry file itself**, so registering a million files is one log record. It does not know its `seq` yet: `added_seq` is inherited from the pointer, and a file's id is the pointer's id plus its row number.
- **Validation at commit** reads the entry file's footer, not its rows: the table, schema version, and row count must match the pointer, and statistics columns must have the declared types. A checksum of the file is in the pointer. The paths inside are trusted to the writer in the first version.
- **Removing a file that a pointer holds** adds a removal row `(pointer, row number)`. `RetireAll` removes the pointers themselves, so `save to` over a large table is also one small record.
- **Compaction** rewrites a table's inline rows and small entry files into larger ones, sorted to cluster min / max, with `added_seq` and `removed_seq` stored per row.

### Pruning is a query on the catalog

1. `system.entry_files` rows of the table, visible at N, whose min / max can match.
2. The surviving entry files, filtered by row-group statistics and then by row.
3. Recent inline rows, filtered the same way, minus removals.

- `x >= a` becomes `x_max is null or x_max >= a`. Pruning may keep too many files and must never drop a matching row. No statistics keeps the file; a truncated string max is rounded up; a float column with NaN has no statistics; a file is dropped for nulls only when `nulls = rows`.
- The same plan is what a user gets by querying the relations, so `explain` can show why a file was read.
- Catalog queries made while planning do not trigger catalog queries: their sources are the segments and rows themselves.

### Snapshots and clones

- A table snapshot is `(name, table_id, seq)`. A snapshot of the whole catalog is `(name, seq)`: the log orders every table, so it costs the same.
- A clone is a table with `(parent_id, fork_seq)`. Its files are the parent's at `fork_seq`, minus the clone's removals, plus its own. Later commits to either are not visible in the other. Dropping the parent does not affect the clone.
- **Branches (R5).** A branch lives inside its database: `branches/<name>/` holds `branch.json` (parent branch, `fork_seq`) and the branch's own log and roots. Versions up to `fork_seq` are read from the parent's log, and the branch's log starts at `fork_seq + 1`. Nothing is copied, and no change to the batch format is needed. `data/`, `entries/` and `segments/` are shared by all branches, so paths stay relative to the database root and a branch never copies files. The parent must keep its log and files up to `fork_seq` while the branch exists. That holds while nothing is garbage-collected, and becomes a retention rule when garbage collection comes.
- Chains are at most 8 deep. A deeper clone copies its ancestor's entries.

### Several catalogs in one session

Paths are locations, the id in `catalog.json` is the identity, and an alias is a name in one session.

```wvlet
use 'data/prod' as prod
use 'data/prod' as before at version 120
create database 'scratch' as dev

from prod.main.orders
join dev.main.labels on id
save to dev.main.labeled_orders
```

- **Attach.** `use '<path>' as <alias>` parses today and the engine rejects it. The engine attaches a path that holds `catalog.json`; other paths keep their meaning. A missing database is an error, so a typo doesn't create one; `create database '<path>' as <alias>` creates one. `at version N` or `at snapshot <name>` pins the alias, and a pinned alias is read-only. See [Syntax](#syntax).
- **Profiles.** Connector property `catalogs: {prod: <path>, dev: <path>}` attaches at session start. These open on first use, so a catalog that can't be reached fails only the statements that name it. A profile may also set the default catalog, which can be the Iceberg warehouse.
- **One instance per id.** Two aliases, or two paths, of one catalog share one log follower and one set of relations. An alias adds only a view: the pinned `seq` and whether it can write. Attaching one catalog twice at different versions compares two points in time.
- **Attach does not list tables.** It reads the latest root and the log after it.
- **Names.** `alias.schema.table`; the relations are `alias.system.tables` and so on. One- and two-part names are in the current catalog and never search other aliases, so attaching a catalog can't change what an existing query reads. An alias equal to a connector's benchmark catalog (`tpch`, `tpcds`), the default catalog, or another alias is an error. `system.catalogs` lists the session's aliases with their id, path, pinned `seq`, and mode.
- **Keys.** Anything cached for a table is keyed by (catalog id, table id, `seq`), never by its name or alias.
- **Paths inside a catalog are relative to it**, so it can be moved or copied as a folder. An absolute path, a URL, or `..` in an entry is refused: attaching an untrusted catalog must not read other files. Servers also check the attached path against their allowed prefixes.

**Reads pin a vector.** A statement pins a `seq` for each catalog it names, before planning. There is no global order between catalogs, so a reader could see table B in `dev`, derived from `prod` at 10, next to `prod` at 9.

- Each commit records the pins its statement read in other catalogs: `reads: {catalog id: seq}`. The state keeps the largest per catalog.
- When pinning, a reader that also names a recorded catalog advances its pin to at least that `seq`, and repeats until nothing changes. A pinned `at version` can't advance: it is read as asked, with a warning.
- This gives causal consistency between the catalogs a statement names, not one serializable order. It also records lineage for derived tables.
- Pins are by id, so a catalog at a new path still matches. A copied folder has the same id and then diverges: see risks.

**A transaction writes one catalog.** Reading several and writing one is a normal commit. Writing two in one transaction is an error rather than two commits, one of which may fail.

**Data is not shared across catalogs.** `save to dev.main.t` from a `prod` table copies rows. A clone must stay in its catalog, since the owner would not know which files another catalog still reads.

**What the code does today** (probed on main at 18ec6a573):

- `use '<path>' as x` on the engine is NOT_IMPLEMENTED, and `create` can't be an option name because it is a keyword.
- `save to prod.main.t` with no catalog `prod` succeeds in memory and makes a table keyed `prod.main.t`. An unknown catalog in a write has to be an error.
- `use prod.main` with no catalog `prod` succeeds.
- `from prod.main.t` fails at run time, but the compile-time catalog falls back to ignoring the catalog part (`EngineCatalog.compileCatalog`), so the name can be typed with the columns of `main.t`. Catalog-qualified names must resolve through the attached catalogs and never fall back.

### Engine

- A `Warehouse` trait is extracted, with the Iceberg folder and this catalog as implementations. A session holds several, by alias, and `TableWriter` gets the one its target names.
- A table source over an explicit file list, which keeps row-group parallelism and row filters, resolved per statement at the pinned `seq`.
- Pruning sits behind an `Optimization` toggle listed in `OptimizerOptionsTest`.
- Snapshot and clone are a Scala API first; their statements are in [Syntax](#syntax).

### Syntax

Versions, branches and multi-table commits are everyday operations, so each one has its own statement form instead of a `with` option. The forms reuse `use … as`, `create` / `drop` / `show`, and blocks.

| Operation | Wvlet | SQL files |
| --- | --- | --- |
| Attach a database | `use 'data/prod' as prod` (parses today) | — |
| Create a database | `create database 'scratch' as dev` | — |
| Read a table at a version | `from orders at version 120` | `FOR VERSION AS OF 120` |
| Read at a named snapshot | `from orders at snapshot month_close` | — |
| Pin a database for the session | `use prod at version 120`, `use 'data/prod' as before at version 120` | — |
| Name the current version | `create snapshot month_close` | — |
| Clone a table | `create table orders_test clone orders [at version 120]` | `CREATE TABLE … CLONE …` |
| Create a branch | `create branch exp [at version 120]` | — |
| Work on a branch | `use branch exp`; for one read, `from orders at branch exp` | — |
| Drop or list branches | `drop branch exp`, `show branches` | — |
| Commit several writes at once | `transaction { … }` | `BEGIN; … COMMIT;` / `ROLLBACK` |

```wvlet
use 'data/prod' as prod
create branch exp
use branch exp

transaction {
  from 'raw/orders.parquet'
  save to orders

  from orders
  group by order_date
  agg _.count as n
  save to daily_orders

  -- audit: runs on the staged overlay; a failure publishes nothing
  test daily_orders.count > 0
}

from orders at branch main      -- unchanged
from orders at version 120      -- time travel
```

- `at`, `version`, `snapshot`, `branch`, `database` and `transaction` are soft keywords, as `table` is. They stay usable as table and column names, which matters because `version` and `transaction` are common column names.
- `at …` is accepted only right after a table reference, or after `use <alias>` / `use '<path>' as <alias>`.
- An alias or table pinned with `at` is read-only.
- `transaction { … }` commits at the end of the block, at one version. An error or a failed `test` discards everything staged in it. A lost race is retried without the user noticing, and a real conflict re-runs the block up to 3 times. There is no separate prepare-and-commit step: write-audit-publish is the `test` statements in the block. Blocks don't nest, and a block writes to one database.
- On DuckDB and Snowflake, `transaction { … }` compiles to `BEGIN TRANSACTION; … COMMIT;`. Targets without transactions reject it at compile time.
- Each form lands with the PR that implements it, together with `website/docs`, `for-ai-agents.md` and the bundled skill (`SkillSnippetTest`).

## Implementation design

This section turns the design into code for the hackathon. Each item names where the code goes and what the API looks like. Names are proposals.

### Decisions taken here

These follow the recommendations in the open decisions. Change any of them before day 1.

- **Prototype in wvlet, not uni.** L-Store, the generic log store, is its own module that depends only on uni, so it can move to uni once a second consumer exists. Changing uni needs a release and a `UNI_VERSION` bump per iteration, and the design needs no new uni primitive.
- **The log holds metadata only.** User rows go to data files. Inlining small writes, as DuckLake and LTAP do, is a later option.
- **Local disk first, S3 as a stretch goal.** Day 3 measures S3 put latency (p50/p99) even if the S3 log is cut, because LTAP and DuckLake both keep object-store puts off the commit path.
- **Cross-catalog `reads` are recorded, not enforced.** Pins take each catalog's latest `seq`.
- **The Lean models come before the code** (below), with fixtures replayed by conformance tests as the other models are.

### Modules

| Module | Platforms | Depends on | Contents |
| --- | --- | --- | --- |
| `wvlet-lstore` (new, `wvlet.lang.lstore`): L-Store | JVM, JS, Native (Pure) | uni | Log storage, batch codec, committer, follower, generic relations with `added_seq` / `removed_seq`, roots |
| `wvlet-engine`, package `catalog.log` | JVM, JS, Native | `wvlet-lstore` | Catalog operations and validation, `LogWarehouse`, the `system.*` sources, entry files, pruning |
| `wvlet-runner` | as today | | `use '<path>' as alias` and profile `catalogs` in `WvletEngineSession` |

`wvlet-lstore` must not import `wvlet.lang.*`. This keeps the move to uni a package rename.

### Log storage

```scala
/** Where a log lives: a local folder or an object prefix. Paths are relative to the catalog root */
trait LogStorage:
  def read(path: String): Option[Array[Byte]]
  /** Creates `path` with `bytes` unless it exists; true when this call created it */
  def putIfAbsent(path: String, bytes: Array[Byte]): Boolean
  /** Names under `prefix`, sorted, starting after `after` */
  def list(prefix: String, after: Option[String] = None, limit: Int = 1000): Seq[String]
  /** For segments and entry files only, never for log/ or root/ */
  def put(path: String, bytes: Array[Byte]): Unit
```

- **`LocalLogStorage`** (platform code behind `LocalLogStorageCompat`):
  - JVM: write `tmp/<uuid>`, `FileChannel.force`, then `Files.createLink(log/<seq>, tmp)`. A link to a taken name fails, which gives put-if-absent. Then delete the temp file and `force` the folder.
  - Native: `link(2)` and `fsync(2)`.
  - Node: `fs.linkSync` and `fs.fsyncSync`.
  - Day 1 is JVM only. JS and Native throw `NOT_IMPLEMENTED` until day 3.
- **`ObjectLogStorage`** wraps uni's `ObjectStore` (`putIfAbsent`, `get`, `list`) for S3, GCS and Azure.
- **`MemoryLogStorage`** works on every platform and backs most tests. uni's `MemoryObjectStore` is in uni's test sources, so wvlet can't use it.
- **`FaultyLogStorage`** wraps another storage. It can drop the ack of a put that succeeded, delay a put until after a later one, duplicate a put, or crash between steps. It is the only way the commit-protocol tests reach those cases.
- Log names are fixed width (`log/00000000000000000042`), so listing order is `seq` order. `list(after = …)` finds the tail.

### Batch format

- Encoding: a hand-written MessagePack encoding over uni's packer, not Weaver's case-class derivation. The log format must not change when someone renames a field.
- Layout: magic `WVLG`, format version, batch id (UUID), committer id, wall time, transactions, then CRC32 over everything before it. uni's `CRC32Compat` runs on every platform, so CRC32 replaces the design's CRC32C for now.
- **Transaction:** transaction id, author, `reads` map, conditions, operations.
- **Operation:** a tag number plus fields.
  - Tags are never reused.
  - An unknown tag fails replay with a new `StatusCode`, `UNSUPPORTED_LOG_FORMAT`, rather than skipping the operation.
- Golden-bytes tests fix the encoding of each operation.

### Commit path

```scala
class Committer(storage: LogStorage, follower: Follower, rules: CommitRules, maxBatch: Int = 256):
  /** Blocks until the transaction is committed, rejected, or unknown */
  def submit(tx: Transaction): CommitResult // Committed(seq) | Conflict(reason) | Unknown(txId)
```

1. Callers enqueue transactions. One committer thread drains up to `maxBatch` of them; this is the group commit.
2. It validates each transaction with `rules.validate(state at seq - 1 plus the earlier transactions of the batch, tx)`.
3. It calls `putIfAbsent(log/<seq>)`.
4. On losing the race, it replays `log/<seq>` through the follower, validates again, and tries `seq + 1`.
5. On a timeout or I/O error, it reads `log/<seq>`:
   - Our batch id there means committed.
   - Another batch id means it lost the race, so it goes to step 4.
   - Nothing there means it retries the same bytes at the same `seq`.
   - After N tries it reports `Unknown` to the callers.

`CommitRules` is the catalog's validation. The log store knows only that a transaction either passes or fails, never why.

### State and relations

```scala
/** A relation of the log store: rows with a key, each version carrying added and removed seq */
trait LogRelation[K, R]:
  def at(seq: Long): RelationView[K, R] // lookup(k), scan(): Iterator[R], visibility applied

class LogState(relations: Seq[LogRelation[?, ?]]):
  /** Published after a batch is fully applied */
  def appliedSeq: Long
  /** Deterministic: no clock, no random value, no hash iteration order */
  def apply(batch: Batch, seq: Long): Unit
```

- Recent rows are in memory: per key, a version list sorted by `added_seq`. A read at N picks the version visible at N.
- The applier writes every relation of a batch first and only then publishes `appliedSeq`. Readers take `appliedSeq` once per statement and never lock.
- `Follower` tails `log/` and applies batches. A writer reads its own writes by waiting until `appliedSeq >= seq`.
- Roots come on day 3:
  - `root/<S>` is a small MessagePack file. It lists each relation's segment files and the format version.
  - A `Compactor` writes Parquet segments through uni's writer, then puts `root/<S>` if absent.
  - Adopting a root swaps a relation's base for its segments and drops recent rows with `seq <= S`. A conformance check runs the same reads before and after.

### Catalog operations (engine, `catalog.log`)

| Operation | Validation at commit | Relations changed |
| --- | --- | --- |
| `CreateTable(name, schema, ifNotExists)` | The name is free at seq - 1 | `tables`, `columns` |
| `DropTable(tableId)` | The table is visible | `tables` (removed) |
| `RenameTable(tableId, newName)` | The table is visible and the new name is free | `tables` (new version) |
| `SetSchema(tableId, schema)` | Column ids are new or unchanged; only widening casts | `columns` |
| `AddFiles(tableId, schemaVersion, entries)` | The table is visible; the schema version exists | `partitions` |
| `AttachEntries(tableId, path, count, rows, checksum, minMax)` | The footer matches the pointer (read at submit, before the batch) | `entry_files` |
| `RetireFiles(tableId, fileIds)` / `RetireAll(tableId)` | The files are visible | `partitions`, `entry_files` (removed) |
| `CreateSnapshot(name, tableId?, seq)` | The name is free | `snapshots` |
| `CloneTable(name, parentId, forkSeq)` | The parent is visible at `forkSeq`; the chain is at most 8 deep | `tables` |

- Every transaction also adds a `commits` row.
- Appends carry no read conditions, so concurrent appends never conflict.
- `save to` is `RetireAll` of the files visible at `base` plus `AddFiles`. Its condition, that no file was added or retired since `base`, makes a concurrent append or a drop and re-create fail it. The conditions of every operation are in [Conflicts and retry](#conflicts-and-retry).

### Multi-table commits: stage, then commit (R1a)

A transaction has two phases. **Staging** does the expensive work and is invisible to readers. **Commit** is one small log append that makes everything staged visible at one version.

```mermaid
flowchart LR
  W["write statements"] --> S["stage<br/>data files + entry files<br/>+ staged changeset"]
  S --> A["audit (optional)<br/>read the overlay, run checks"]
  A --> C["commit<br/>validate, append log/&lt;seq&gt;"]
  S -.-> R["discard"]
```

**1. Stage.**
- Each write statement uploads its data files and entry files and records its catalog operations in a **staged changeset**. The data files go under `data/<table_id>/<tx_id>-<n>.parquet`.
- The changeset holds: the transaction id, the base version it was staged on, the target branch, the operations, and their conditions.
- The changeset is kept durably at `staging/<tx_id>`, rewritten after each statement, so a long build can resume after a crash and its commit happens at most once. Staging has no syntax of its own: a `transaction { … }` block or a build stages, and commits at its end.
- Nothing in the log points at staged files, so readers never see them.

**2. Audit (optional).**
- Statements inside the transaction read the overlay (the base version plus the staged operations). `test` statements in a `transaction { … }` block run on exactly what would be published, and a failed test discards the changeset.
- This is the write-audit-publish pattern that Iceberg implements with branches. L-Store branches don't merge, so staging is where audit happens.

**3. Commit.**
- The committer validates the changeset against the parent of the version it will take: the version before its own, plus the earlier transactions in the same batch. Then it appends it in one log record, so every staged change becomes visible at that version.
- A staged changeset is committed at most once: the commit records `tx_id`, and validation rejects a `tx_id` already in `system.commits`.
- A large changeset puts its entries in entry files attached by pointer, so the record stays small.

**Discard.** Deleting `staging/<tx_id>` drops the changeset. Its files become orphans, which garbage collection (not in v1) finds by transaction id.

```scala
class StagedChanges(catalog: LogCatalog, branch: String, base: Long):
  def txId: String
  def stage(op: CatalogOp): Unit   // after the op's files are uploaded; persists staging/<tx_id>
  def overlay: CatalogView         // base + staged operations: reads and audits see this
  def commit(): CommitResult       // validate, then one log record at one version
  def discard(): Unit
object StagedChanges:
  def resume(catalog: LogCatalog, txId: String): StagedChanges
```

**Conditions: as narrow as Iceberg's conflict checks.** Each operation stages the narrowest condition that keeps it correct, so few commits abort:

| Operation | Condition at commit | Survives a concurrent … |
| --- | --- | --- |
| `append to` (`AddFiles`) | the table is visible | anything but a drop |
| `RetireFiles(ids)` (copy-on-write `delete`, `append to t on k`) | those files are still live, and no file added since `base` has min / max that can match the statement's predicate | append outside the predicate; retiring other files |
| `save to` (`RetireAll` of the files visible at `base`, plus `AddFiles`) | no file was added or retired since `base` | schema-only changes |
| `SetSchema` | the schema version is unchanged | file changes |
| `CreateTable`, `RenameTable` | the name is free | everything else |
| `DropTable` | the table is visible | everything else |

- The predicate check is a pruning query on the partition index (A2) at the new head, the same check that Iceberg's conflict-detection filter makes over its manifests.
- `save to` aborts on a concurrent append, so its result is always one serial order. Retiring only the base files would never abort, but it would keep appended rows next to the replacement.
- Tables that are only read get no condition, so write skew is possible. Read conditions for serializable transactions are a later option.

### Conflicts and retry

- **Staged files are never rewritten on retry.** Operations refer to data files and entry files by path or pointer, so a retry re-validates and re-encodes one batch record of a few KB. Iceberg rewrites its manifest list and `metadata.json` on every retry; L-Store has no such file, because state comes from replay.
- **A lost race is not an abort.** The committer is also a follower, so it applies the batch that won `log/<seq>` anyway, re-validates against it, and tries `seq + 1`. The client sees nothing.
- **Re-validation is incremental.** Each table keeps the version of its last change (`last_change_seq`, and the last file-set change). Validation looks only at the changeset's tables and the batches since `base`, never at the whole log.
- **One failing transaction leaves the batch.** In a group commit each transaction is validated on its own, so one that fails is dropped from the batch and the others still commit.
- **A real conflict reaches the client** as `Conflict(table, operation, winning seq)`. A `transaction { … }` block re-runs itself against the new head up to 3 times before reporting it (optimistic retry; no syntax). Its staged files from a failed attempt become orphans.
- **Fewer races.** One preferred committer per database avoids most lost races. The spike measured about 2.3 lost races per success with four competing processes and no group commit.

**Who stages and commits**

| Scope | Stage | Commit | When |
| --- | --- | --- | --- |
| One write statement outside a transaction | the statement | right after it (auto-commit) | Day 2 |
| Scala API | `catalog.stage(branch) { tx => ... }` | on return; discarded on an exception | Day 1 |
| `wvlet build` / flow run | each model as it is built | once at the end, so a failed build publishes nothing. One changeset per database written; with two databases, each commits on its own | Day 2 |
| Syntax | `transaction { … }`; `begin; … commit;` in SQL. `test` statements in the block audit the staged overlay; a failed test or an error discards it | the end of the block | With the [Syntax](#syntax) PR |

### Engine integration

- **`Warehouse` becomes a trait.** Its methods are the ones `TableWriter` calls today: `create`, `replace`, `append`, `replaceFiles`, `parts`, `alter`, `drop`, `rename`, `exists`, `table`, and schema create and drop. Today's class becomes `IcebergWarehouse`, and `LogWarehouse` is the new one. The trait changes no existing test, so it lands first as its own refactor PR.
- **`TableWriter`** holds `Map[alias, Warehouse]` and picks one by the catalog part of the target name. An unknown catalog part is an error; today it silently makes an in-memory table.
- **Data writes** use the existing `IcebergWriter` path down to the Parquet files. `LogWarehouse` takes the written files with their row counts and footer statistics and commits `AddFiles`.
- **Reads:** a `LogTableSource` resolves the file list at the statement's pinned `seq` and feeds it to the `ParquetFolder` path, which keeps row-group splits and source row filters. This needs `ParquetFolder` to accept an explicit file list. That's the "file-list source" risk; check it on day 2 with an A/B on a folder table.
- **`system.*`** relations become `TableSource`s over `RelationView.scan()` at the pinned `seq`. They are typed for the compiler through `EngineCatalog.compileCatalog`.
- **Pinning:** `Planner.pinned` already pins one version per source per query. The statement takes one `seq` per attached catalog before planning, and every `LogTableSource` reads at it.
- **`use '<path>' as x`:** the `NOT_IMPLEMENTED` branch in `WvletEngineSession` attaches a `LogCatalog` when the path holds `catalog.json`. The other forms in [Syntax](#syntax) (`at version`, `create database`, branches, snapshots, clones, `transaction`) come with the PRs that implement them.
- **Pruning** sits behind an `Optimization` toggle, `log_catalog_pruning`, listed in `OptimizerOptionsTest`. With it off, every visible file is read.

### Lean models (before code)

- `WvletFormal/LogCatalog/`. Traces go to `log-catalog-traces` and are replayed by `engineJVM/testOnly *LogCatalogConformanceTest`.
  - **Visibility:** a read at N over the version lists equals the state after replaying batches 1..N, under create, drop, rename and recreate of the same name.
  - **Root adoption:** for any S ≤ N, base(S) plus recent rows with `seq > S` gives the same read at N as full replay.
  - **Commit:** validating a batch against seq - 1 plus its earlier transactions, then applying it, equals applying the transactions one by one. Appends commute with each other.
- Add a row to the table in `design/formal-verification.md` when the model lands.

### Tests

- `LogStoreModelTest` (shared, `MemoryLogStorage`): random operations against a naive catalog that keeps every state, compared at every `seq`.
- `LogCommitFaultTest`: four committers on a `FaultyLogStorage` with dropped acks, delayed and duplicated puts, and crashes between steps. Each transaction is committed exactly once or reported as rejected or unknown, and `Unknown` resolves on re-read.
- `LocalLogStorageTest` (JVM): a link race between two processes; a truncated or flipped byte fails the CRC check.
- `LogWarehouseTest`: the existing warehouse tests of `create table`, `save to` and `append to`, run against both warehouses.
- `StagedChangesTest`:
  - Several tables are written in one transaction, and a reader at any version sees all or none of them.
  - A statement reads an earlier statement's writes within the transaction.
  - A concurrent `save to` of a written table fails the commit, and a concurrent append doesn't.
  - A lost race is retried without client involvement; a predicate conflict on a copy-on-write `delete` aborts only when a concurrently added file can match its predicate.
  - Discarding staged changes leaves no visible change; a staged changeset resumed in another process commits once.
  - An audit over the staged overlay sees exactly what the commit then publishes.
  - A failed build publishes none of its models.
- `LogCatalogPruningTest`: random data and predicates with nulls, NaN, long strings and widened types. Rows are the same with the toggle on and off.

### Day-by-day tasks

| Day | Tasks |
| --- | --- |
| 0 (before) | Settle the decisions above; write the Lean visibility and commit models and their fixtures; land the `Warehouse` trait refactor |
| 1 | `wvlet-lstore`: storage (memory, local JVM, faulty), codec, committer, follower, relations; `LogStoreModelTest`, `LogCommitFaultTest`, the conformance test; snapshots and clones as operations; `StagedChanges` (stage, overlay, commit, discard) through the Scala API |
| 2 | `LogWarehouse`, `LogTableSource` over an explicit file list, `use … as` with `at version`, `system.*` sources, branches (create, commit, read through the parent up to `fork_seq`), `wvlet build` committing all models at once; `LogWarehouseTest` and `StagedChangesTest` pass |
| 3 | Entry files and pruning behind the toggle, then roots and segments if time allows; record the scale run (1M tables, 1M files) and S3 put latency; demo: an agent branches the catalog, writes tables on the branch while `main` stays unchanged, then queries `system.commits` on both |

## Spike results

One idle 20-core aarch64 Linux host, ext4 on NVMe, JDK 25. Local log, 200-byte transactions.

| Clients | Commits/s | Log appends/s | p50 | p99 |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 118 | 118 | 8.2 ms | 12.0 ms |
| 32 | 1,901 | 119 | 16.9 ms | 22.5 ms |
| 128 | 7,589 | 118 | 17.1 ms | 23.1 ms |
| 1,024 | 65,125 | 124 | 15.5 ms | 22.2 ms |

- Appends are limited by `fsync` (about 120/s). Group commit carries the throughput.
- Four processes without group commit, 300 transactions each, three runs, about 9% of acks dropped with the state rebuilt: 1,200 distinct transactions in 1,200 batches, none lost or duplicated. Each success cost about 2.3 lost races, so a process should have one committer and processes should not compete often. Process kills and delayed puts were not tested.
- Replaying the creation of 1M tables (10 columns, 1 file each, 227 MB of log) took 0.84 s and 229 bytes of heap per table with 500 distinct schemas, or 1.28 s and 1,085 bytes with schemas not shared. Name lookup p99 was under 1 us. The spike's state has no version chains or statistics, so expect more.
- Pruning 1M entries x 100 columns, Parquet with 64K-row groups, warm page cache:

| Predicate | wide, wvlet engine | wide, DuckDB | long (row per column), DuckDB |
| --- | ---: | ---: | ---: |
| 1 clustered column, 1,001 files left | 12 ms | 7.4 ms | 20 ms |
| 1 unclustered column, 24,104 left | 16 ms | 8.8 ms | 22 ms |
| 3 unclustered columns, 24,067 left | 25 ms | 10.7 ms | 32 ms |

- Engine times are the increment per query over 100 extra queries in one process, about 3 ms of it compilation. Both engines returned the same counts.
- On the wvlet engine the long layout took 17 ms for one unclustered column, the same as the wide one. The wide layout is chosen because several predicates need one scan rather than a group-by over file ids, not because one predicate is faster.

## Further test cases

These add to the test classes under [Tests](#tests) above.

- Model check in tests: random operations against a naive in-memory catalog that keeps every state, compared at every `seq`, from the log alone, from each root, and while adopting a root. The relations are compared as well as the tables.
- Log: truncate and flip every byte of a small log; kill processes between each step; delayed, duplicated, and reordered puts through a fault-injecting store.
- Pruning: random data and predicates with nulls, NaN, long strings, widened types. Rows with pruning equal rows without it.
- Clones: writes to parent and clone after a fork, at each chain depth.
- The `create table`, `save to`, and `append to` tests of the warehouse, run on this catalog.
- Entry pointers: the same files added inline and by pointer give the same rows, pruning, removals, and clones.
- Several catalogs: same table name and id in two catalogs (data, caches, and pruning never mix), one catalog under two aliases and two paths, as-of next to latest, an unreachable catalog beside a working one, a moved folder, entries with paths outside the folder, and the causal pin under a follower that lags.
- Lean, before the code: visibility, and that adopting a root does not change any read.

## Scope cuts

The day-by-day plan is under [Day-by-day tasks](#day-by-day-tasks).

Cut first: causal pins (pin each catalog's latest `seq`, and document it), profile `catalogs`, S3 log, roots and segments (replay is fast enough for a demo), clone chains deeper than one. Entry files stay, since they are Parquet without needing roots. Not cut: the fault-injection tests of the commit protocol.

## Later consumers

Not part of this plan; recorded so the log store stays generic.

- **Flow runs and activity items.** SQLite and PostgreSQL stay. A log-backed `ItemStore` would be one more store in `ActivityModelConformanceTest`'s `withStores`, checked by the same traces, and would let activities run on Scala Native and Node.js. Before that: lease heartbeats kept out of the log (only takeovers logged), item outputs in files, and the commit latency of a log on S3.
- **Small shared state**, such as the benchmark lock and queue of #2372.

## Alternatives

- **A SQL database as the root.** Less to build and proven. It was declined in favor of a log the engine owns, with the same format on a laptop and an object store.
- **One writer with a file lock (#2372).** Needs new uni primitives and does not extend to object stores.
- **Iceberg-style commits per table.** Iceberg orders each table by creating `vN.metadata.json` if absent, and on S3 usually delegates this to a catalog. It has no order across tables, and uni's local create writes the final name directly, so a crash can leave a partial file at a claimed version.
- **Log records as intentions, decided at replay.** Allows blind appends, but every replica repeats validation, and a change to the rules would change history.
- **One manifest per table per commit.** Millions of small objects for small tables.

## Risks and open questions

- **Put latency on S3 is not measured.** It bounds commit latency, since batches are sequential.
- **Recent rows and lookup indexes are in memory.** Wide or unique schemas cost about 1 KB per table or more until roots let cold tables stay in Parquet.
- **Point lookups in Parquet are not measured**, so serving cold names from segments is not assumed.
- **Access control.** `system.*` shows every table's paths and min / max values, which can hold data. It must be filtered per user before a shared deployment.
- **Trusted entry files.** A wrong min / max written by a client silently drops rows from queries. Either only the engine writes them, or the statistics are checked by sampling footers.
- **Copied catalogs.** Copying a folder copies its id, and the copies then diverge, so a cache or a causal pin could mix them. Caches add the path's log identity (the batch id at the pinned `seq`); a command that gives a copy a new id is needed.
- **Credentials.** S3 settings are per connector today. Catalogs in different accounts need them per catalog, by a named profile rather than in the query.
- **Plain file numbering needs dense `seq`.** The log cannot be truncated until roots are verified and retention is designed.
- **File-list source.** Whether it keeps today's scan performance is unknown until day 2.
- **Reads of renamed or widened columns** need a column mapping for plain Parquet files.
