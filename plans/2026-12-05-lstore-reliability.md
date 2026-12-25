# L-Store: reliability, format stability, and positioning

Follows the accepted plan [2026-12-01-log-structured-catalog.md](2026-12-01-log-structured-catalog.md) and the 2026-12-04 L-Store plans (column stats, partition sets, stats compaction, compaction triggers, table versions, JS/Native storage).

## Goals

- L-Store is reliable enough to keep production data: a committed version never points at a torn or missing file, and a database written by one release opens in every later release.
- Its on-disk format is written down as a spec with a compatibility policy, the way Iceberg and Delta are, and can be frozen as format 1.0.
- A database that appends log data forever stays bounded: opening it, its storage, its memory, and its file count don't grow with its age.
- Tables that ETL pipelines recreate on every run (`save to` a derived table, drop and re-create) don't pile up retired files: storage tracks live data plus a retention window.
- The workload L-Store targets is measured, locally and on S3: frequent small appends to event tables, derived tables replaced on each run, and a catalog of many tables. Performance targets are set later from those measurements, not in this plan.
- L-Store has a clear position next to Iceberg v3, Delta Lake, DuckLake, and Unity Catalog / Polaris, and a way for other engines to read its tables.

Not a goal: filling Iceberg v3's feature list (deletion vectors, row lineage, variant, geo types, default values). Each comes later only when a workload asks for it.

## Background

What holds today (main at 1c022ac87):

- The log is crash-safe. `log/<seq>` is put-if-absent: a synced temp file, a hard link (`moveIfAbsent`), and a synced folder, on JVM, Native, and Node through uni 2026.4.5 (#2858). Each batch has a magic number, a format version, and a CRC32. The commit protocol and visibility are checked in Lean (`WvletFormal/LogCatalog`) and by `LogCommitFaultTest`.
- Commits are idempotent by `tx_id`, retries re-encode a few KB, and appends never conflict.
- Column statistics live in the catalog and in partition sets. Roots (`root/<S>`) move statistics into columnar partition sets (#2849), and `call compact()` / `wvlet catalog compact` write a root on demand (#2853).

Gaps found while reading the code:

- **Data files are not synced.** Parquet data files and partition sets are written without `fsync` before the log record that names them commits (noted as a follow-up in [2026-12-04-lstore-js-native-storage.md](2026-12-04-lstore-js-native-storage.md)). A power loss after a commit can leave a version that names an empty or torn file.
- **Entries carry no file size or checksum** for data files (partition sets carry a CRC32), so nothing detects a truncated or replaced data file before Parquet decoding fails or, worse, reads fewer rows.
- **The format version must match exactly.** `LogCatalog.open`, `LogBatchCodec`, and `CatalogRoots` each reject any version other than 1. The first format change would make every older build fail on every database, including ones that don't use the new feature.
- **Columns are matched by name.** `LogWarehouse.columnIds` maps fields to catalog column ids by name, and `LogTable` reads Parquet by name. This is correct today only because every schema change (`alter`: add, drop, rename, widen) rewrites all of the table's files. On a year of appended logs, adding a column rewrites a year of data. Parquet files carry no `field_id`, so other engines reading them by path can't follow renames either.
- **Open replays the whole log.** `Follower.catchUp` reads `log/<seq>` one record at a time from seq 1. Roots hold only statistics, and file identity stays replayed by design, so the log prefix is never skipped. One append a minute is about 525K records a year. On S3, at one GET per record, catching up runs at about 50 records/s.
- **Nothing is reclaimed.** No version expiry, no orphan removal (failed and discarded transactions, retired files, abandoned `staging/<tx>`, superseded roots and partition sets, dropped branches), no log truncation, and no data-file compaction. "Compact" today means statistics compaction, not data.
- **Every append writes at least one Parquet file**, so frequent small appends grow the file count without bound.
- **S3 is not supported** ("Local folders only" in the L-Store page), and commit latency on S3 is unmeasured, the open risk of the accepted plan.

## Positioning

| | Unit of commit | Needs a service for multi-table commits | Branches | Other engines read it |
| --- | --- | --- | --- | --- |
| Iceberg v3 | One table (metadata tree per commit) | A catalog (REST, Polaris, Glue) | Refs per table | Most engines |
| Delta Lake | One table (`_delta_log`) | Unity (catalog-managed commits) | No | Many engines |
| DuckLake | Database (metadata in a SQL database) | Postgres, MySQL, SQLite, or DuckDB | No | DuckDB |
| Unity Catalog, Polaris | Not a format: governance, credentials, and a REST catalog in front of Iceberg or Delta | — | — | — |
| **L-Store** | **Database (one log)** | **No: put-if-absent on a folder or bucket** | **Whole database, zero-copy** | **wvlet only (today)** |

**One line:** DuckLake without the database server; Iceberg with database-wide transactions and branches built in.

What only L-Store offers together:

1. Atomic commits and time travel across every table of a database, with no server, on a local folder or an object store.
2. Zero-copy branches of a whole database: sandboxes for agents and write-audit-publish without a separate service (Nessie, lakeFS).
3. Commits that stay cheap under contention: a retry re-validates and re-encodes one small record, with no metadata tree to rewrite. This suits frequent appends.
4. The catalog is a set of relations, queryable at any version with the same language and engine as the data.
5. One embedded implementation on the JVM, Node.js, and Native, with a commit protocol checked in Lean.

What L-Store should not compete on: governance, credential vending, and access control (Unity's and Polaris's job; L-Store can sit behind them), or breadth of engines writing it.

**The weakness to fix is interop.** Data files are plain Parquet, but only the log knows which are live at a version. Phase 7 exposes a table at a version as read-only Iceberg metadata, so Trino, Spark, DuckDB, and Snowflake can read L-Store tables, while writes stay in wvlet. This is what Delta UniForm and DuckLake's Iceberg export do, and it turns "a wvlet-only format" into "the write side for wvlet and agents, readable everywhere".

## Design

Seven phases, each a PR or a short chain. Phase 1 (durability) and phase 2 (retention) come first: one protects data, the other keeps derived-data pipelines from filling storage. Each phase gets its own plan note when it starts; this plan fixes the order and the contracts.

### Phase 1: durable data files and file checks

- Sync every data file and partition set (`WriteOptions.withSync` in uni 2026.4.5) and their folders before the commit that names them. On object stores the put's acknowledgement is already durable.
- Record each data file's byte size and a CRC32C in its entry (`AddFiles` and partition-set rows). Old entries without them read as unknown.
- A read checks the file size against the entry before decoding (one stat or HEAD, which the footer read needs anyway). The checksum is checked by `wvlet catalog check`, not on every read.
- `wvlet catalog check <path>` (and `call check()`):
  - the log's CRCs, and that seqs are dense from 1 (or from the floor, after phase 5)
  - each referenced data file and partition set exists, with its size and checksum
  - each root equals a full replay up to its seq
  - a state hash of the catalog, equal on JVM, Node, and Native for the same log
- Roots get a CRC32C and record the state hash. A reader that finds a root it can't validate ignores it and replays.
- Tests: a crash between writing a data file and committing, through `FaultyLogStorage` plus a file-level fault that truncates the last unsynced write; `check` on truncated, missing, and replaced files.

### Phase 2: retention, file expiry, and orphan removal

Why early: in ETL pipelines a derived table is recreated on every run (`save to`, or drop and re-create). Each run retires all of the table's files, so without expiry storage grows by one full copy of every derived table per run. File expiry needs no log truncation: the log keeps its records (they are small), and only files that no retained version can read are deleted.

- **Retention policy** per database, with a per-table override (table property): keep versions newer than a duration (default 7 days) and the last K versions (default 1), plus every version that a named snapshot or a live branch's `fork_seq` needs. A dropped table's files follow the same window, counted from the drop.
- **Expired floor.** `retention.json` (replaced with a CAS on its content) records the policy and the oldest retained version per branch. A read `at version` below it fails with a clear `VERSION_EXPIRED` error rather than a missing file. `show versions` marks expired versions.
- **`call expire()` / `wvlet catalog expire <path>`**: computes the files referenced by any retained version (the live files at the floor, plus every file added after it), deletes data files and partition sets outside that set whose `removed_seq` is at or below the floor, and advances the floor. Not a commit: it changes no read at a retained version, so it stays out of the log and out of `show versions`. Its result row reports the versions expired, files and bytes deleted per table.
- **Automatic expiry** after a write, behind a toggle like `log_catalog_compaction`, when the bytes retired since the last expiry pass a budget. Recreate-heavy pipelines get it without scheduling anything.
- **Orphan removal** (`call remove_orphans()`, also run by `expire`): lists `data/`, `partition_sets/`, `staging/`, and superseded roots; deletes files that no version in the log references (from failed, discarded, or crashed transactions) and that are older than a grace period (default 3 days, longer than any expected staging window). Staging changesets older than the grace period are discarded first. A dropped branch's log and roots go the same way.
- **Safety contract.** A reader pinned to a version keeps its files for at least the grace period after that version leaves the window; a longer pin can lose files. Expiry never touches a file a retained version references, whoever wrote it.
- **Lean first.** Extend `WvletFormal/LogCatalog`: for any sequence of commits and expire calls, every read at a retained version sees the same files as without expiry, and no deleted file is referenced by a retained version, under clones, branches, partition sets, and roots.
- Tests: an ETL loop of `save to` N times keeps at most the window's copies on disk; reads at every retained version equal the model's; `at version` below the floor fails with `VERSION_EXPIRED`; orphans younger than the grace period survive; a branch's `fork_seq` and a named snapshot hold their files.

### Phase 3: format spec and compatibility policy

- Write `design/lstore-format.md`, the normative spec:
  - folder layout and naming, relative paths, refused paths, `retention.json`
  - `catalog.json`, batch encoding, every operation tag and field, CRC rules
  - root and partition-set Parquet schemas
  - statistics per type: string truncation (min truncated down, max rounded up), NaN and -0.0, decimals, timestamp precision and time zone, booleans; "unknown" encoding
  - the type set and allowed widenings
  - commit timestamps: recorded for display and retention; committers keep them monotonic per database by taking `max(now, previous + 1 ms)`, so the retention window and any `at timestamp` read resolve to one version
  - isolation: snapshot isolation, write skew possible, the conflict conditions per operation
- Replace exact version checks with a protocol like Delta's: `catalog.json` holds `minReaderVersion`, `minWriterVersion`, and `features: [...]`. A build opens a database when it knows every listed reader feature, and writes to it when it knows every writer feature. A feature is added to `catalog.json` (a replace with a CAS on its content) by an explicit upgrade or by the first commit that uses it, never by a read.
- Unknown operation tags still fail replay. A feature that adds tags is a reader feature.
- Golden databases: check in a small database folder per format release under `spec/lstore/` (tables, append, save, delete, alter, branch, snapshot, partition sets, a root, an expired floor). Every build replays them on JVM, Node, and Native and compares the state hash and query results. A format change adds a new golden database and never edits an old one.
- Gate: `design/lstore-format.md` is the owning page; any change to the codecs updates it and adds a golden database in the same PR.

### Phase 4: column ids in data files

- Write `field_id` (the catalog column id) into every Parquet schema field L-Store writes. Read by `field_id` when the file has them, by name for older files.
- Make add, drop, rename, and widening casts metadata-only: `SetSchema` without rewriting files. A missing column reads as null; a widened column is cast on read.
- `alter` still rewrites files for changes that need it (a narrowing or incompatible type change).
- This also lets other engines that read Parquet by field id (Iceberg readers, after phase 7) follow renames.
- Lean: extend the schema model so a read by id over files of any schema version equals the read after rewriting.
- Do this before freezing the format, since it changes what a data file contains.

### Phase 5: full roots, bounded open, and log truncation

- Extend roots from statistics to segments of every relation (tables, columns, partitions, partition sets, tombstones, snapshots, commits), as the accepted plan described. File identity moves into segments too, so a node adopts a root before validating commits (this revisits [2026-12-04-lstore-stats-compaction.md](2026-12-04-lstore-stats-compaction.md), which kept identity in memory so nodes with and without a root decide alike).
- Open = read the latest valid root + replay the tail. Read the tail with one `list(after = root seq)` and parallel reads, not one GET per seq.
- Log truncation extends phase 2's floor to the log: batches below the expired floor are deleted only after a validated root at or above it exists. A writer checks that its target seq is above the floor, so a deleted seq can never be taken again.
- Branches keep their parent's log and files up to `fork_seq`: a parent's floor never passes a live branch's `fork_seq` unless a root at the fork exists.
- Lean: root adoption with full segments, and truncation with a floor, give the same reads at every retained version.

### Phase 6: data compaction and small appends

- Rename today's `call compact()` to `call compact_catalog()` (keep `compact()` as an alias for one release), and add `call rewrite_files(table, ...)` / `wvlet catalog rewrite-files`.
- Data compaction is a commit: `RetireFiles` of small files plus `AddFiles` of merged ones, sorted by a table's sort key (for event tables, the event time), with the narrow condition "those files are still live". It never conflicts with appends; it conflicts with a delete only on overlapping files. The retired small files are then reclaimed by phase 2's expiry.
- Automatic trigger after a write, behind a toggle: when a table has more than N small files since its last rewrite.
- Small appends: measure whether automatic rewrite keeps the file count bounded for a frequently appended table. If not, add inlined rows (small appends stored in the log and folded into data files by rewrite), as DuckLake does. Inlining is a reader feature (phase 3).

### Phase 7: S3, measurements, and Iceberg export

- `ObjectLogStorage` over uni's `ObjectStore` (`putIfAbsent`, conditional writes on S3, GCS, Azure). Lift "local folders only" once phases 1–5 hold on object stores too.
- Measure on cdp-bench, locally and on S3, and record the numbers in the PRs and in `design/engine.md`: append commit latency and throughput, open time as the log grows, planning time over many files, file count and storage over time with expiry and rewrite on. Targets come from these numbers later.
- Iceberg export: `call export_iceberg(table [at version N])` writes Iceberg v2 metadata (`metadata.json`, manifest list, manifests with field ids and statistics) for a table at a version under `iceberg/<table>/`, pointing at the same data files. Read-only for other engines; refreshed on demand or after commits by a toggle. Expiry keeps files an exported version still references until the export is replaced.
- Later option, not in this plan: a small Iceberg REST catalog endpoint in `wvlet server` serving L-Store tables at their latest version.

## Order and gates

| Phase | Depends on | Owning page | Lean |
| --- | --- | --- | --- |
| 1. Durable files, `check` | — | `design/engine.md` (L-Store) | — |
| 2. Retention, file expiry, orphans | — | `design/engine.md` | expiry never changes a retained read |
| 3. Spec, protocol versions, golden databases | 1, 2 | new `design/lstore-format.md` | — |
| 4. Field ids, metadata-only schema changes | 3 | `lstore-format.md` | schema read by id |
| 5. Full roots, bounded open, log truncation | 2, 3 | `lstore-format.md` | roots + floor |
| 6. Data rewrite, small appends | 2, 3 | `design/engine.md` | rewrite preserves rows at every version |
| 7. S3, measurements, Iceberg export | 1–5 | `design/engine.md`, `connectors.md` | — |

- Phases 1 and 2 run in parallel; they touch different code (write path and entry codec vs a new expiry path), and whichever lands second rebases.
- Format 1.0 is declared after phases 1–5: the spec is written, field ids are in the files, full roots and the floor exist, and the golden databases pass on every platform. Until then the L-Store page says the format may change, with an upgrade path.
- Every phase updates the L-Store page in `website/docs`, and syntax or CLI changes update `for-ai-agents.md` and the bundled skill.

## Tests

- Golden databases replayed on JVM, Node, and Native with equal state hashes (phase 3).
- Crash tests for data files: a crash between data write and commit never yields a committed version with a missing or short file (phase 1).
- `LogStoreModelTest` extended with expire, floor, and rewrite: reads at every retained version equal the naive model's (phases 2, 5, 6).
- Schema evolution by id: add, drop, rename, widen across files of several schema versions; same rows as after a full rewrite (phase 4).
- Pruning fuzz extended with the spec's statistics edge cases: long strings, NaN, -0.0, decimals of several scales, timestamps with zones (phase 3).
- Iceberg export read back by DuckDB's `iceberg_scan` and by the wvlet engine's Iceberg reader gives the same rows as the L-Store read at that version (phase 7).

## Risks and open questions

- **Full roots vs memory.** Moving file identity into segments changes how commit validation finds live files. Needs an index (or Bloom filter per segment) loaded with the root; its memory and lookup cost are unmeasured.
- **S3 latency** sets the per-database commit rate. If it is too low for multi-process ingest, a preferred-committer lease (an optimization, never needed for correctness) comes next.
- **Grace periods are a contract with readers.** A reader pinned longer than the grace period can lose files. `at version` older than the floor should fail with a clear error, not a missing file.
- **Iceberg export drift.** Statistics and type mappings must follow the Iceberg spec exactly, or other engines prune wrongly. Export only types with an exact mapping; refuse a table with others.
- **Feature flags add states.** Keep features few and coarse (one per format change), and test each golden database with and without the newest build.

## Alternatives and Why Not?

- **Adopt Iceberg as the table format and keep L-Store only as a catalog.** Loses database-wide versions, cheap retries, and branches without a service, which are the reasons L-Store exists; Iceberg export gets the interop without it.
- **Adopt DuckLake's design (metadata in a SQL database).** Simpler and proven, but needs a database server for shared use and doesn't run on a bucket alone; declined in the accepted plan.
- **Freeze the format now.** Field ids, full roots, and the retention floor all change what files contain; freezing first would force a second format version within weeks.
- **Verify checksums on every read.** Doubles read I/O for data that object stores already checksum; size checks catch truncation, and `check` catches the rest.
- **Expire only together with log truncation (the first draft's order).** Recreated derived tables would fill storage until full roots land; file expiry needs no change to the log.
- **Make expiry a commit.** It would race with writers' conditions and show up in `show versions`; like roots, it changes no read at a retained version, so it stays outside the log.
