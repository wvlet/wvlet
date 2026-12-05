# L-Store: compact inline statistics into partition sets, published by a root

PR 3 of [2026-12-04-lstore-column-stats.md](2026-12-04-lstore-column-stats.md). It builds on partition sets ([2026-12-04-lstore-partition-sets.md](2026-12-04-lstore-partition-sets.md), #2844) and the "Roots: compaction is not a commit" section of the accepted plan [2026-12-01-log-structured-catalog.md](2026-12-01-log-structured-catalog.md).

## Approval

- User, design card of 2026-12-04: **Approve** (merge authorized after review and CI), **Toggle compaction only**, and **After commit, past 4 MB**.

## Goals

- A table built by many small appends keeps its column statistics in columnar partition sets, not as thousands of inline statistics rows in memory. Only the tail since the last root keeps them inline.
- Pruning such a table reads partition sets with row-group statistics, the same query as for a bulk-loaded table, instead of checking every inline row.
- Compaction is not a commit and changes no query result, at any version: losing a root, or two processes compacting differently, changes nothing a reader sees.
- Measure whether the 64 KB inline threshold (`DefaultMaxInlineFileBytes`) is reasonable, and record the numbers in the PR.

## Background

- No root code exists yet: every open replays the whole log into in-memory `LogRelation`s (`partitions`, `partition_sets`, tombstones, tables, columns, …). `LogStorage` already reserves `root/` as put-if-absent only, and `LogBranches` routes only `log/` per branch.
- Today each statement writes one data file, so a table of N appends has N inline rows with statistics; the 64 KB threshold only triggers on bulk loads.
- `CatalogReader.files(id, predicate)` is the one pruning query: pointers by merged statistics, then partition-set rows and inline rows by `mayMatch`, minus removal rows, in file-id order. Clones read their parent through `past(forkSeq).files(...)`.
- A file id is `(seq, tx, op, n)` and never depends on where the row is stored, so rows can move from the log into Parquet without changing identity, tombstones, or retires.
- Branches share `partition_sets/` and `data/`; only `log/` is per branch today.
- Replay re-applies every operation and throws if one fails (`CatalogApplier`), so liveness checks must answer the same with or without a root; conditions such as `NoMatchingFileSince` run only at commit.
- The accepted plan's full roots (segments of every relation, open = load root + replay the tail) are larger than this PR needs; it cut them first for the demo.

## Design

Lane: Standard — new storage path and format (`root/<seq>`, root partition sets), an always-gate.

**Scope: the root holds statistics; file identity stays replayed**

- Replay is unchanged: every file's id, path, rows, bytes, schema version, and `added_seq` / `removed_seq` stay in the in-memory relations, so liveness, retires, `RetireAll`, clones, tombstones, and commit and replay validation give the same answers with or without a root.
- What moves is the statistics: a root at S holds the min / max / nulls of files up to S in columnar partition sets, and the in-memory row of a covered file drops its inline statistics and points at the root. Only the tail since the last root keeps statistics inline.
- This meets the goal (statistics columnar, pruning as a row-group query) without segments of the other relations. Segments that let open skip the log prefix are a later PR on the same root file, whose format version allows it.

**Root and root partition sets**

- `root/<S>`: a small MessagePack file with CRC32C, as the accepted plan says: format version, S, and per table its root partition sets (path, file count, checksum, merged min / max / nulls per column) plus the small client partition sets they absorbed. Put-if-absent; the first writer of an S wins.
- Per branch: `LogBranches` routes `root/` like `log/`. A branch may adopt its parent's root at S ≤ `fork_seq`, since file ids up to the fork are the same.
- A root partition set is a partition set (`partition_sets/<table>/root-<S>-<ulid>-<n>.parquet`, written put-if-absent, so two processes or branches never overwrite each other's files) with the file id as extra columns. Live sets hold files live at S, sorted by the min of the table's first column with statistics, then file id, in small row groups. A history set per table holds files removed by S, which only reads of older versions open.

**Reads**

- `files(id, predicate)` keeps its liveness from memory and asks for statistics per source: tail inline rows by `mayMatch`; root-covered files by the root's live sets filtered on `c<id>_min` / `c<id>_max` row groups, then intersected with the live ids; partition sets the root absorbed are not opened.
- `system.partitions`, `partition_stats`, `partition_set_stats`, row counts, and planner statistics read the same values from the root as from inline rows, at every version, including dropped tables, so no query result changes. `system.partition_sets` still lists every pointer.
- Adopting a root first publishes it, then drops covered rows' inline statistics, so a concurrent reader finds each file's statistics either inline or in the root.
- A root that fails its checksum, names a missing file, or has an unknown format is ignored with a warning; the catalog falls back to the previous root or full replay.

**Conflicts**

- `NoMatchingFileSince` is a commit-time check only (replay never runs it). For a file added after the base whose statistics moved to the root, it uses the merged min / max of the table's root sets: never fewer conflicts than full replay, and more only when a delete's base predates a root.

**Compaction**

- `LogCatalog.compact()` writes the next root at the applied seq S: unchanged tables reuse their sets; a changed table gets new live and history sets from its previous root sets plus its inline statistics and small partition sets (under 1,024 files) up to S. Large client partition sets stay as they are.
- `LogWarehouse` compacts after a commit once the inline tail holds more than a budget of encoded `AddFiles` bytes (default 4 MB, a setting), on the committing thread. Other processes adopt the latest root when they open the database.

**Triggering compaction (user, 2026-12-04: "how can we trigger compaction? any manual method or syntax?")**

- (a) Automatic, in this PR: after a write, the writing process compacts when the inline `AddFiles` bytes since the last root pass `LogWarehouse.compactionBytes` (4 MB), behind `log_catalog_compaction`. A root is put-if-absent and is not a commit, so any process may write one; a follower or `wvlet server` compacting in the background is a later option.
- (b) Manual CLI for operators: `wvlet catalog compact <database path>`, in `wvlet-cli-core` (`WvletCliCommands`, `WvletCliOptions.scala`), so the JVM, npm, and Native CLIs share it. It opens the database, compacts at the latest version, and prints the root's seq and the tables it rewrote. Useful after a bulk import or before handing a database to readers.
- (c) Query syntax, e.g. `compact database prod` or a `system` call. Not recommended now: compaction changes no data or version, so it reads oddly next to writes, and every syntax change also updates `for-ai-agents.md` and the bundled skill. Easy to add later on top of (b)'s code path.
- No per-table compaction (`--table t`): a root covers every table's files up to its seq, which is what lets replay drop their statistics; unchanged tables reuse their sets, so a whole-database compaction costs only the tables that changed. Per-table roots would need a root seq per table.
- User's choice (2026-12-04): (a), (b), and (c), plus `system.roots`; (c)'s syntax needs discussion. This PR ships (a). A follow-up adds (b) and `system.roots`, and another adds (c) once its syntax is settled.
- Candidate syntax for (c), to discuss:
  - `compact database [prod]`: next to `create`, `use`, and `drop database`; without a name, the current database. Recommended.
  - `alter database prod compact`: SQL-like, but `alter` suggests a schema or data change.
  - `optimize database prod`: Delta Lake's `OPTIMIZE` rewrites data files, which this doesn't.
  - A function, e.g. `from system.compact('prod')`: no new syntax, but a write hidden in a query.
- **How to see that compaction ran:** a new `system.roots` relation, one row per root partition set of the latest root: root seq, table, path, live or history, files, rows. `system.partitions` and `system.partition_sets` stay the same by design (a root changes no query result), so `system.roots` is where it shows; `wvlet catalog compact` also prints it.

**Toggle and old logs**

- The Optimization toggle `log_catalog_compaction` (listed in `OptimizerOptionsTest`) decides whether a session's commits compact. Adoption is per catalog, shared by sessions; `LogCatalog.open` has an option to ignore roots, used by the conformance test and as a fallback.
- Old databases have no `root/` and replay exactly as today. A wvlet without this PR ignores `root/` and reads the full log with inline statistics correctly.

**Lean first and tests**

- Extend `WvletFormal/LogCatalog` (`Roots.lean`): (a) `read_root`: for a root over the first S operations and a read after any N, before or after S, the files and statistics from the root plus the tail equal full replay; (b) `delete_after_root`: a delete accepted because the root sets' merged statistics can't match commutes with the appends they hold. Visibility is unchanged, so its theorems stand. `LogCatalogConformanceTest` replays traces with a root at every S.
- Tests cover the root codec, reads at versions before and after S, `RetireAll` and clones over compacted files, absorbed partition sets, `system.*` equality with and without a root, a corrupt root, two processes compacting the same S, and branches.

**Measurement**

- A table of 10,000 single-file appends over 20 columns: log size, open (replay) time, memory of inline rows, and `files(predicate)` time, without a root and after compaction.
- For the threshold: commit and replay time of one statement just under 64 KB inline versus the same files as a partition set, and the same at 16 KB and 256 KB. The PR records the numbers and whether 64 KB should change.

## Measurements (2026-12-04, a Mac laptop, local folder, 20 long columns)

- 10,000 single-file appends: 4.3 MB of log, 3.2 MB of it inline `AddFiles`. Opening takes 1.15 s with or without a root (replay decodes the log either way); the opened catalog holds 24 MB of heap without a root and 7 MB with one. Compaction takes 0.4 s and writes one 3.4 MB root set.
- `files(predicate)` keeping 6 of 10,000 files: 0.7 ms over inline rows, 2.6 ms from the root (one row group of about 200 rows decoded per query, footer cached). At 3,000 files: 0.36 ms vs 1.7 ms. Inline cost grows with the file count, the root's with the row groups that match. 16 KB row groups cut the root read to 0.9 ms but double the set's size, so they stay 64 KB.
- One statement's files inline vs as a partition set (commit / replay per statement): 16 KB (106 files) 8.3 / 0.43 ms vs 19.4 / 0.06 ms; 64 KB (425 files) 9.9 / 1.4 ms vs 22.3 / 0.05 ms; 256 KB (1,702 files) 16.8 / 6.1 ms vs 35.6 / 0.04 ms. A partition set's first read costs 1.7 to 16 ms more.
- Conclusion: keep 64 KB. Below it, inline commits are about twice as fast and replay stays near 1 ms per statement; above it, inline replay grows linearly while a partition set's stays flat. Compaction now bounds the inline tail at 4 MB, so the threshold no longer decides steady-state memory.

## Alternatives and Why Not?

- **Compact by committing `RetireFiles` + `AttachPartitionSet`.** Simple, but compaction becomes a commit: it races with writers' conditions, appears in `show versions`, and adds log records; the accepted plan rules it out.
- **Full roots with segments of every relation now.** Also skips the log prefix at open, but adds segment formats for seven relations; the statistics problem needs only file entries.
- **Move file identity into the root too (drop inline rows at seq ≤ S).** Saves more memory, but replay and commit validation check liveness from memory, so a node with a root and one without would decide retires and conflicts differently.
- **Run compaction on a background thread.** Needs scheduling on JS and Native; compacting after a commit past a budget is enough for one process per database.
