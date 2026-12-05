# L-Store: column statistics in the catalog, so queries skip Parquet footers

## Goals

- The L-Store catalog keeps min / max / null count per column of every data file, as the accepted plan ([2026-12-01-log-structured-catalog.md](2026-12-01-log-structured-catalog.md)) says. User, 2026-12-04: "l-store must maintain column statistics using columnar format so we don't need to look up individual parquet footer".
- A query on an L-Store table decides which files to read, and the planner gets row counts and value ranges, from the catalog alone. A footer is opened only for a file that is actually read.
- A copy-on-write `delete` or keyed `append to` conflicts only with a concurrent append whose files can hold matching rows, not with every append.
- The statistics end up in columnar Parquet (entry files), so registering and pruning a large table costs one log record and a scan of a few typed columns.

## Background

- The format is ready, the writer is not: `DataFile` has `stats: Seq[ColumnStats]` and `CatalogCodec` encodes them in `AddFiles`, but `LogWarehouse.writeFiles` never fills them. Every committed log has empty stats arrays, so reading old logs needs nothing new.
- The conflict check is ready, its input is not: `CatalogSemantics.mayMatch` checks a predicate against file stats, but `replaceFiles` stages `NoMatchingFileSince(t, base, Nil)`, which matches any file.
- Reads go through `LogTable`, a `ParquetSource` over the visible file list. File skipping, `estimatedRows`, `columnRange`, and `partRanges` all read Parquet footers, once per file.
- `parts()` (used by `delete` and keyed `append to`) returns every visible file; the per-file probe then opens each footer.
- Not built: `AttachEntries`, entry files, `system.entry_files`, `system.partition_stats`, segments, roots.
- The Lean model `WvletFormal/LogCatalog` covers visibility and group commit over create / drop / rename / append. It has no conditions, retires, or statistics.

## Design

Lane: Standard — new catalog behaviour and an engine planner change. Always-gate (storage format): PR 1 fixes what statistics the log persists and how (types, truncation, rounding), and PR 2 adds a new file format and path.

Three PRs, each usable on its own.

**PR 1 (this one): statistics in the catalog, used for pruning, planning, and conflicts**

- The writer computes min / max / nulls per column from the batches it writes (no footer read back), keyed by catalog column id, and records them in `AddFiles`. No log format change.
- Typed values: integers, dates, timestamps, and decimals up to 18 digits (unscaled) as longs; floats as doubles; strings; booleans. A float column with NaN, wider decimals, and nested types get no statistics, which keeps the file.
- A string longer than 64 UTF-16 units (the engine's string order) stores a truncated min and a max rounded up (prefix with its last unit incremented), or no max when that's impossible.
- Pruning follows the plan's rules: no statistics keeps a file, a file is dropped for nulls only when nulls = rows, and pruning never drops a file with a matching row.
- **Reads:** `LogTable` prunes its file list by catalog statistics before the Parquet folder is built, so a pruned file is never opened. `estimatedRows`, `columnRange`, and `partRanges` (per file, as Iceberg's manifests give them) come from the catalog, since planning asks for them before the filter is known. Behind a new `Optimization` toggle `log_catalog_pruning` (listed in `OptimizerOptionsTest`); off, reads use footers as today.
- **Copy-on-write:** `delete` and keyed `append to` pass their predicate (column ranges) to `parts()`, which returns only files that may match; the same ranges become `NoMatchingFileSince`'s predicate. A condition with no derivable range (e.g. a function call) stays empty and conflicts as today.
- Ranges come from conjuncts of `=`, `<`, `<=`, `>`, `>=`, `between`, and `in` against literals (an `in` list becomes its min..max hull); keyed append uses each key column's min..max of the incoming keys.
- **`system.partition_stats`:** a view with one row per data file and column: table, file, column id and name, min and max as text, nulls.
- **Lean first:** extend `WvletFormal/LogCatalog` with retire and the `NoMatchingFileSince` condition, and prove (a) pruning is sound: a file holding a row in the predicate always survives, under missing stats, nulls = rows, and truncated max; (b) an append whose files can't match a delete's ranges commutes with it. Traces are replayed against `CatalogSemantics` by the conformance test, and `design/formal-verification.md` gets the row update.
- Tests cover stats from the writer, pruning with and without the toggle (same rows, fewer files opened), a concurrent append outside a delete's range committing while one inside it conflicts, and old logs with empty stats.

**PR 2: columnar entry files and `AttachEntries` (storage format; needs your approval here)**

- Entry file: `entries/<table_id>/<id>.parquet`, one row per data file, columns `path, rows, bytes, schema_version` and typed `c<id>_min`, `c<id>_max`, `c<id>_nulls` per data column, as the plan specifies.
- New operation `AttachEntries(table, path, count, rows, checksum, column min / max)` with a new tag; commit validates the footer (table, schema version, row count, stats column types) and the checksum.
- `system.entry_files` relation; removing one file of an entry file adds a removal row `(pointer, row number)`; `RetireAll` removes pointers.
- Writes of more than a threshold of files in one statement (default 64) write an entry file instead of inline rows. (PR 2 names entry files partition sets and sets the threshold in log bytes, 64 KB: see [2026-12-04-lstore-partition-sets.md](2026-12-04-lstore-partition-sets.md).)
- Pruning becomes a query: entry files' min / max → surviving entry files, scanned with row-group statistics → plus inline rows, minus removals. Same results as PR 1 by construction; a conformance test checks inline vs. pointer give the same files.

**PR 3: compaction of inline statistics into entry files**

- Required, not optional: without it a table built by many small appends keeps its statistics only as inline log rows.
- Rewrites a table's inline rows and small entry files into larger entry files sorted to cluster min / max, published by a root (`root/<seq>`), so it is not a commit and changes no query result.
- After it, steady-state statistics are columnar; only the recent tail since the last root is inline, as the accepted plan designs.

**Not in these PRs: richer statistics**

- Bloom filters, histograms, distinct counts, and similar per-column summaries are a separate discussion (user, 2026-12-04). PR 1–2 keep min / max / nulls only.
- The entry-file layout leaves room for them: more typed columns per data column (e.g. `c<id>_bloom`), which old readers ignore.

## Alternatives and Why Not?

- **Columnar entry files only, no inline stats.** Small commits would each write an extra Parquet file; the plan keeps inline rows for small commits, and the codec already stores them.
- **One PR for 1 + 2.** A large review mixing a planner change with a storage format; PR 1 alone already removes footer reads for pruning and fixes the over-eager conflicts.
- **Read footers at commit to fill stats.** An extra open per file; the writer already has the values.
