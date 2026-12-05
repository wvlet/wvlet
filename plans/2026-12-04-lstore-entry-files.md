# L-Store: columnar entry files (`AttachEntries`)

PR 2 of [2026-12-04-lstore-column-stats.md](2026-12-04-lstore-column-stats.md), following the accepted plan [2026-12-01-log-structured-catalog.md](2026-12-01-log-structured-catalog.md) ("Partition entries: inline rows or a pointer to Parquet", "Pruning is a query on the catalog", the `AttachEntries` row of "Catalog operations").

## Approval

- User, design card of 2026-12-04: picked **Approve** on the direction of PR 1–3, including the storage format and the `entries/` path (an always-gate area), and **Inline, then compact** for small commits.
- Merge of PR 2 is not authorized: ask before merging.

## Goals

- A table with many data files is registered by one small log record that points at a Parquet file of its entries, instead of one inline row per file.
- Pruning reads the catalog as a query: entry files whose min / max can't match are never opened, and the rest are read with row-group statistics.
- Reads, pruning, removals, and clones give the same files whether the entries are inline or behind a pointer.

## Background

- PR 1 (#2841) records min / max / nulls per file inline in `AddFiles`, and `LogTable` and `parts()` prune by them. Opcode 10 is reserved for `AttachEntries`.
- Today a statement writes one data file, so inline rows stay small; a statement over 64 files only comes from a bulk load, and compaction (PR 3) is what turns many small appends into entry files.
- Replay and commit validation must stay deterministic and read no data or entry files: they run on every follower.
- A file id is `(seq, tx, op, n)`. An entry file's files take the same shape: the pointer's `(seq, tx, op)` plus the row number, so retires and clones address them like inline files.

## Design

Lane: Standard (new log operation and storage format), already approved on the design card.

- **Entry file** `entries/<table>/<tx_id>-<n>.parquet`: one row per data file with `path, rows, bytes, schema_version`, and `c<id>_min`, `c<id>_max`, `c<id>_nulls` per data column, typed as in `ColumnStatistics` (long, double, string, boolean). The footer's key-value metadata names the table and schema version. `<table>` is the table id, or `<tx_id>.<op>` for a table created in the same transaction, as `data/` already does.
- **`AttachEntries(table, schemaVersion, path, count, rows, checksum, stats)`**, tag 10. `stats` are min / max / nulls per column over the whole file (min of mins, max of maxes, sum of nulls; unknown if any file's is unknown), in the inline encoding.
- **Validation in two places.** At submit (staging), the writer's process reads the entry file: CRC32 checksum, footer table, schema version, row count, and stats column types must match the pointer. At commit and replay, only what needs no I/O: the table is live, the schema version exists, the path is under `entries/`, counts are non-negative.
- **Removals.** Retiring one file a pointer holds adds a removal row `(table, file id)`, the same relation a clone uses for inherited files. `RetireAll` removes the table's own pointers, and a clone's `RetireAll` removes an inherited pointer as a whole, so `save to` stays one small record.
- **Conflicts.** `NoMatchingFileSince` checks a pointer added after the base by its whole-file min / max, without reading it. This can conflict where inline rows would not, never the other way.
- **Reads.** Expanding the pointers gives the same file list, in id order, as inline rows would, so `system.partitions`, `partition_stats`, row counts, `show versions`, and `log_catalog_pruning`-off reads are unchanged. Entry files are immutable, so their decoded rows are cached by path.
- **Pruning as a query** (behind `log_catalog_pruning`): pointers whose min / max fail `mayMatch` are skipped; surviving entry files are read with a row-group filter on the `c<id>_min` / `c<id>_max` columns, then filtered row by row; inline rows are filtered the same way; removals are subtracted. `delete` / keyed `append to` (`parts()`) and scans use it.
- **`system.entry_files`**: table, pointer id, path, files, rows, schema version, checksum; the view `system.entry_stats` shows each entry file's merged min / max / nulls per column as text, like `partition_stats`.
- **Threshold.** A statement writing more than 64 data files to a table writes an entry file instead of inline rows. The threshold is a `LogWarehouse` setting, so tests exercise both forms end to end.
- **Lean first.** Extend `WvletFormal/LogCatalog` with pointers: (a) a pointer's merged statistics are honest when its files' are, so skipping a pointer by them never drops a matching row; (b) the visible files of any sequence of add / attach / retire / retire-all / clone are the same whether each attach is inline or a pointer. Traces of both forms are replayed by `LogCatalogConformanceTest`.
- Tests cover the codec, footer and checksum rejection, inline vs pointer giving the same rows, pruning, removals, and clones, and old logs without pointers.

## Alternatives and Why Not?

- **Validate the footer inside the committer.** Commit and replay would read files; a follower replaying the log could fail on a missing file. The plan validates at submit.
- **Read the entry file in `NoMatchingFileSince`.** Exact, but makes commit validation do I/O; the whole-file min / max is sound and cheap.
- **Tombstone each inherited file on a clone's `RetireAll`.** One row per file defeats the pointer.
