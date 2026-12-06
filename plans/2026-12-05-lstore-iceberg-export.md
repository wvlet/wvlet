# L-Store: read-only Iceberg export

Phase 7b of [2026-12-05-lstore-reliability.md](2026-12-05-lstore-reliability.md) (Positioning, phase 7, risk "Iceberg export drift").

## Goals

- DuckDB, Trino, Spark, and Snowflake read an L-Store table at a version as an Iceberg v2 table, with no data copied: L-Store stays the write side, readable everywhere.
- What other engines read is exact: the same rows as the L-Store read at that version, statistics that never make them prune a matching row, and an error, not a wrong read, for anything Iceberg can't express.
- An export keeps working until it is replaced: expiry and garbage collection never delete a file it references.

## Background

- Data files are plain Parquet with `field_id` = catalog column id (#2876), so Iceberg readers can follow renames and added columns by field id.
- Per-file row counts, sizes, and statistics (min / max / nulls by column id) are in the catalog and in partition sets; nothing needs a footer read.
- uni writes Iceberg tables (manifests, manifest lists, metadata.json), but that code and its Avro writer are `private[cloud]` and take uni's own write plans, not a list of existing files. Exposing them would need a uni release first.
- Expiry keeps the files of retained versions plus pinned versions (snapshots); the Lean model's `keepIds` already takes a generic pin list. After log truncation, a version below the horizon can't be re-read from the log, so a pin must hold the files by path.

## Design

Lane: Standard — a new procedure and CLI command, a new folder in the database layout, and a change to what expiry keeps. The launch prompt gave the direction and merge authorization.

- **User flow.** `call export_iceberg('t')` (or `call export_iceberg('t', version: 12)`, `wvlet catalog export-iceberg <db> t [--version 12]`) writes `iceberg/t/` in the database and returns its path, version, files, and rows. Other engines read it as `iceberg_scan('<db>/iceberg/t')` (DuckDB) or register `iceberg/t/metadata/vN.metadata.json` in their catalog. Re-running replaces it; `call drop_iceberg_export('t')` removes it and releases its files.
- **What is written.** `metadata/v<N>.metadata.json` (format 2, one snapshot whose id is the L-Store version, an unpartitioned spec, the table's current schema with field ids = column ids), one manifest list, one manifest with every live file of that version (inherited and partition-set files included) by absolute path, and `version-hint.text`. Iceberg field id = column id + 1. The export's own state, `iceberg/t/export.json`, records the table id, version, whether it follows the latest version, and the data file paths. A replaced export's metadata files are deleted by the export that replaces it.
- **Written by wvlet, not uni.** A small Avro container writer (null codec) and the metadata JSON in `catalog/lstore/`, since uni's are private. Revisit when uni exposes a "commit these files" API.
- **Types.** Exported only with an exact Iceberg mapping: boolean, int, long, double, string, date, timestamp (micros), timestamptz, decimal(p, s). A table with any other type (`null`, `any`), or a live file whose column was widened in a way Iceberg v2 can't promote (int or long to double), is refused with an error naming the column.
- **Statistics.** Row counts, sizes, value counts (= rows), and null counts always. Bounds use Iceberg's single-value encoding (little-endian ints and longs, IEEE doubles, UTF-8 strings, big-endian unscaled decimals). Omitted when they would not be exact under Iceberg's order: a string bound with any char at or above U+D800 (L-Store compares UTF-16 units, Iceberg UTF-8 bytes), and a double bound of zero is written as -0.0 (lower) or +0.0 (upper).
- **Field ids start at 1.** DuckDB rejects Iceberg field id 0, and L-Store column ids start at 0. New data files write Parquet `field_id` = column id + 1 and mark it with the footer key `wvlet.lstore.field_id_base`; readers subtract the base. Reader feature `field_id_base`, added when shifted files meet reads by column id (a commit that needs `column_ids`, or that adds files to a database listing it). The export refuses a table whose live files number from 0, until it is re-saved. (Decided with the user: shift ids in this PR.)
- **Schema history.** Every L-Store schema version goes into the metadata as an Iceberg schema, so readers know the ids of dropped columns older files hold (uni reads a file by id only when every id in it is known).
- **Files without field ids** (written before #2876) are read by name: the export adds `schema.name-mapping.default` with each column's names across schema versions, leaving out a name two columns have used.
- **Refresh.** On demand by re-running the call. With the new `log_iceberg_export_refresh` toggle (on by default), a write through `TableWriter` to a table whose export follows the latest version re-exports it after the commit, like `log_file_rewrite` and `log_catalog_expiry`. An export at a given version never follows.
- **Retention.** Expiry's kept set and garbage collection's named set add the paths of every `export.json`, so an export is a pin by path until it is replaced or dropped. In Lean this is a pin of `keepIds` (`export_keeps`, a corollary of `expire_keeps`); `keepIds` itself is unchanged.
- **Scope limits.** Main branch only (an export on a branch is refused: `iceberg/<table>` is per database); local databases (object stores follow phase 7a); not a format change (no feature: older builds ignore `iceberg/`, but their expiry doesn't keep exported files, noted in the spec).
- Tests: DuckDB's `iceberg_scan` (duckdb_jdbc) and the engine's Iceberg reader return the L-Store rows at the exported version after append, delete, alter (rename, add), rewrite_files, and expiry; refused types; bound encoding.

## Alternatives and Why Not?

- **Expose uni's Iceberg writer and bump uni.** Blocks on a uni release, and its write plans assume uni wrote the files; a later uni API can replace the small writer.
- **Pin the export's version in the retention floor.** Holds the whole catalog's versions and breaks after log truncation; a pin by path holds only the exported files.
- **Copy the files under `iceberg/t/data/`.** Doubles storage for the read-only view the plan wants for free.
- **An Iceberg REST catalog in `wvlet server`.** Later option in the plan; file metadata works with every engine today.
