# L-Store column ids and metadata-only schema changes

Phase 4 of [2026-12-05-lstore-reliability.md](2026-12-05-lstore-reliability.md).

## Goals

- `alter table` add, drop, rename, and widening casts commit without rewriting a table's data files, so a column change on a large appended table costs one log record.
- Data files carry the catalog column id as Parquet `field_id`, so readers follow renames (and other engines can, after Iceberg export in phase 7).

## Background

- `LogWarehouse.alter` stages `SetSchema` and rewrites every live file (`RetireAll` + `AddFiles` of the old rows in the new shape), so every live file holds the current columns by name. `TableWriter.alterTable` already routes narrowing or incompatible changes (and added columns with defaults or NOT NULL) to `replace`; only compatible changes reach `alter`.
- `LogTable` and `LogPart` are `ParquetSource`s that read columns by name. `ParquetFolder` already reads a schema-evolved folder file by file, with NULLs for a file's missing columns.
- uni 2026.4.6 writes and reads `field_id` (`ParquetField.fieldId`); no uni change is needed.
- The catalog records each file's schema version (`PartitionRow.schemaVersion`) and the columns of every schema version (`CatalogReader.columns(id, version)`).

## Design

Lane: Standard (on-disk format and a reader feature); the direction and merge authorization come from the launch prompt.

- Writes: every data file L-Store writes sets `field_id` = catalog column id on each top-level field.
- Reads (always, whatever the toggle): for each file, the table's column `c` is the file's field whose `field_id` is `c`'s id when the file has field ids, else the field named as `c`'s id was named in the file's schema version. A column the file lacks reads as NULL; a column whose type widened since is cast (int → long / double, long → double).
  - A table whose files all hold its current columns reads exactly as today (same `ParquetFolder`, same plans).
  - Otherwise the table's folder is schema-evolved with a per-file column map: scans read each file's own column names and rename and cast the batches, statistics filters are renamed per file (conjuncts on missing or cast columns dropped), and, as for any evolved folder today, no row filter is pushed into the scan. Planning statistics come from the catalog by column id, so pruning follows renames.
  - `LogPart` (files of a copy-on-write delete or keyed append) reads through the same map.
- `alter` with the new toggle `log_metadata_schema_changes` (on) stages only `SetSchema` when the table has files; off, it rewrites as today. Narrowing and incompatible changes still go to `replace`.
- Format: reader feature `column_ids`. A transaction with a `SetSchema` of a table and no `RetireAll` of it needs the feature (`LogProtocol.Support.requiredBy`), so the first metadata-only change enables it and older builds then refuse the database with `UNSUPPORTED_LOG_FORMAT`. Writing `field_id` alone needs no feature (older readers ignore it, and every live file still holds the current columns). `design/lstore-format.md` defines the feature, the read rule, and the new golden database `format-1-column-ids`.
- Lean: `WvletFormal/LogCatalog/Schema.lean` models schema versions (ids, names, types, widenings) and files written at a version with or without field ids; theorem: reading a file by id under the current schema equals reading the file rewritten at every schema change, and reading by name at the file's version equals reading by id. The fixture adds schema-change runs that `LogCatalogConformanceTest` replays through `LogWarehouse` with the toggle on and off.

## Tests

- Add, drop, rename, widen across files of several schema versions give the same rows as with the toggle off (full rewrite), for scans, filters, delete, and keyed append.
- Old files without field ids (golden `format-1`) still read; a database with metadata-only changes is refused by a build that doesn't know `column_ids`.
- Statistics and pruning follow the column id across renames (`system.partition_stats`, pruned file counts).

## Alternatives and Why Not?

- Map by name at the file's schema version only, without `field_id`: works for L-Store, but other engines reading the files (Iceberg export) need field ids, and it's free to write them now.
- Rename the columns of each file in a footer-only rewrite: still rewrites every file's footer, which on object stores is a full object rewrite.
- A writer feature instead of a reader feature: older builds would read renamed columns as NULL silently.
