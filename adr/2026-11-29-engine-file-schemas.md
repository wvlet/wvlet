# ADR: The in-process engine types the Parquet files it reads

Date: 2026-11-29 · PR #2686

## Context

- Schemas of `from '<file>'` come from DuckDB for Parquet and CSV ([ADR 2026-08-28](2026-08-28-data-file-schema-inference-routing.md)). The default (lite) CLI has no DuckDB, and DuckDB's `schemaOf` describes no folder, glob, or Iceberg table, so those columns had no compile-time type.
- A method on an untyped column isn't inlined. The engine then binds `n.sqrt` as the field `sqrt` of `n`, which was NULL for a number: an empty column, exit code 0. Since #2685 it is an error, "Unknown field or function".

## Decision

- **`Catalog.findFileSchema(path)`** asks the default catalog for a data file's columns. The default knows none. The in-process engine's catalog answers from the source that will read the path (`WvletEngine.fileSchema`), so `wvlet-lang` needs neither the engine nor a second Parquet reader.
- **DuckDB stays first** for a single file where it is available. The engine is asked when DuckDB is missing or describes nothing, and for paths that aren't a data file by extension: folders and Iceberg tables (also `*.metadata.json`, which was typed as JSON).
- **Builds and flows** compile with the default catalog of the compiler plus this one answer (`WvletEngineSession.typeFilesWithEngine`), not with a session's catalog: that would change their dialect and table names.
- **Only local paths.** Typing a remote file would read its footer at compile time, outside the query's cancel token and the version it pins, and also for files of the work folder that no query uses.
- **No `FileSchemaCache`.** The answer depends on the catalog, which `use` replaces. Single files are cheap through `ParquetFooterCache`; folders and Iceberg tables are listed at each compile.

## Consequences

- Nested columns are typed as arrays, maps, and records (`ParquetTypes`), though the engine holds them as `any`.
- Still untyped: remote Parquet, and CSV without DuckDB (the engine would have to parse the whole file). Their methods still fail, except those of `any`.
- `FileRef` to a typed path becomes `FileScan` of the same path, so plans don't change.
