# Type data files with the engine in the npm and Native `wvlet run`

## Goals

- `wvc run -t wvlet` (Scala Native, no libduckdb) compiles and runs all 22 spec/tpch queries over Parquet files, with the same results as with libduckdb.
- Column types of Parquet files (dates, decimals, strings) come from Parquet footers read through Uni when DuckDB is absent.

## Background

- `RelationRefResolver.analyzeDataFile` infers a non-JSON file's schema only through DuckDB. Without it, `resolveDataFileRef` falls back to `catalog.findFileSchema(path)`.
- The engine already answers that question from Parquet footers via Uni: `WvletEngine.fileSchema` (Parquet files, folders, globs, Iceberg; CSV/TSV through `CsvTypes`). Engine sessions (`WvletEngineSession.catalog`, the REPL, `ModelBuilder`, flows via `typeFilesWithEngine`) plug it into their compile catalog.
- The npm/Native CLI's one-shot `run` (`WvletCli.runLocally` → `WvletCliCompiler.compileForRun`) compiles with the profile's plain catalog, which never asks the engine. So without libduckdb the columns have no types and stdlib methods (`like`, `in`, `extract`) don't resolve: 9 of 22 TPC-H queries fail. Reproduced on the Spark host (q7, q13).
- The JVM CLI bundles DuckDB, so it always infers through DuckDB and is unaffected.

## Design

- Lane: **Express** — a fix with a clear diagnosis, no user-facing surface beyond queries that failed now working, no always-gate area. Per the launch prompt, the PR is not merged by this session.
- When the run's effective engine is the in-process wvlet engine, `WvletCli` compiles with `WvletEngineSession.typeFilesWithEngine(compiler, workFolder)`, the same hook builds and flows use. No new inference code.
- DuckDB keeps precedence when it is loaded (unchanged `analyzeDataFile` order), so runs with libduckdb are unchanged.
- CSV/TSV gets the same benefit for free (the engine's `fileSchema` covers it). JSON already uses the JSON analyzer. Other formats stay as today.
- `wvc compile` (SQL for DuckDB/Trino) without libduckdb stays as it is: it has no engine to read files with, and SQL generation doesn't need types for those dialects. Noted as a follow-up only if it turns out to matter.
- Tests: a shared cli-core test runs a query over a Parquet file with a date and a decimal column through `run -t wvlet` and checks a typed stdlib call resolves; on Native (no libduckdb in CI) it exercises the footer path. Plus a native TPC-H check on the Spark host (all 22 queries, results compared with a libduckdb run).

## Alternatives and Why Not?

- Infer Parquet schemas inside wvlet-lang via Uni's Parquet reader: duplicates the engine's Parquet→DataType mapping (`ParquetTypes`) in a second place; the engine's version is already shared across JVM/JS/Native.
- Make wvlet-lang always ask the engine: lang can't depend on wvlet-engine; the catalog hook (`findFileSchema`) is the existing seam.
