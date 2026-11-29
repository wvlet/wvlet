# Type Parquet file references from the engine's own reader

## Goals

- `from 'x.parquet' | select n.sqrt, s.upper` returns values on the lite CLI. Today it prints empty `any` columns with exit code 0, which looks like a correct answer.

## Background

- Schema inference of `from '<file>'` asks DuckDB for Parquet and CSV (ADR 2026-08-28). The lite CLI, now the default, has no DuckDB, so the columns stay untyped at compile time.
- An untyped `n.sqrt` is not inlined. The engine's binder then reads it as field `sqrt` of `n`, and a field of a value that is not a struct is NULL.
- Checked with real packs of 2f210d8a3, in-process engine:
  - Lite, Parquet: `sqrt`, `upper`, date `.year`, and map `.keys` are empty; array `.size` and decimal `.round` work.
  - Full, Parquet: all of these work, as DuckDB types the file.
  - Folders and globs of Parquet are empty on lite and on full.
  - CSV is empty on lite only. JSON works on both.
  - `t.n.sqrt` through an alias is empty on both CLIs and for JSON too, where the columns are typed. It is a separate name-resolution bug.
  - `n.no_such` and `n.sum.no_such` are empty on both.
- The engine already types its registered tables this way: the session's catalog holds their footers' columns. `run`, the REPL, and the embedded API set that catalog as the compiler's default, also on `use <connector>`. `build` and flows compile without it, so `build` would save the empty columns into tables.
- Remote Parquet (https, s3) may be opened only through `RemoteFiles`, which checks the process policy at every open.

## Design

Lane: Standard — query results change for users.

- User flow: nothing to learn or set. The same query that printed empty columns prints values. Queries for DuckDB, Trino, or another engine are unaffected.
- The compile-time catalog gains one question: the schema of a data file, answered by default with "unknown". The in-process engine's catalog answers it with the source that will read the file. `wvlet-lang` gains no dependency on the engine.
- DuckDB still types a single file where it is available, so the full CLI doesn't change. The engine is asked for the rest: every Parquet path on lite, Node, and Native, and folders, globs, and Iceberg tables everywhere. It is asked before the file extension is looked at, since a folder has none.
- `build` and flows compile with the engine's catalog when they run on the in-process engine. Models with another engine of their own keep compiling as today.
- Nested columns get array, map, and struct types from the footer, as DuckDB gives. Where the engine has only `any`, the column stays `any`.
- Each query reads the same file as today: the engine's own path lookup both types it and reads it.
- Cached schemas are kept per catalog, so `use` can't carry one engine's types to another. A single local file is checked by its modified time; folders, globs, and Iceberg tables are asked again at each compile.
- A file that can't be read stays untyped, and the run reports the error as today. Cancellation and permission errors are not swallowed.
- No `Optimization` toggle: this changes compile-time types, not the planner. Golden plans must not change.
- Tests cover each kind of path without DuckDB, `build`, flows, `use`, and rewritten files. The packed lite CLI is checked for values.

### To decide

- **Remote Parquet (https, s3)?** Typing it reads footers at compile time, which is outside the query's cancel token and its pinned version, and also for files in the work folder that the query doesn't use. Recommended: local files here, remote as a follow-up with its own design.
- (Done meanwhile in #2685, with `t.n.sqrt`.) **Should an unresolved method be an error?** The engine can reject a field of a value whose type has no fields (`n.no_such` on a long), and keep NULL for `any`, where it may be JSON. It would catch the cases that stay silent, including remote files, CSV, and `t.n.sqrt`, but a query that runs today with an empty column would fail. Recommended, as a separate PR.
- **CSV on lite?** The engine has to parse the whole file to type it. Recommended: a follow-up.

## Alternatives and Why Not?

- **A Parquet footer reader in `wvlet-lang`.** A second place that opens paths and maps Parquet types, which can disagree with the engine.
- **Resolve methods in the engine's binder.** It knows the types, but inlining stdlib methods belongs to the typer, and every later type in the query would still be `any`.
- **Only the error.** Tells the user, but the query should work.
- **The engine types every file, before DuckDB.** One rule for lite and full, but it changes types and path lookup on the full CLI, which works.
