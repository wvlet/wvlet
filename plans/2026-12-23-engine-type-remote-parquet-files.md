# Type remote Parquet files, so that methods on their columns resolve

## Goals

- `from 'https://host/x.parquet' select n.sqrt` works as it does for a local file, on https and S3, in the CLI, the REPL, the server, and an embedded engine.
- Compiling sends no request that running the query wouldn't send.

## Background

- The in-process engine types local files at compile time through `Catalog.findFileSchema`. It leaves remote paths untyped, so a method on their columns fails with "Unknown field or function" unless the column is cast first.
- They were left out because typing reads a footer at compile time: outside the query's cancel token, outside the version that the query pins, and also for `.wv` files of the work folder that the query doesn't use.
- Editors, `wvlet compile`, and build planning compile without running, some of them on every keystroke.

## Design

Lane: Standard, pre-approved by the user's answer "fix remote types" (2026-12-23).

- **Who types:** only a compiler whose host runs what it compiles, through `CompilerOptions.typeRemoteFiles` (off by default). The script runners and the embedded engine turn it on. Editors, `wvlet compile`, and planning keep remote files untyped.
- **Scope:** only the files that the running query can reach. `RemoveUnusedQueries` leaves out a unit that reads a remote file, directly or through other units, unless the query names one of its definitions. The match is by name, so it may keep a unit that isn't needed, but never drops one that is.
- **Freshness:** a unit that reaches a remote file is compiled again for each query, so a REPL sees the file's current columns.
- **Version:** the types come from the version known when compiling, and the footer stays in `RemoteFiles`' cache, so the run doesn't read it again. The run still pins its own version. When that version's columns differ from the compiled ones, the query fails and says that the file changed.
- **Cancel:** the compile runs on the query's thread, and `RemoteCall` turns that thread's interrupt into QUERY_CANCELLED, as during a run.
- **Policy:** the footer is read through `RemoteFiles`, which checks `RemoteAccess` on every open. A refused path sends no request.
- **Formats:** Parquet files, globs on an object store, and Iceberg tables. Remote CSV and JSON stay untyped: their types need the whole file.
- **Errors:** a file that can't be read stays untyped, and the run reports the error where it scans the file.

## Alternatives and Why Not?

- Type every remote file at compile time: opening a project would send requests for models nobody runs.
- Compile first, and read the schema only when a method doesn't resolve: the types of a query would depend on whether it happens to call a method.
- Resolve methods in the engine at run time: the typer decides overloads and return types, so this would be a second typer.
