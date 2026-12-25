# Engine: resolve a relative glob against the working folder

## Goals

- `wvlet run -w <folder> "from 'dir/*.parquet' ..."` reads `<folder>/dir/*.parquet` on the wvlet engine, as it does with DuckDB and as `from 'dir'` already does.
- A glob that matches no file fails with a one-line `FILE_NOT_FOUND` error, not an uncaught `ParquetException` stack trace.

## Background

- `WvletEngine.resolvePath` prefixes the engine's base folder (the CLI's `-w`) only when the joined path exists as a file or folder. A glob never exists as a path, so it stays relative to the process's current folder.
- The compiler resolves relative data paths against the working folder (`Context.dataFilePath`). With the DuckDB driver installed, the compiler had already prefixed the path, so the bug shows only on the default, DuckDB-free CLI.
- uni's `Parquet.dataset` throws `ParquetException("No Parquet files found matching …")` for an empty glob, and the engine passes it through unwrapped.

## Design

- Lane: Express. A bug fix with a clear diagnosis and no always-gate area.
- A relative glob resolves against the base folder when its fixed folder part (the segments before the first `*`, `[`, or `{`, the glob characters the engine already recognizes for remote files) exists there. Otherwise it stays as written, so a glob relative to the current folder still works when `-w` isn't given.
- When the folder exists in both places, the working folder wins, as in the compiler. Plain files and folders keep today's order.
- A local glob that matches no Parquet file fails with `FILE_NOT_FOUND` naming the path it looked for.
- Tests: an engine test with a base folder that isn't the current folder, reading a glob, plus the no-match error.

## Alternatives and Why Not?

- Always prefix the base folder for every relative path: matches the compiler, but changes plain files that today resolve against the current folder first. That is out of scope for this fix.
