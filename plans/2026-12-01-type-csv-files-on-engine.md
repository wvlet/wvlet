# Type CSV and TSV files from the engine's own inference

## Goals

- `from 'c.csv' | select n.sqrt, s.upper` returns values on the lite CLI, as it does for Parquet (#2686). Today it fails with "Unknown field or function 'sqrt' for a value of type long".

## Background

- Without DuckDB, only `Catalog.findFileSchema` can type a data file, and the in-process engine answers it for Parquet and Iceberg only.
- `CsvSource` infers column types from every value of the file, so a sample can disagree with the run: a column whose first 10,000 values are integers becomes a string if the last one is text.
- A CSV run is slow: on the packed lite CLI, `count(*)` takes 6.6 s on a 41 MB file and 27 s on a 213 MB file (load ~12). Asking `CsvSource` for its schema at compile time would parse the file this slowly twice.
- Typing happens on every compile: each statement of a REPL or server, and for files that only an unused `.wv` of the work folder names.

## Design

Lane: Express — a bug fix with a clear diagnosis. The work item gives the design direction and its constraint (the run's types, with a measured cost). No always-gate area. Merging is held: the user authorized a PR only.

- User flow: nothing to learn or set. Methods on CSV and TSV columns resolve wherever the engine reads the file: run, REPL, `build`, flows, and Node.js.
- A types-only scan walks the file's bytes and gives exactly the types the run infers. It stops looking at a column's values once the column is a string, and builds no rows or columns.
- `CsvSource` keeps inferring as it does, so query results can't change. A randomized test holds the two to the same names and types, over quoting, short rows, repeated headers, blank lines, mixed types, lone `\r`, and non-ASCII or invalid UTF-8 bytes.
- The scan reads the file in chunks, so its memory doesn't grow with the file. A `.gz` file is decompressed in memory, as at run time.
- The scan's answer is kept in a process-wide cache of 256 files, with the rules of `ParquetFooterCache`: valid for the same size and modified time, never kept for symbolic links or files written in the last 10 seconds.
- A pipe is not scanned, as the scan would consume it.
- Limit: compiling has no cancel token, so a REPL can't interrupt a scan.
- No `Optimization` toggle: this changes compile-time types, not the planner. Golden plans must not change.
- Contracts to update: `design/connectors.md` and `EngineFileSchemaTest`, which says that a CSV has no schema.
- DuckDB still types a single file where it is available, so the full CLI doesn't change.
- A column of booleans and numbers stays `any`, as at run time. A file that can't be read, or an empty one, stays untyped and the run reports as today.
- Measured on the 213 MB file: the scan takes 0.5 s, 2% of the file's run.

## Alternatives and Why Not?

- **`CsvSource(path).schema` at compile time.** One line, but doubles a 27 s query.
- **Keep the parsed file from compile to run.** No second parse, but the rows stay in memory from typing on, including for files of unused models.
- **A sample.** Cheap, but must also change the run to use the sampled types and fail on a later value that doesn't fit. That belongs to the streaming CSV scan item.
