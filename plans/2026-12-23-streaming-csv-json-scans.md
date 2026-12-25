# Streaming, parallel CSV and JSON scans

## Goals
- A large CSV or JSON Lines file scans in constant memory, on all cores: a 1 GB CSV within 2x of DuckDB.
- Column types stay those of all values, the same at compile time and at run time (#2766).

## Background
- `CsvSource` and `JsonSource` read the whole file into memory and build one batch on one thread.
- DuckDB types a CSV from a sample and fails when a later value doesn't fit. Our types come from every value, and no file fails to parse.
- A quoted CSV value may hold line breaks, so a byte offset alone doesn't tell where a record starts.

## Design
Lane: Express under the goal's pre-approval (engine internals, no new syntax or stored format).
- Two passes over a large file, both in parallel. The first finds the types, the row counts, and where each part starts; the second reads the parts as scan splits, like Parquet row groups.
- A part guesses its start from the next line break. When the part before ends elsewhere, the guess was inside a quoted value, and that part is read again. The result never depends on the guess.
- Both passes read one version of the file, or the query fails and says that the file changed.
- Files of up to 4 MB, gzipped files, pipes, and downloaded files are still read whole and kept for the query.
- JSON Lines files follow in a second PR, the same way. Every line break ends a record, so no part is read again. A text that is one array or object is still read whole.
- Compile-time JSON types still come from the first 20,480 records, but only the start of the file that holds them is read.

## Alternatives and Why Not?
- Types from a sample: a value after the sample would fail the query or change its result.
- uni's parser on each part: it doesn't report where a record ends, and it builds a String per cell. It stays as the tests' oracle.
