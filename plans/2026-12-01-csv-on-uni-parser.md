# Read CSV with uni's parser, for both the run and compile-time types

## Goals

- One CSV parser in the engine: uni's `wvlet.uni.text.csv`, already streamed in chunks, fuzzed, and shared by JVM, Scala.js, and Native.
- Compile-time types (`CsvTypes`, #2766) equal the run's by construction: both read the same records and type each cell with the same function. The hand-written byte scanner and the test that held it to the run go away.
- Malformed files fail with a line and column, instead of being read in a way the user didn't intend.

## Background

- The engine's `CsvSource` has its own lenient parser. #2766 copied its rules into a byte scanner for compile-time types; that copy caused three of the bugs found in review.
- uni's `CSVFormat` already reads records from file chunks (`readFileRecords`), decodes UTF-8 across chunks, skips a byte order mark, and treats an empty field as null.
- uni's `TSV` preset uses backslash escapes and `\N` for null. The engine reads TSV as CSV with tabs, quotes included, as DuckDB does.

## Design

Lane: Standard — results change for malformed files. Direction approved by the user on 2026-12-01; merging is held until approved.

- `CsvSource` and `CsvTypes` read records through uni: `CSV`, and `TSV.quoted` for `.tsv`, with ragged rows allowed, so a short row still reads as nulls.
- Each cell is typed by the existing `CsvSource.typed`. `CsvTypes` stops looking at a column once it is a string, as now.
- A fast path for common numbers and booleans goes into the shared typing function, not into either caller, so the run gets faster too and the two can't disagree.
- What a user sees change, listed in the PR with each file's old and new result:
  - A quote inside an unquoted field (`1"2"3`), an unclosed quote, and text after a closing quote fail with the line and column.
  - A byte order mark is no longer part of the first column's name.
  - A blank line before the header is skipped; main took it as a one-column header. Other blank lines and one-column files read as before.
  - A string column keeps each value's text: main turned `007` into `7`, `1.50` into `1.5`, and `TRUE` into `true` when the column held other text too.
- `HeldFiles` (remote CSV) and `.csv.gz` use the same records, from their bytes.
- No `Optimization` toggle: plans don't change, and two parsers would undo the point. Speed is compared against an origin/main pack on the 213 MB file, for the run and for compile-time types.
- Tests: the existing CSV specs and engine tests, uni's parser errors surfaced as query errors, and the changed cases above.

## Alternatives and Why Not?

- **Keep the engine's lenient parser and share it with `CsvTypes`.** Equal types by construction too, but keeps a second, unfuzzed CSV parser and silent misreads.
- **uni's `TSV` preset for `.tsv`.** Matches PostgreSQL `COPY`, but changes how quoted TSV files read, and DuckDB reads them quoted.
