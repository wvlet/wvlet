# Fetch the rows of an indexed search by position

## Goals

- An indexed search returns few rows, so it should decode only the pages that hold them. On TPC-H SF10 order comments, every warm top-10 query should be at least 10 times faster than the scan.

## Background

- The Parquet reader took no row numbers, so `fewRows` found the rows through an integer column: it decoded that whole column, then filtered by its values. Most of a search's time went there, and a table without such a column got its row group decoded whole.
- uni 2026.12.14 reads rows by position (wvlet/uni#1551). It skips pages of flat columns, but decodes a list column whole.
- `search` and `nearest` read their rows through the same `LogFilePart.read`.

## Design

Lane: Express, as the direction was approved on 2026-12-25; results don't change.

- The Parquet `LogFilePart` passes the positions to the reader, and `fewRows` goes. Other file formats have no parts and still read by scanning.
- When every row of a row group is wanted, as for the filter of `nearest`, it is read without positions.
- Tests compare indexed searches with the scan over several row groups, NULLs, deleted rows, and a table without an integer column.

## Alternatives and Why Not?

- **Keep `fewRows` for dense selections.** It already gave up on more than 5% of a row group.
