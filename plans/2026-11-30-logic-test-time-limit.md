# A time limit that a logic-test file sets

## Goals

- Fix the flake of the full DuckDB corpus, with no query dropped.

## Background

- `settings/max_execution_time.test` limits DuckDB's queries to 50 ms. The test runner lists the tables on the same connection, so a slow listing ends the file ("DuckDB doesn't list its tables") and the floor of `settings` fails.
- The runner's other queries are under the limit, too: reading a result back, dropping the table that keeps it, and writing tables to Parquet.

## Design

Lane: Express — a fix of test code with a clear diagnosis. Merging is asked for.

- The limit holds only while a statement of the file runs. Before each, the runner sets it as the file did (locally, or by resetting the local value to the global one); after it, the runner sets a local 0. The setting isn't transactional.
- The value and its scope are read after a statement that names the setting, so other files, and SQLite's corpora, run no further query.
- A macro named `duckdb_types` makes the runner's listing slow, and so the failure deterministic in a test.

## Alternatives and Why Not?

- A second connection: it doesn't see temp tables and the open transaction.
- Lifting the limit around the listing only: the runner's other queries stay under it.
- Retrying after a failure: in a transaction, the failure has already aborted it.
