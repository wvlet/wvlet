# Stream query results

## Goals

- Showing the first rows of a large result takes constant memory and stops early, in the REPL, `wvlet run`, and the server.
- Nothing that is saved or piped loses rows.

## Background

- `from 'lineitem.parquet'` (60M rows) held every row to show 40: 4.6 s and 7.5 GB, out of heap at `-Xmx2g`; with `limit 40`, 1.7 s and 1.2 GB (one run each, 2026-11-29).
- The footer, the API, and `test _.size` read an exact total, so a limit can't simply be pushed into the plan.
- `wvlet run --format csv` on the JVM used the display limit and wrote only 40 rows.

## Design

Lane: Standard. The user chose "count up to a cap" and "REPL and wvlet run" on 2026-11-29, then added the server.

- The engine keeps the first rows and counts the others without holding them. Past 10,000 rows (or the row limit, if larger) it stops, and the total is a lower bound: `10,000+ rows (40 shown)`.
- A statement with a `test` or `debug` counts to the end, so `_.size` stays exact. Saves, flows, for-loops, and the embedded API read every row as before.
- The API adds `hasMoreRows` (default false) next to the row counts; older clients keep reading the numbers. The UI shows `10,000+ rows`.
- `--format csv` prints every row.

## Alternatives and Why Not?

- Stopping at the display limit: a 100-row result would lose its total.
- Always counting to the end: constant memory, but the whole query still runs.
