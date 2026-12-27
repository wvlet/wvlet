# Small remote reads

## Goals

- A query that needs few rows, or only a row count, of remote Parquet files asks for little more than their footers.
- Requests per query are measured before and after on an in-process range server.

## Background

- `count(*)` read the first column of every row group, since a scan kept one column for its row count.
- `limit 10` started twice as many row groups as there are threads before it took the first row.
- Row groups that the statistics rule out were already skipped, and the footers are cached by ETag.

## Design

- Lane: Express. An engine optimization behind toggles, pre-approved by the goal.
- `row_count_scans`: a Parquet scan that nothing reads a column of reads none. The row counts come from the footers.
- `limit_first_parts`: a LIMIT directly over a scan pipeline first reads the row groups that hold its rows, then twice as many at a time, since a filter may leave fewer.
- The order of the rows stays the same.
- Tests count the requests, and compare the rows with the toggles on and off.

## Alternatives and Why Not?

- Answer min and max from the row group statistics: strings may be truncated and NaN is left out, so it needs its own rules. Follow-up.
- Drop the HEAD of an https file: it pins the version that every read checks.
- Skip the footers of files that an Iceberg table's manifests rule out: needs a uni change, in its own PR.
