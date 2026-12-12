---
description: Count how many intervals overlap at each moment and merge overlapping intervals into covered ranges with interval_depth and interval_merge.
---

# Intervals

Rows with a start and an end, such as jobs, sessions, bookings, or validity periods, are intervals. Two pipe operators answer the common questions about them without hand-written window queries:

- `interval_depth(start, end)`: how many intervals are open at each moment, for peak concurrency or load over time.
- `interval_merge(start, end)`: the ranges the intervals cover, for busy periods or gaps between them.

```wvlet run
val jobs(name, started_at, ended_at) = [
  ['a', 1, 5],
  ['b', 3, 7],
  ['c', 7, 9],
  ['d', 11, 12],
]

from jobs
| interval_depth(started_at, ended_at)
order by at
```

```
┌─────┬───────┐
│ at  │ depth │
│ int │ long  │
├─────┼───────┤
│   1 │     1 │
│   3 │     2 │
│   5 │     1 │
│   7 │     1 │
│   9 │     0 │
│  11 │     1 │
│  12 │     0 │
├─────┴───────┤
│ 7 rows      │
└─────────────┘
```

Each row says that from `at` until the next `at`, `depth` intervals were open: two jobs ran from 3 to 5, and none from 9 to 11.

## Intervals are half-open

Each row covers `[start, end)`: it includes its start and excludes its end. A job ending at 7 and another starting at 7 never overlap, so `depth` stays 1 at 7 above.

- Rows with a NULL start or end are dropped.
- Rows whose end is not after their start are empty and dropped.
- `start` and `end` can be columns or expressions of a number, date, or timestamp type, the same type for both.

## Count intervals over time

`interval_depth` returns one row per distinct start or end, with the number of intervals covering `[at, next at)`. The last row has depth 0. Aggregate it for the peak:

```wvlet
from jobs
| interval_depth(started_at, ended_at)
| agg depth.max as peak
```

To count the intervals open at one moment, filter the rows directly:

```wvlet
from jobs
where started_at <= 4 and ended_at > 4
count
```

## Merge overlapping intervals

`interval_merge` returns the maximal ranges the intervals cover, as `start_at` and `end_at`, with the number of `intervals` in each range. Overlapping and touching intervals join one range, since together they cover it without a gap:

```wvlet
from jobs
| interval_merge(started_at, ended_at)
order by start_at
```

```
┌──────────┬────────┬───────────┐
│ start_at │ end_at │ intervals │
│   int    │  int   │   long    │
├──────────┼────────┼───────────┤
│        1 │      9 │         3 │
│       11 │     12 │         1 │
├──────────┴────────┴───────────┤
│ 2 rows                        │
└───────────────────────────────┘
```

The gaps are the spaces between consecutive ranges, here from 9 to 11.

## Name the interval columns once

Instead of passing the start and end to each operator, map rows to an interval once with `extend`, then call the operators with no arguments:

```wvlet
extend job_run as interval[timestamp] = {
  def interval_start = created_at
  def interval_end = finished_at
}

from job_runs
where status = 'success'
cast as job_run
interval_depth
```

- `interval[A]` has two members, `interval_start` and `interval_end`, both of type `A`: a number, date, timestamp, or string type. Each def is an expression over the columns, so `def interval_end = created_at + elapsed` works too.
- `cast as job_run` gives the rows the mapping. It keeps every column and changes no SQL. The mapping holds through `where`, `order by`, and `limit`, and ends at an operator that changes the columns, such as `select`, `join`, or `agg`: cast again after one.
- When the name of a mapping is a table, a model, or a `val` table, its rows have the mapping without a cast: after `extend job_runs as interval[timestamp] = { ... }`, write `from job_runs interval_depth`.
- Wvlet checks the mapping against the rows: each def must use their columns and have type `A`.
- Passing columns explicitly, `interval_depth(started_at, ended_at)`, still works on any rows.

## Engines

Both operators compile to standard window-function SQL, so they run on the Wvlet engine, DuckDB, Trino, Snowflake, and Hive. They work on the whole input: to compute them per group, such as per account, filter to one group first.

A partial query of your own named `interval_depth` or `interval_merge` takes precedence over these operators.
