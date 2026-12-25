---
description: "Count how many intervals overlap at each moment, and merge overlapping intervals into ranges."
sidebar_label: "17.2 Intervals"
title: "Intervals"
---

# Intervals

An *interval* is a row with a start and an end, such as a job, a meeting, or a hotel stay. A question about intervals often depends on several rows at once. For example, how many jobs ran at the same time?

`interval_depth` takes the columns of the start and the end. This table has four jobs, and the numbers are hours:

```wvlet run
val jobs(name, started_at, ended_at) = [
  ['a', 1, 5],
  ['b', 3, 7],
  ['c', 7, 9],
  ['d', 11, 12],
]

from jobs
apply interval_depth(started_at, ended_at)
order by at
```

The result has a row for each hour at which the number of running jobs can change. `depth` is that number from the hour `at` until the hour in the next row. One job ran from 1 to 3, two jobs ran from 3 to 5, and no job ran from 9 to 11.

An interval includes its start and excludes its end. Job `b` ended at 7 and job `c` started at 7, so they didn't run at the same time, and `depth` at 7 is 1.

The result is a table, so an `agg` below it returns the largest number of jobs at the same time:

```wvlet run
val jobs(name, started_at, ended_at) = [
  ['a', 1, 5],
  ['b', 3, 7],
  ['c', 7, 9],
  ['d', 11, 12],
]

from jobs
apply interval_depth(started_at, ended_at)
agg depth.max as most_jobs
```

## Merging Intervals

`interval_merge` combines the intervals that overlap or touch into one range, with the columns `start_at` and `end_at`. It tells you when at least one job was running:

```wvlet run
val jobs(name, started_at, ended_at) = [
  ['a', 1, 5],
  ['b', 3, 7],
  ['c', 7, 9],
  ['d', 11, 12],
]

from jobs
apply interval_merge(started_at, ended_at)
order by start_at
```

Jobs `a`, `b`, and `c` cover the hours from 1 to 9 without a gap, so they form one range. `intervals` is the number of jobs in the range.

The start and the end can also be dates or timestamps. [Intervals](../../syntax/intervals.md) covers the other options.
