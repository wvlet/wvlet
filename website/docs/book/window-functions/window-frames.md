---
description: "Limit a window to the rows near the current one, and avoid removing rows that a window needs."
sidebar_label: "6.3 Window Frames"
title: "Window Frames"
---

# Window Frames

You can limit a window to the rows near the current one. The part of `over` that sets this limit is called the *frame*. The examples use the sales of four days from [Running Totals](./running-totals.md).

## Nearby Rows

An average over a few days usually changes less from day to day than the daily amounts do. Use `rows [start, end]` to choose the rows around the current one. A negative number counts rows before it, and 0 is the current row:

```wvlet run
val daily(day, amount) = [
  [1, 10],
  [2, 30],
  [3, 20],
  [4, 40],
]

from daily
add amount.avg over (order by day rows [-1, 0]) as two_day_avg
```

For day 3, the window has the amounts of days 2 and 3, so the average is 25. For day 1, the window has only one row.

## Filters Above a Window

A `where` above the window changes the window. A window contains rows of the table that the line above returns. If a `where` removes a row, the row isn't in any window below it. This query removes day 1 first:

```wvlet run
val daily(day, amount) = [
  [1, 10],
  [2, 30],
  [3, 20],
  [4, 40],
]

from daily
where day > 1
add amount.lag over (order by day) as previous
```

Day 2 has no previous amount, although the original table has a day 1. This query computes the window first:

```wvlet run
val daily(day, amount) = [
  [1, 10],
  [2, 30],
  [3, 20],
  [4, 40],
]

from daily
add amount.lag over (order by day) as previous
where day > 1
```

Now day 2 has the previous amount 10. Both queries return three days, and only the order of the lines is different. When the first value of a window column is wrong, check whether a line above removed rows that the window needs.

## Summary

A window function computes a value for each row from a set of rows, and the result keeps every row:

- `over (partition by ...)` puts the rows with the same key in the window.
- `over (order by ...)` puts the rows up to the current one, and the rows tied with it, in the window. `rows` limits it to nearby rows.
- `lag` and `lead` return a value from the previous or the next row.
- To keep the top rows of each group, compute `row_number` in an `add` line and filter on the next line.
- A window contains only rows that the line above returns.

[Window Functions](../../syntax/window.md) lists the other ways to choose the rows, and the [Standard Library](../../syntax/stdlib.md#window) lists the functions.

Each query in this chapter read one table. In [Chapter 7](../combining-tables/index.md), you combine the rows of two tables.
