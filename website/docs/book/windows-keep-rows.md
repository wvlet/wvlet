---
description: "Window functions in Wvlet compute a value for each row from other rows and keep every row: totals per group, running totals, differences from the previous row, and rankings."
sidebar_label: 6. A Window Keeps Every Row
title: A Window Keeps Every Row
---

# A Window Keeps Every Row

How do you compare a row with other rows? An `agg` can tell you that a shop sold 40 in total, but its result no longer has the sales. To compute each sale's share of the total, you need the sale and the total on the same row. *A window function computes a value for each row from a set of rows, and the result keeps every row.* That set of rows is the *window*.

## `over` Computes a Total Without Removing Rows

This query uses the five sales from [Chapter 5](./groups-hold-rows.md):

```wvlet run
val sales(shop, item, amount) = [
  ['east', 'pen', 10],
  ['east', 'ink', 30],
  ['west', 'pen', 20],
  ['west', 'pad', 5],
  ['west', 'ink', 15],
]

from sales
add amount.sum over (partition by shop) as shop_total
```

The result has all five sales, and each one has the total of its shop. `over` after an aggregate function makes it a window function. The parentheses say which rows are in the window. `partition by shop` means the rows with the same `shop` as the current row.

In Chapter 5, `add amount.sum` failed, because `add` computes one value for each row and nothing said which amounts to add up. `over` says which ones.

`shop_total` is an ordinary column for the lines below, so the next line can use it to compute the share of each sale:

```wvlet run
val sales(shop, item, amount) = [
  ['east', 'pen', 10],
  ['east', 'ink', 30],
  ['west', 'pen', 20],
  ['west', 'pad', 5],
  ['west', 'ink', 15],
]

from sales
add amount.sum over (partition by shop) as shop_total
add (amount * 100 / shop_total).round(1) as percent
```

The ink sale is 75 percent of the total of the `east` shop.

Without a `partition by`, the window has all the rows of the table. `amount.sum over ()` returns 80 for each of the five sales.

## `order by` in a Window Adds Up the Rows So Far

A window can also depend on the order of the rows. This table has the sales of four days:

```wvlet run
val daily(day, amount) = [
  [1, 10],
  [2, 30],
  [3, 20],
  [4, 40],
]

from daily
add amount.sum over (order by day) as total_so_far
```

With `order by day`, the window starts at the first day and ends at the current row. Each row therefore has a different window:

| day | Amounts in the window | total_so_far |
| --- | --- | --- |
| 1 | 10 | 10 |
| 2 | 10, 30 | 40 |
| 3 | 10, 30, 20 | 60 |
| 4 | 10, 30, 20, 40 | 100 |

The result is called a *running total*. If several rows have the same `day`, they are all in each other's window, so they get the same total.

You can use both parts together. `over (partition by shop order by day)` computes a separate running total for each shop.

The `order by` in the parentheses affects only the window function, and it doesn't sort the result. To sort the result, add an `order by` line to the query, as before.

## `lag` Returns a Value from the Row Before

Some functions work only with `over`. `lag` returns the value of a column in the previous row, and `lead` returns the value in the next row. The `order by` in the parentheses decides which row is the previous one. This query computes how much the sales changed from one day to the next:

```wvlet run
val daily(day, amount) = [
  [1, 10],
  [2, 30],
  [3, 20],
  [4, 40],
]

from daily
add amount.lag over (order by day) as previous
add amount - previous as change
```

The first day has no previous row, so `previous` is null. `change` is null too, because a calculation with null returns null, as you saw in [Chapter 4](./every-value-has-a-type.md).

## `row_number` Finds the Top Rows of Each Group

Which sale is the largest one in each shop? `row_number` numbers the rows of each shop in the order you give. It doesn't use the value of a column, so nothing comes before it, and its own parentheses are empty:

```wvlet run
val sales(shop, item, amount) = [
  ['east', 'pen', 10],
  ['east', 'ink', 30],
  ['west', 'pen', 20],
  ['west', 'pad', 5],
  ['west', 'ink', 15],
]

from sales
add row_number() over (
  partition by shop
  order by amount desc
) as position
```

The largest sale of each shop has the number 1. Two sales with the same amount would still get different numbers, in either order. Keep those rows with a `where` on the next line:

```wvlet run
val sales(shop, item, amount) = [
  ['east', 'pen', 10],
  ['east', 'ink', 30],
  ['west', 'pen', 20],
  ['west', 'pad', 5],
  ['west', 'ink', 15],
]

from sales
add row_number() over (
  partition by shop
  order by amount desc
) as position
where position = 1
```

To get the two largest sales of each shop, change the condition to `position <= 2`.

You can't call a window function in a `where`. This query fails:

```wvlet
val daily(day, amount) = [
  [1, 10],
  [2, 30],
  [3, 20],
  [4, 40],
]

from daily
where amount.sum over (order by day) > 30
```

```bash
Window functions are not supported here
```

Compute the window function in an `add` line, and filter on its column in the line below. The window then has all the rows of the table above the `add`, and the `where` removes rows afterward.

## A `where` Above the Window Changes the Window

A window contains rows of the table that the line above returns. If a `where` removes a row, the row isn't in any window below it. This query removes day 1 first:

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

## `rows` Limits the Window to Nearby Rows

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

## Summary

A window function computes a value for each row from a set of rows, and the result keeps every row:

- `over (partition by ...)` puts the rows with the same key in the window.
- `over (order by ...)` puts the rows up to the current one in the window. `rows` limits it to nearby rows.
- `lag` and `lead` return a value from the previous or the next row.
- To keep the top rows of each group, compute `row_number` in an `add` line and filter on the next line.
- A window contains only rows that the line above returns.

[Window Functions](../syntax/window.md) lists the other ways to choose the rows, and the [Standard Library](../syntax/stdlib.md#window) lists the functions.

Each query in this chapter read one table. In [Chapter 7](./joins-pair-rows.md), you combine the rows of two tables.
