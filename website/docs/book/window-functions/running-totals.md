---
description: "Put a group total or a running total on every row with over, and compare a row with the previous one with lag."
sidebar_label: "6.1 Running Totals"
title: "Running Totals"
---

# Running Totals

This section starts with the total of a whole group. It then adds up only the rows so far, and at the end it compares a row with the previous one.

## Totals of a Group

`over` computes a total without removing rows. This query uses the five sales from [Chapter 5](../aggregation/index.md):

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

## Totals So Far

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

## The Previous Row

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

The first day has no previous row, so `previous` is null. `change` is null too, because a calculation with null returns null, as you saw in [Chapter 4](../common-concepts/null-values.md).
