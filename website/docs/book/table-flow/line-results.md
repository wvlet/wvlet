---
description: "Every line of a Wvlet query returns a complete table. Follow one query line by line."
sidebar_label: "3.1 What Each Line Returns"
title: "What Each Line Returns"
---

# What Each Line Returns

This chapter uses a table of four rows, so that you can check all of them after each line:

```wvlet run
val items(name, price, qty) = [
  ['pen', 2, 10],
  ['ink', 8, 3],
  ['pad', 5, 4],
  ['cup', 9, 1],
]

from items
```

The first part, from `val` to the closing `]`, creates a table with three columns and four rows and names it `items`. Each row is an item in a shop, with its price and the quantity in stock. The query starts at `from`.

To run these examples outside this page, save each one in a `.wv` file and use `wvlet run -f`. Don't type them in the shell, because the shell doesn't keep a `val` table for your next query.

## Running Part of a Query

You can stop a query after any line. This query adds a column, keeps some rows, and removes a column:

```wvlet run
val items(name, price, qty) = [
  ['pen', 2, 10],
  ['ink', 8, 3],
  ['pad', 5, 4],
  ['cup', 9, 1],
]

from items
add price * qty as total
where total >= 20
exclude qty
```

The result shows only the last table. The query has four lines, and each one returns a table.

The first line has no line above it, so `from items` reads the table `items` and returns it:

| name | price | qty |
| --- | --- | --- |
| pen | 2 | 10 |
| ink | 8 | 3 |
| pad | 5 | 4 |
| cup | 9 | 1 |

`add price * qty as total` takes that table and returns one with a fourth column:

| name | price | qty | total |
| --- | --- | --- | --- |
| pen | 2 | 10 | 20 |
| ink | 8 | 3 | 24 |
| pad | 5 | 4 | 20 |
| cup | 9 | 1 | 9 |

`where total >= 20` returns the same columns without the `cup` row, whose total is 9:

| name | price | qty | total |
| --- | --- | --- | --- |
| pen | 2 | 10 | 20 |
| ink | 8 | 3 | 24 |
| pad | 5 | 4 | 20 |

`exclude qty` returns the same rows, without `qty`:

| name | price | total |
| --- | --- | --- |
| pen | 2 | 20 |
| ink | 8 | 24 |
| pad | 5 | 20 |

`add`, `where`, and `exclude` are operators. An operator returns a new table and doesn't change the one it takes. After this query, `items` still has four rows and a `qty` column.

Every line returns a complete table, so you can remove lines from the end of a query and run the rest. You used this property to check each step in Chapter 2.
