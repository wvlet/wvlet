---
description: "A line of a Wvlet query can use only the columns of the table above it. Learn to read and fix \"Column not found\" errors."
sidebar_label: "3.2 Which Columns a Line Can Use"
title: "Which Columns a Line Can Use"
---

# Which Columns a Line Can Use

A line can use only the columns of the table above. An operator works on the table that the line above returns. It has no access to the tables of earlier lines.

In Chapter 2, `add` could use `revenue` because the `agg` line above it created that column. A column doesn't have to be in the database.

`join` takes two tables, the one from the line above and the one you name after `join`. It returns the columns of both. `c_mktsegment` is a column of `customer`, so the lines above the `join` can't use it. The `on` condition can use the columns of both tables.

A line can also remove a column. This query fails:

```wvlet
val items(name, price, qty) = [
  ['pen', 2, 10],
  ['ink', 8, 3],
  ['pad', 5, 4],
  ['cup', 9, 1],
]

from items
select name, price
where qty > 2
```

```bash
Column not found: qty (available: name, price)
```

`items` has a `qty` column, but `where` doesn't read `items`. It takes the table that `select` returns, and that table has only `name` and `price`. The message lists those two columns after `available`.

When you get this error, check the spelling of the column first. If the name is right, check which columns the line above returns. To fix this query, put the `where` line above the `select` line:

```wvlet run
val items(name, price, qty) = [
  ['pen', 2, 10],
  ['ink', 8, 3],
  ['pad', 5, 4],
  ['cup', 9, 1],
]

from items
where qty > 2
select name, price
```

The rule also explains why one `add` can't use a column that it creates itself. This query fails too:

```wvlet
val items(name, price, qty) = [
  ['pen', 2, 10],
  ['ink', 8, 3],
  ['pad', 5, 4],
  ['cup', 9, 1],
]

from items
add price * qty as total, total * 2 as double_total
```

Both expressions are in the same `add`, so both use the table from `from items`. That table has no `total` column:

```bash
Column not found: total (available: name, price, qty)
```

Put the second column on its own line. The second `add` takes the table that the first one returns, and that table has `total`:

```wvlet run
val items(name, price, qty) = [
  ['pen', 2, 10],
  ['ink', 8, 3],
  ['pad', 5, 4],
  ['cup', 9, 1],
]

from items
add price * qty as total
add total * 2 as double_total
```
