---
description: "Each line of a Wvlet query takes the table from the line above and returns a new table. Use this rule to predict a query's columns and rows before you run it."
sidebar_label: 3. Each Line Returns a Table
title: Each Line Returns a Table
---

# Each Line Returns a Table

Which columns can a line of a query use? In [Chapter 2](./first-question.md), `add` could use `revenue`, which is in no table of the database. `where` couldn't use `c_mktsegment` above the `join`. One rule explains both. *Each line takes the table from the line above and returns a new table.*

With this rule, you can work out the columns and rows of a query before you run it.

## A Four-Row Table Lets You Check Every Step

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

## You Can Stop a Query After Any Line

This query adds a column, keeps some rows, and removes a column:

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

## A Line Can Use Only the Columns of the Table Above

An operator works on the table that the line above returns. It has no access to the tables of earlier lines.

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

## Swapping Two Lines Can Change the Result

Each line works on the table from the line above, so the order of the lines matters. The next two queries have the same lines in a different order. The first one filters the rows and then keeps two:

```wvlet run
val items(name, price, qty) = [
  ['pen', 2, 10],
  ['ink', 8, 3],
  ['pad', 5, 4],
  ['cup', 9, 1],
]

from items
where qty > 2
order by price desc
limit 2
```

The second one keeps two rows and then filters them:

```wvlet run
val items(name, price, qty) = [
  ['pen', 2, 10],
  ['ink', 8, 3],
  ['pad', 5, 4],
  ['cup', 9, 1],
]

from items
order by price desc
limit 2
where qty > 2
```

The first query returns `ink` and `pad`. `where` removes `cup`, and `limit` keeps the two most expensive of the other three items.

The second query returns only `ink`. `limit` keeps `cup` and `ink`, and `where` removes `cup`, because its `qty` is 1. `pad` is missing, because `limit` had already removed it.

The queries answer different questions. The first finds the two most expensive items among those with more than two in stock. The second takes the two most expensive items and keeps those with more than two in stock. To check your own query, say what each line does, in order, and compare that description with your question.

An operator can appear more than once and in any position. In Chapter 2, one query had a `where` above the `join` and another below it. The first one filtered orders by date, and the second one filtered them by the customer's segment. Each `where` filters the table that the line above it returns.

## Some Operators Keep the Columns You Don't Name

`add`, `rename`, `exclude`, and `shift` keep every column that you don't name:

```wvlet run
val items(name, price, qty) = [
  ['pen', 2, 10],
  ['ink', 8, 3],
  ['pad', 5, 4],
  ['cup', 9, 1],
]

from items
add price * qty as total
rename name as item
exclude qty
shift total
```

- `add` appends a column on the right.
- `rename` changes a column's name. The lines below can use only the new name.
- `exclude` removes columns.
- `shift` moves columns to the left end.

No line after `add` names `price`, and `price` is still in the result. You write only the change. If someone adds a column to the table later, that column stays in the result too.

`where`, `order by`, and `limit` also keep every column. They filter or sort the rows.

Other operators return a new set of columns, and the lines below can't use the old ones:

- `select` returns only the columns you list, in that order. Use it to choose the columns of the result, often on the last line. A query doesn't need a `select`.
- `group by` with `agg` returns the columns you group by and the columns that `agg` creates. Read the two lines as one step. `agg` can use the rows of each group, so it could add up `o_totalprice` in Chapter 2. The lines below `agg` can use only `c_mktsegment`, `orders`, and `revenue`.
- `count` returns the number of rows, and `describe` returns the names and types of the columns.

## You Can Predict a Result Line by Line

This query reads the same `items` table. For each line, write down the columns and the number of rows that it returns:

```wvlet
from items
where price > 2
add price * qty as total
order by total desc
select name, total
limit 1
```

Compare your answers with this table:

| After the line | Columns | Rows |
| --- | --- | --- |
| `from items` | `name`, `price`, `qty` | 4 |
| `where price > 2` | `name`, `price`, `qty` | 3 |
| `add price * qty as total` | `name`, `price`, `qty`, `total` | 3 |
| `order by total desc` | `name`, `price`, `qty`, `total` | 3 |
| `select name, total` | `name`, `total` | 3 |
| `limit 1` | `name`, `total` | 1 |

The result is `ink` with a total of 24. Run the query to check:

```wvlet run
val items(name, price, qty) = [
  ['pen', 2, 10],
  ['ink', 8, 3],
  ['pad', 5, 4],
  ['cup', 9, 1],
]

from items
where price > 2
add price * qty as total
order by total desc
select name, total
limit 1
```

If one of your answers was different, find the first line where it differs and remove the lines below it. Then end the query with `describe` to see the columns, or with `count` to see the number of rows.

## The Engine Skips Data That the Result Doesn't Need

The engine doesn't build a whole table for every line, because that would be slow for a large table. It works out which rows and columns the last line needs, and skips the others where it can. For example, a Parquet file stores each column separately. If a query uses two columns of a Parquet file, the engine reads only those two.

The result has the same rows as if the engine had built every table. You can work out what a query returns without knowing how the engine runs it.

The rule doesn't cover the order of the rows. Without an `order by`, the engine can return them in any order, and a `limit` can keep different rows each time. To get the five largest values, put `order by` with `desc` before `limit 5`.

## Summary

Each line takes the table from the line above and returns a new table:

- You can remove lines from the end of a query and run the rest.
- A line can use only the columns that the line above returns. If a column is not found, check its spelling and then the line above.
- Expressions on the same line can't use each other's new columns. Put them on two lines.
- Swapping two lines can change the result.
- `add`, `rename`, `exclude`, and `shift` keep the columns you don't name. `select`, and `group by` with `agg`, return only the columns they name.

[Rows and Columns](../syntax/rows-and-columns.md) covers `add`, `where`, `select`, and the other operators that change rows or columns. When you read about a new operator, check which table it takes and which table it returns.

The lines in this chapter used expressions such as `qty > 2` and `price * qty`. [Chapter 4](./every-value-has-a-type.md) explains what you can write in them.
