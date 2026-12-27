---
description: "Swapping two lines of a Wvlet query can change its result. Predict the columns and rows of each line."
sidebar_label: "3.3 The Order of Lines"
title: "The Order of Lines"
---

# The Order of Lines

Swapping two lines can change the result. Each line works on the table from the line above, so the order of the lines matters. The next two queries have the same lines in a different order. The first one filters the rows and then keeps two:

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

## Predicting a Result

You can predict a result line by line. This query reads the same `items` table. For each line, write down the columns and the number of rows that it returns:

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

## How the Engine Runs the Lines

The engine skips data that the result doesn't need. It doesn't build a whole table for every line, because that would be slow for a large table. It works out which rows and columns the last line needs, and skips the others where it can. For example, a Parquet file stores each column separately. If a query uses two columns of a Parquet file, the engine reads only those two.

The result has the same rows as if the engine had built every table. You can work out what a query returns without knowing how the engine runs it.

The rule doesn't cover the order of the rows. Without an `order by`, the engine can return them in any order, and a `limit` can keep different rows each time. To get the five largest values, put `order by` with `desc` before `limit 5`.

## Summary

Each line takes the table from the line above and returns a new table:

- You can remove lines from the end of a query and run the rest.
- A line can use only the columns that the line above returns. If a column is not found, check its spelling and then the line above.
- Expressions on the same line can't use each other's new columns. Put them on two lines.
- Swapping two lines can change the result.

[Rows and Columns](../../syntax/rows-and-columns.md) covers `add`, `where`, `select`, and the other operators that change rows or columns. When you read about a new operator, check which table it takes and which table it returns.

The lines in this chapter used expressions such as `qty > 2` and `price * qty`. [Chapter 4](../common-concepts/index.md) explains what you can write in them.
