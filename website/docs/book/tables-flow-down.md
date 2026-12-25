---
description: "The mental model behind every Wvlet query: a table flows down through the lines, and each line takes the table from the line above and returns a new one."
sidebar_label: 3. Tables Flow Down
title: Tables Flow Down
---

# Tables Flow Down

What does a line of a query see? In [Chapter 2](./first-question.md), `add` could use `revenue`, which is in no table of the database, but `where` couldn't use `c_mktsegment` one line too early. Both follow from one model: *a table flows down the query. Each line takes the table from the line above and returns a new table.*

By the end of this chapter, you will be able to read a query you have never seen and say which columns and rows it returns.

## A Table You Can See

The model is easier to follow on a table small enough to fit in your head. Let's write one into the query:

```wvlet run
val items(name, price, qty) = [
  ['pen', 2, 10],
  ['ink', 8, 3],
  ['pad', 5, 4],
  ['cup', 9, 1],
]

from items
```

The first part, from `val` to the closing `]`, gives the name `items` to a table with three columns and four rows. Think of it as the stock list of a small shop. Every example in this chapter starts with this table.

To follow along outside this page, save an example in a `.wv` file and run it with `wvlet run -f`. The shell doesn't keep a `val` table for the next query you type, so a file is the better place for these.

## Following a Table Down the Query

This query adds a column, keeps some rows, and drops a column:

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

You see only the last table, but the query made four of them, one per line.

`from items` returns the table as we wrote it:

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

`where total >= 20` returns the same columns, with one row fewer:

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

A word such as `add`, `where`, or `exclude` that turns one table into another is called an *operator*. An operator never changes the table it takes. After this query, `items` still has four rows and a `qty` column. The next query that reads `items` sees all of them.

Because every line returns a complete table, you can cut a query off after any line, and what remains is a query that runs. That's why you could check each step in Chapter 2.

## A Line Sees Only the Line Above

Here is the part of the model that explains most errors. An operator knows nothing about the lines further up. It works with the table it was handed.

`add` in Chapter 2 could use `revenue` because the `agg` line above it had just created that column. It made no difference that `revenue` isn't stored anywhere.

`join` is the one operator from Chapter 2 that works with two tables: the one it was handed, and the one you name after `join`. It returns a table with the columns of both. That's why `c_mktsegment` was there for the lines below the `join`, and missing for the lines above it.

Just as a line can bring a column in, it can take one away. This query fails:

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

It's natural to object that `items` has a `qty` column. It does, but `where` was not handed `items`. It was handed the table that `select` returned, and that table has two columns. The error message lists exactly those two: *available* means the columns of the table from the line above.

When you see this error, check the spelling first, as in Chapter 1. If the name is right, look at the line above and ask which columns it returns. Here, we can fix the query by filtering while `qty` is still there:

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

Now a harder one. Can one `add` line use a column that the same line creates?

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

The model says no. Both expressions belong to one line, so both see the table from `from items`, where `total` doesn't exist yet. Wvlet agrees:

```bash
Column not found: total (available: name, price, qty)
```

Give the second column a line of its own, and it sees the first:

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

## The Order of Lines Matters

If each line works on the table from the line above, then swapping two lines can change the result. These two queries have the same lines in a different order. The first one filters before it takes the top two:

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

The second one takes the top two before it filters:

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

The first query returns `ink` and `pad`. It removes `cup` first, and then takes the two most expensive items of the rest.

The second query returns only `ink`. It takes the two most expensive items, `cup` and `ink`, and then removes `cup` because there is only one left. `where` can't bring `pad` back, because `pad` isn't in the table it was handed.

Each query answers its own question. The first is "of the items with more than two in stock, which two are the most expensive?" The second is "of the two most expensive items, which have more than two in stock?" When you write a query, say the question out loud in the order of its lines, and check that it's the question you meant.

You are also free to use an operator as often as you need, and at any place. In Chapter 2, one query had a `where` above the `join` and another below it. The word was the same, and its position decided which table it filtered.

## Changing Some Columns and Keeping the Rest

What happens to the columns that a line doesn't mention? Often, they flow through unchanged. Operators like these name only the columns they change:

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
- `rename` changes a column's name. The lines below see only the new name.
- `exclude` removes columns.
- `shift` moves columns to the left end.

`price` isn't mentioned after the `add` line, and it's still in the result.

`where`, `order by`, and `limit` don't change the columns either. They only choose or sort rows.

Other operators return a table with a new set of columns, and everything else is gone for the lines below:

- `select` returns only the columns you list, in the order you list them. Use it when you want to say exactly what the result looks like, which is often on the last line. A query doesn't need a `select` at all.
- `group by` and `agg` together return the columns you group by and the ones that `agg` creates. `group by` hands the groups to `agg` with their rows still inside, which is how `agg` could add up `o_totalprice` in Chapter 2. Below the `agg`, only `c_mktsegment`, `orders`, and `revenue` were left.
- `count` and `describe` return a table *about* the table they were handed.

## Predicting a Query

Let's put the model to work. This query reads the same `items` table. Start from the top, and after each line, say which columns the table has and how many rows:

```wvlet
from items
where price > 2
add price * qty as total
order by total desc
select name, total
limit 1
```

If you followed the tables down, you had these answers:

| After the line | Columns | Rows |
| --- | --- | --- |
| `from items` | `name`, `price`, `qty` | 4 |
| `where price > 2` | `name`, `price`, `qty` | 3 |
| `add price * qty as total` | `name`, `price`, `qty`, `total` | 3 |
| `order by total desc` | `name`, `price`, `qty`, `total` | 3 |
| `select name, total` | `name`, `total` | 3 |
| `limit 1` | `name`, `total` | 1 |

Now run it. The result is `ink`, with a total of 24:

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

If your answer was different, find the first line where your table and this one disagree. `describe` shows you the columns at any line, and `count` shows you the number of rows.

## What the Engine Really Does

You may wonder whether Wvlet builds a whole table for every line. For a large table, that would be slow, and it isn't what happens. The engine reads your query, works out what the last table must contain, and takes the cheapest way to get there. For example, if the result needs only two columns of a wide table, the engine doesn't read the others from the file.

What the engine promises is the *result*: the rows and values are the ones you'd get by following the tables down one line at a time. So you can reason about a query line by line and leave the speed to the engine.

One thing is not promised. Unless a query has an `order by`, its rows can come back in any order. If you need the *first* five rows of something, sort before you `limit`.

## Summary

A table flows down the query, and each line takes the table from the line above and returns a new one:

- You can cut a query off after any line and run what remains.
- A line sees only the columns of the line above. When a column is "not found", look at what the previous line returns.
- Expressions on the same line can't see each other's new columns. Use two lines.
- Swapping two lines can change the question that the query answers.
- `add`, `rename`, `exclude`, and `shift` keep the columns you don't mention. `select`, and `group by` with `agg`, return only the columns they name.

You can look up any other operator with this model in hand. [Rows and Columns](../syntax/rows-and-columns.md) covers the ones from this chapter in full, and for each one you need to ask only two questions: what does it take from the line above, and which table does it return?
