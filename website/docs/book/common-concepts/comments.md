---
description: "Explain a Wvlet query with comments, and use them to turn off a line while you look for a mistake."
sidebar_label: "4.6 Comments"
title: "Comments"
---

# Comments

You wrote a comment in [Chapter 1](../getting-started/query-files.md). It starts with `--` and is for the people who read the query:

```wvlet run
val items(name, price) = [
  ['pen', 2],
  ['ink', 8],
  ['pad', 5],
]

-- The cheapest items of the shop
from items
where price < 8  -- ink has its own report
order by price
```

A comment can have its own line or follow the text of a line. The operators already say what a query does, so use comments for the reason. Someone who reads `where price < 8` can't tell why 8 is the limit.

Comments also help you to find a mistake. Put `--` before a line, and the query runs without it:

```wvlet run
val items(name, price) = [
  ['pen', 2],
  ['ink', 8],
  ['pad', 5],
]

from items
-- where price < 8
order by price
```

The result has all three items again. Every line takes a table and returns a table, so the query still works when you leave out a line below the `from`, unless a later line needs a column that the line adds.

## Summary

Every value has a type, and the type decides what you can do with the value:

- `where` keeps the rows for which its condition is true. `order by` sorts by the first column, and then by the next one.
- `add`, `rename`, `exclude`, and `shift` keep the columns you don't name. `select`, and `group by` with `agg`, return only the columns they name.
- Quotes make a string, and a word without quotes is a column name.
- You call a function with a dot, and the function must belong to the type of the value.
- `::` converts a value to another type. A value that can't be converted stops the query.
- Null means that the value is unknown. `age + 1` and `age > 30` return null if `age` is null, and `where` drops a row if its condition is null.
- `= null` tests whether a value is missing, and `or_else` replaces a missing value.
- `if` and `case` choose a value for each row.

[Expressions and Types](../../syntax/expressions.md) lists the other expressions and conditions.

So far, each expression has computed one value from one row. In [Chapter 5](../aggregation/index.md), an expression computes one value from many rows.
