---
description: "Learn where the type of a Wvlet value comes from, which functions a type has, and how to convert a value."
sidebar_label: "4.3 Data Types"
title: "Data Types"
---

# Data Types

The way you write a value sets its type. A value that you write in a query is a *literal*. This query has five of them. A `select` without a `from` returns a table with one row, and `describe` shows the type of each column:

```wvlet run
select
  'pen' as name,
  8 as price,
  2.5 as weight,
  true as in_stock,
  '2025-01-31':date as arrived
describe
```

- Quotes make a `string`. Single and double quotes mean the same.
- Digits make an `int`, which is a whole number like the `long` of [Chapter 1](../getting-started/hello-wvlet.md) but with a smaller range. With a decimal point, they make a `decimal`.
- `true` and `false` are `boolean` values. A condition such as `qty > 2` returns a `boolean` too.
- To write a `date`, put `:date` after a string.

The next examples use a table of three people. `null` marks a missing value, and [Null Values](./null-values.md) explains it.

A word without quotes is a column name. This query fails, because `Ann` has no quotes:

```wvlet
val people(name, city, age) = [
  ['Ann', 'Oslo', 31],
  ['Bob', null, 28],
  ['Cy', 'Rome', null],
]

from people
where name = Ann
```

```bash
Column not found: Ann (available: name, city, age)
```

The fix is `where name = 'Ann'`.

## Functions of a Type

A function belongs to a type. You call a function with a dot after the value, as you did with `o_orderdate.year` in [Chapter 2](../first-question/index.md). The type of the value decides which functions you can call. `name` is a `string`, so it has string functions:

```wvlet run
val people(name, city, age) = [
  ['Ann', 'Oslo', 31],
  ['Bob', null, 28],
  ['Cy', 'Rome', null],
]

from people
select
  name,
  name.length as len,
  name.upper as upper_name,
  name.lower.substring(1, 2) as prefix
```

A function returns a value, and that value has a type too, so you can call another function on it. `name.lower.substring(1, 2)` first changes the name to lower case, and then takes two characters from position 1, which is the first one.

`age` is an `int`, and `upper` is not a function of `int`. This query fails:

```wvlet
val people(name, city, age) = [
  ['Ann', 'Oslo', 31],
  ['Bob', null, 28],
  ['Cy', 'Rome', null],
]

from people
add age.upper as upper_age
```

```bash
Unknown field or function 'upper' for a value of type int. If it is a function, check its name, arguments, and the type of the value
```

The message names the type of the value. When you see it, use `describe` to check the type of the column, and look for the function in the [Standard Library](../../syntax/stdlib.md), which shows the types that each function works on.

## Type Conversion

Data often has the wrong type. A date in a text file, for example, can arrive as a `string`, and a `string` has no `year` function. Write `::` and a type after the value to convert it:

```wvlet run
val deliveries(item, arrived) = [
  ['pen', '2025-01-31'],
  ['ink', '2024-12-05'],
]

from deliveries
add arrived::date as arrived_date
add arrived_date.year as arrived_year
```

`arrived_date` has the type `date`, so the next line can call `year` on it. A single colon, as in `'2025-01-31':date`, works only on a string that you write in the query. To convert a column, use `::`.

The second `add` is a separate line because of the rule in [Chapter 3](../table-flow/available-columns.md). A line can't use a column that it creates itself.

Not every value can be converted. `'abc'::int` fails with this error when the query runs. The message names `long`, the larger type for whole numbers:

```bash
Could not convert 'abc' to long
```

The query stops at the first value that it can't convert, so you find out about the wrong value. To get a null for such a value instead, use `try_cast('abc' as int)`. This function has its own form, with `as` and the type in the parentheses.
