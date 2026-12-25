---
description: "Expressions in Wvlet: every value has a type, the type decides which functions you can call on the value, and null marks a value that is unknown."
sidebar_label: 4. Every Value Has a Type
title: Every Value Has a Type
---

# Every Value Has a Type

What can you write after `where` or `add`? Chapters 2 and 3 used conditions such as `qty > 2` and calculations such as `price * qty`. Both are *expressions*. In a `where` or an `add`, an expression computes one value for each row. One rule tells you which expressions work. *Every value has a type, and the type decides what you can do with the value.*

A value can also be missing. The second half of this chapter explains what an expression returns in that case.

## The Way You Write a Value Sets Its Type

A value that you write in a query is a *literal*. This query has five of them. A `select` without a `from` returns a table with one row, and `describe` shows the type of each column:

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
- Digits make an `int`, which is a whole number like the `long` of [Chapter 1](./getting-started.md) but with a smaller range. With a decimal point, they make a `decimal`.
- `true` and `false` are `boolean` values. A condition such as `qty > 2` returns a `boolean` too.
- To write a `date`, put `:date` after a string.

The next examples use a table of three people. `null` marks a missing value, and the second half of this chapter explains it.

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

## A Function Belongs to a Type

You call a function with a dot after the value, as you did with `o_orderdate.year` in [Chapter 2](./first-question.md). The type of the value decides which functions you can call. `name` is a `string`, so it has string functions:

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

The message names the type of the value. When you see it, use `describe` to check the type of the column, and look for the function in the [Standard Library](../syntax/stdlib.md), which shows the types that each function works on.

## `::` Converts a Value to Another Type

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

The second `add` is a separate line because of the rule in [Chapter 3](./each-line-returns-a-table.md). A line can't use a column that it creates itself.

Not every value can be converted. `'abc'::int` fails with this error when the query runs. The message names `long`, the larger type for whole numbers:

```bash
Could not convert 'abc' to long
```

The query stops at the first value that it can't convert, so you find out about the wrong value. To get a null for such a value instead, use `try_cast('abc' as int)`.

## Null Means the Value Is Unknown

*Null* marks a missing value. The table `people` has two of them. Bob's city is null, and so is Cy's age. Null doesn't mean zero or an empty string. It means that the value is unknown.

A calculation with null returns null, because its result is unknown too. Cy's age next year is null:

```wvlet run
val people(name, city, age) = [
  ['Ann', 'Oslo', 31],
  ['Bob', null, 28],
  ['Cy', 'Rome', null],
]

from people
add age + 1 as next_age
```

A comparison such as `age > 30` follows the same rule, and `where` keeps a row only if its condition is true. This query returns Ann:

```wvlet run
val people(name, city, age) = [
  ['Ann', 'Oslo', 31],
  ['Bob', null, 28],
  ['Cy', 'Rome', null],
]

from people
where age > 30
```

Which rows does `where age <= 30` return? You might expect the other two rows. It returns only Bob:

```wvlet run
val people(name, city, age) = [
  ['Ann', 'Oslo', 31],
  ['Bob', null, 28],
  ['Cy', 'Rome', null],
]

from people
where age <= 30
```

Cy is in neither result. Whether an unknown age is above 30 is unknown, and so is whether it is 30 or below. Two opposite conditions can therefore miss some of your rows. If the row counts of two such queries don't add up to the size of the table, look for nulls.

To find the nulls, compare the column with `null`. The condition `a or b` is true if at least one of the two is true:

```wvlet run
val people(name, city, age) = [
  ['Ann', 'Oslo', 31],
  ['Bob', null, 28],
  ['Cy', 'Rome', null],
]

from people
where city = null or age = null
```

The query returns Bob and Cy. `= null` and `!= null` are exceptions to the rule about comparisons. They test whether a value is missing, so they always return true or false.

## You Decide What Replaces a Null

If a missing value has a sensible replacement, put it in with `or_else`. This function returns the value, or its argument if the value is null. For other choices, use `if`, which returns one of two values:

```wvlet run
val people(name, city, age) = [
  ['Ann', 'Oslo', 31],
  ['Bob', null, 28],
  ['Cy', 'Rome', null],
]

from people
select
  name,
  city.or_else('unknown') as city,
  if age >= 30 then 'yes' else 'no' as at_least_30
```

Look at Cy's row. The `if` returns `'no'`, although nobody knows Cy's age. An `if` takes the `else` value unless the condition is true, so test for null first when the difference matters:

```wvlet run
val people(name, city, age) = [
  ['Ann', 'Oslo', 31],
  ['Bob', null, 28],
  ['Cy', 'Rome', null],
]

from people
select
  name,
  if age = null then 'unknown'
  else if age >= 30 then 'yes'
  else 'no'
  as at_least_30
```

`+` is another exception when one side is a string. It joins the two sides into one string and reads null as an empty string, so `'Age: ' + age` returns `Age: ` for Cy.

## Summary

Every value has a type, and the type decides what you can do with the value:

- Quotes make a string, and a word without quotes is a column name.
- You call a function with a dot, and the function must belong to the type of the value.
- `::` converts a value to another type. A value that can't be converted stops the query.
- Null means that the value is unknown. `age + 1` and `age > 30` return null if `age` is null, and `where` drops a row if its condition is null.
- `= null` tests whether a value is missing, and `or_else` replaces a missing value.

[Expressions and Types](../syntax/expressions.md) lists the other expressions, including conditions such as `like`, `in`, and `between`.

So far, each expression has computed one value from one row. In [Chapter 5](./groups-hold-rows.md), an expression computes one value from many rows.
