---
description: "Null means that a value is unknown. Learn how it affects calculations, conditions, and where, and how to replace it."
sidebar_label: "4.3 Null Values"
title: "Null Values"
---

# Null Values

*Null* marks a missing value. The table `people` from the previous section has two of them. Bob's city is null, and so is Cy's age. Null doesn't mean zero or an empty string. It means that the value is unknown.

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

## Replacing a Null

You decide what replaces a null. If a missing value has a sensible replacement, put it in with `or_else`. This function returns the value, or its argument if the value is null. For other choices, use `if`, which returns one of two values:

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

- `add`, `rename`, `exclude`, and `shift` keep the columns you don't name. `select`, and `group by` with `agg`, return only the columns they name.
- Quotes make a string, and a word without quotes is a column name.
- You call a function with a dot, and the function must belong to the type of the value.
- `::` converts a value to another type. A value that can't be converted stops the query.
- Null means that the value is unknown. `age + 1` and `age > 30` return null if `age` is null, and `where` drops a row if its condition is null.
- `= null` tests whether a value is missing, and `or_else` replaces a missing value.

[Expressions and Types](../../syntax/expressions.md) lists the other expressions, including conditions such as `like`, `in`, and `between`.

So far, each expression has computed one value from one row. In [Chapter 5](../aggregation/index.md), an expression computes one value from many rows.
