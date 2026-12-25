---
description: "Group rows by one or more keys and compute counts, sums, and other values from each group."
sidebar_label: "5.1 group by and agg"
title: "group by and agg"
---

# `group by` and `agg`

Most examples in this chapter use five sales from two shops. This query groups them by shop:

```wvlet run
val sales(shop, item, amount) = [
  ['east', 'pen', 10],
  ['east', 'ink', 30],
  ['west', 'pen', 20],
  ['west', 'pad', 5],
  ['west', 'ink', 15],
]

from sales
group by shop
select shop, _ as sales_of_shop
```

The column after `group by` is the *key*. There are two different values of `shop`, so the result has two rows.

`_` stands for the rows of the group. The `select` line shows them in the column `sales_of_shop`. The row for `east` holds two sales, and the row for `west` holds three. No sale is lost, and each one is in exactly one group.

`group by` doesn't add or count anything. It only puts each row in a group.

## Aggregate Functions

`agg` computes values from the rows of each group. Replace the `select` line with `agg`:

```wvlet run
val sales(shop, item, amount) = [
  ['east', 'pen', 10],
  ['east', 'ink', 30],
  ['west', 'pen', 20],
  ['west', 'pad', 5],
  ['west', 'ink', 15],
]

from sales
group by shop
agg
  _.count as num_sales,
  amount.sum as total,
  amount.max as largest,
  item.max_by(amount) as best_item
```

`count`, `sum`, `max`, and `max_by` are *aggregate functions*. An aggregate function takes many values and returns one:

- `_.count` counts the rows of the group.
- `amount.sum` and `amount.max` use the `amount` values of the group. For `east`, those values are 10 and 30.
- `item.max_by(amount)` returns the `item` of the row that has the largest `amount`.

In [Chapter 4](../common-concepts/data-types.md), `name.length` computed one value for each row, because `name` was one value. After a `group by`, `amount` stands for all the amounts of the group, so `amount.sum` returns one value for each group.

`add` works on one row at a time, so it can't use an aggregate function on the rows of a table. This query fails:

```wvlet
val sales(shop, item, amount) = [
  ['east', 'pen', 10],
  ['east', 'ink', 30],
]

from sales
add amount.sum as total
```

```bash
Aggregate function sum is not allowed here
```

To add a total to each row, use a window function, which [Chapter 6](../window-functions/index.md) explains.

## Several Keys

`group by` takes more than one key. It returns a row for each combination of values that is in the data. This example uses four other sales, and two of them have the same shop and item:

```wvlet run
val sales(shop, item, amount) = [
  ['east', 'pen', 10],
  ['east', 'pen', 25],
  ['east', 'ink', 30],
  ['west', 'pen', 20],
]

from sales
group by shop, item
agg _.count as num_sales, amount.sum as total
```

In this table, `west` sold no ink, so the result has no row for `west` and `ink`. A group exists only if it has at least one row.

A key can also be an expression. Name it with `as`:

```wvlet run
val sales(shop, item, amount) = [
  ['east', 'pen', 10],
  ['east', 'ink', 30],
  ['west', 'pen', 20],
  ['west', 'pad', 5],
  ['west', 'ink', 15],
]

from sales
group by amount >= 15 as large
agg _.count as num_sales
```

The expression is `true` for three sales and `false` for two, so the result has two rows.

## The Whole Table as One Group

`agg` also works without a `group by`. It then computes its values from all the rows of the table and returns one row:

```wvlet run
val sales(shop, item, amount) = [
  ['east', 'pen', 10],
  ['east', 'ink', 30],
  ['west', 'pen', 20],
  ['west', 'pad', 5],
  ['west', 'ink', 15],
]

from sales
agg _.count as num_sales, amount.sum as total
```

The `count` operator that you used in Chapter 2 is a short form of `agg _.count`.

## Nulls in Aggregate Functions

Chapter 4 said that a calculation with null returns null. Aggregate functions such as `sum`, `avg`, `max`, and `count` are different. They skip the nulls and use the other values:

```wvlet run
val people(name, city, age) = [
  ['Ann', 'Oslo', 31],
  ['Bob', null, 28],
  ['Cy', 'Rome', null],
]

from people
agg
  _.count as num_people,
  age.count as known_ages,
  age.avg as avg_age
```

`_.count` counts rows, so it returns 3. `age.count` counts the ages that are not null, so it returns 2. The average is 59 divided by 2, because Cy's age isn't part of it. When an average looks wrong, compare these two counts.
