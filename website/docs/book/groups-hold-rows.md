---
description: "How group by and agg work in Wvlet: group by returns one row for each value of the key, with the rows of its group, and agg computes one value from those rows."
sidebar_label: 5. A Group Holds Its Rows
title: A Group Holds Its Rows
---

# A Group Holds Its Rows

How does a query turn many rows into one number? In [Chapter 2](./first-question.md), two lines turned 2,312 orders into five rows, one for each market segment. The rule behind them has two parts. *`group by` returns one row for each value of a column, and that row holds all the rows of its group. `agg` computes values from the rows of each group.*

## `group by` Returns One Row for Each Value of the Key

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

## `agg` Computes Values from the Rows of a Group

To compute values from each group, replace the `select` line with `agg`:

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

In [Chapter 4](./every-value-has-a-type.md), `name.length` computed one value for each row, because `name` was one value. After a `group by`, `amount` stands for all the amounts of the group, so `amount.sum` returns one value for each group.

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

To add a total to each row, use a window function, which [Chapter 6](./windows-keep-rows.md) explains.

## The Rows Are Gone After `agg`

The table that `agg` returns has the key and the new columns. It doesn't have the rows of the group anymore. This query tries to filter the sales too late:

```wvlet
val sales(shop, item, amount) = [
  ['east', 'pen', 10],
  ['east', 'ink', 30],
  ['west', 'pen', 20],
  ['west', 'pad', 5],
  ['west', 'ink', 15],
]

from sales
group by shop
agg amount.sum as total
where amount >= 10
```

```bash
Column not found: amount (available: shop, total)
```

The error follows from the rule in [Chapter 3](./each-line-returns-a-table.md). A line can use only the columns that the line above returns. A `where` therefore does a different job in each position:

- Above the `group by`, it filters the sales, and `agg` computes values from the sales that are left.
- Below the `agg`, it filters the groups by their new columns.

This query uses both. It ignores sales below 10, and then keeps the shops with a total above 35:

```wvlet run
val sales(shop, item, amount) = [
  ['east', 'pen', 10],
  ['east', 'ink', 30],
  ['west', 'pen', 20],
  ['west', 'pad', 5],
  ['west', 'ink', 15],
]

from sales
where amount >= 10
group by shop
agg amount.sum as total
where total > 35
```

With all five sales, each shop has a total of 40. The first `where` removes the `pad` sale, so the total of `west` is 35, and the second `where` removes `west`.

## Two Keys Make a Group for Each Combination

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

## Without a `group by`, the Whole Table Is One Group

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

## `sum`, `avg`, and `count` Skip Nulls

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

## Summary

`group by` returns one row for each value of the key, and that row holds the rows of its group. `agg` computes values from those rows:

- `_` stands for the rows of a group, and `_.count` counts them.
- An aggregate function such as `sum` takes many values and returns one.
- After `agg`, only the keys and the new columns are left. Filter rows above the `group by`, and filter groups below the `agg`.
- Two keys make one group for each combination that is in the data.
- `sum`, `avg`, `max`, and `count` skip nulls.

[Grouping and Aggregation](../syntax/aggregation.md) covers more ways to use a group, and `pivot`, which turns the values of a column into columns.

`agg` returns fewer rows than it takes. In [Chapter 6](./windows-keep-rows.md), you compute the same totals and keep every row.
