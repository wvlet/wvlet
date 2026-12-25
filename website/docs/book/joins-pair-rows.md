---
description: "Combine tables in Wvlet: join returns one row for each matching pair of rows, left join keeps the rows without a match, and concat returns the rows of both tables."
sidebar_label: 7. A Join Pairs Rows
title: A Join Pairs Rows
---

# A Join Pairs Rows

How many rows does a join return? In [Chapter 2](./first-question.md), you counted the rows before and after a `join`, because the number can change. This chapter explains when. *`join` returns one row for each pair of rows that matches its condition. `concat` returns the rows of both tables.*

## `join` Returns One Row for Each Matching Pair

This chapter uses three customers and four orders:

```wvlet run
val customers(id, name) = [
  [1, 'Ann'],
  [2, 'Bob'],
  [3, 'Cy'],
]

val orders(order_id, customer_id, amount) = [
  ['a', 1, 10],
  ['b', 1, 30],
  ['c', 2, 20],
  ['d', 9, 5],
]

from customers
join orders on id = customer_id
```

The condition after `on` compares the `id` of a customer with the `customer_id` of an order. Each pair for which the condition is true becomes one row, with the columns of both tables:

- Ann has two orders. Ann is in two pairs, so the result has two rows for Ann.
- Bob has one order, so the result has one row for Bob.
- Cy has no order. Cy is in no pair, so the result has no row for Cy.
- Order `d` belongs to customer 9, who isn't in the table. The result doesn't have this order either.

Two tables of three and four rows gave three rows. The numbers of rows of the two tables don't tell you how many rows a join returns. The matching pairs do.

## A Repeated Row Is Counted Twice

Ann has two rows after the join, and an aggregate function uses both. Suppose each customer has some points, and you add them up after the join:

```wvlet run
val customers(id, name, points) = [
  [1, 'Ann', 100],
  [2, 'Bob', 50],
]

val orders(order_id, customer_id) = [
  ['a', 1],
  ['b', 1],
  ['c', 2],
]

from customers
join orders on id = customer_id
agg points.sum as total_points
```

The customers have 150 points, but the result is 250, because Ann's 100 points are in two rows. The query runs without an error, so only the number tells you that something is wrong.

To avoid the mistake, ask what one row stands for. Below this join, one row is an order, so you can add up a column of the orders, such as an amount. To add up a column of the customers, use a query that reads `customers` without the join.

## `left join` Keeps the Rows Without a Match

To keep Cy in the result, use `left join`. It returns the same pairs, and also every row of the table above that has no match:

```wvlet run
val customers(id, name) = [
  [1, 'Ann'],
  [2, 'Bob'],
  [3, 'Cy'],
]

val orders(order_id, customer_id, amount) = [
  ['a', 1, 10],
  ['b', 1, 30],
  ['c', 2, 20],
  ['d', 9, 5],
]

from customers
left join orders on id = customer_id
```

Cy's row has null in every column of `orders`, because there is no order to take the values from. The table above the `left join` is the *left* table, and the table after it is the *right* table. Order `d` is still missing, because `left join` keeps rows without a match only from the left table.

The nulls tell you which rows had no match. This query returns the customers without an order:

```wvlet run
val customers(id, name) = [
  [1, 'Ann'],
  [2, 'Bob'],
  [3, 'Cy'],
]

val orders(order_id, customer_id, amount) = [
  ['a', 1, 10],
  ['b', 1, 30],
  ['c', 2, 20],
  ['d', 9, 5],
]

from customers
left join orders on id = customer_id
where order_id = null
select name
```

Two rules from earlier chapters matter after a `left join`. The first one is about `where`. If `amount` is null, `amount > 5` returns null, and `where` drops the row, as in [Chapter 4](./every-value-has-a-type.md). A `where amount > 5` below this join therefore removes Cy again.

The second rule is about counting. `_.count` counts rows, and `order_id.count` skips nulls, as in [Chapter 5](./groups-hold-rows.md):

```wvlet run
val customers(id, name) = [
  [1, 'Ann'],
  [2, 'Bob'],
  [3, 'Cy'],
]

val orders(order_id, customer_id, amount) = [
  ['a', 1, 10],
  ['b', 1, 30],
  ['c', 2, 20],
  ['d', 9, 5],
]

from customers
left join orders on id = customer_id
group by name
agg _.count as num_rows, order_id.count as num_orders
```

Cy has one row and zero orders. To count orders, count a column of the orders.

## A Table Name Tells Two Columns Apart

Both tables can have a column with the same name. This query fails, because `name` could be the name of the person or the name of the item:

```wvlet
val people(id, name) = [[1, 'Ann'], [2, 'Bob']]
val gifts(id, name) = [[1, 'pen'], [2, 'ink']]

from people
join gifts on people.id = gifts.id
select name
```

```bash
Ambiguous column reference: name. Qualify it: people.name or gifts.name
```

Write the name of the table and a dot before the column, as the message says. The condition after `on` already does this for `id`:

```wvlet run
val people(id, name) = [[1, 'Ann'], [2, 'Bob']]
val gifts(id, name) = [[1, 'pen'], [2, 'ink']]

from people
join gifts on people.id = gifts.id
select people.name as person, gifts.name as gift
```

## `concat` Returns the Rows of Both Tables

A join adds columns. When two tables have the same columns and different rows, such as the sales of two months, use `concat` to put all the rows into one table. The query in braces returns the rows to add:

```wvlet run
val january(item, amount) = [['pen', 10], ['ink', 30]]
val february(item, amount) = [['pen', 25]]

from january
add 'jan' as month
concat {
  from february
  add 'feb' as month
}
```

The result has two rows from January and one from February. `concat` doesn't compare the rows, so nothing is matched and nothing is lost. The `add` lines record which table each row came from. Without them, the result can't tell you.

`concat` matches the columns by position, and it ignores their names. If the second table has its columns in another order, the values end up in the wrong columns, and the query still runs:

```wvlet run
val january(item, amount) = [['pen', 10], ['ink', 30]]
val february(amount, item) = [[25, 'pen']]

from january
concat {
  from february
}
```

The row from February has `25` as its item and `pen` as its amount. To prevent this mistake, end the query in the braces with a `select` that lists the columns in the right order.

## Summary

`join` returns one row for each pair of rows that matches its condition. `concat` returns the rows of both tables:

- A row with two matches appears twice, and a row with no match is left out.
- Before you add up a column after a join, check what one row of the table stands for.
- `left join` also keeps the rows of the table above that have no match, with null in the other table's columns.
- If both tables have a column with the same name, write the table name before it.
- `concat` matches columns by position.

[Combining Tables](../syntax/joins.md) covers the other joins, and `intersect` and `except`, which compare the rows of two tables.

In this chapter, each column held one value in each row. In [Chapter 8](./values-in-values.md), one row holds a list of values in a column.
