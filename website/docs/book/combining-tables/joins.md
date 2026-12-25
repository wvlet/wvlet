---
description: "A join returns one row for each pair of rows that matches its condition. Avoid counting a repeated row twice."
sidebar_label: "7.1 Joins"
title: "Joins"
---

# Joins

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

## Repeated Rows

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

## Columns with the Same Name

If both tables have a column with the same name, write the table name before the column. This query fails, because `name` could be the name of the person or the name of the item:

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
