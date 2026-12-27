---
description: "Keep the rows without a match with left join, and find them with a null test."
sidebar_label: "7.2 Left Joins and Missing Rows"
title: "Left Joins and Missing Rows"
---

# Left Joins and Missing Rows

In the first query of the previous section, Cy had no order, so the `join` returned no row for Cy. To keep Cy in the result, use `left join`. It returns the same pairs as `join`, and also every row of the table above that has no match:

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

Two rules from earlier chapters matter after a `left join`. The first one is about `where`. If `amount` is null, `amount > 5` returns null, and `where` drops the row, as in [Chapter 4](../common-concepts/null-values.md). A `where amount > 5` below this join therefore removes Cy again.

The second rule is about counting. `_.count` counts rows, and `order_id.count` skips nulls, as in [Chapter 5](../aggregation/group-by-and-agg.md):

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
