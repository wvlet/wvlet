---
description: "Fix missing, repeated, and wrongly typed values in one Wvlet model, and test it."
sidebar_label: "13.2 Cleaning the Orders"
title: "Cleaning the Orders"
---

# Cleaning the Orders

Fix the three problems in one place, so that no other query has to deal with them:

```wvlet title="orders.wv"
model clean_orders = {
  from 'data/orders.csv'
  where amount != null
  dedup
  select
    order_id,
    customer_id,
    ordered_on::date as ordered_on,
    amount
}
```

The `where` line removes order `a4`, so the report doesn't count an order without an amount. `dedup` is new. If several rows are equal in every column, it keeps one of them. The [Rows and Columns](../../syntax/rows-and-columns.md#remove-duplicate-rows-with-dedup) page describes it. The `select` converts `ordered_on` with `::`, as in [Chapter 4](../common-concepts/data-types.md).

Write down what you expect in a test file. Five orders should be left, and no ID should appear twice:

```wvlet title="orders_test.wv"
from clean_orders
test _.size should be 5

from clean_orders
group by order_id
agg _.count as num_rows
where num_rows > 1
test _.size should be 0
```

```bash
wvlet run -f orders_test.wv
```

Wvlet prints the table at each test. Both tests pass:

```bash
[ok]: 5 was equal to 5 (orders_test.wv:2:13)
[ok]: 0 was equal to 0 (orders_test.wv:8:13)
```
