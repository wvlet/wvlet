---
description: "Turn nested JSON orders into one row for each order line, and test the rows."
sidebar_label: "18.2 Reading the Order Lines"
title: "Reading the Order Lines"
---

# Reading the Order Lines

The price depends on the item, so the first model returns a row for each item of an order. It uses `unnest` from [Chapter 8](../arrays-and-structs/arrays-and-unnest.md), and a `left join` from [Chapter 7](../combining-tables/left-joins.md):

```wvlet title="models.wv"
model order_lines with { materialized: 'incremental' } = {
  from 'raw/orders.jsonl' as o
  cross join unnest(lines) as t(line)
  left join 'raw/products.csv' as p on line.item = p.item
  select
    o.order_id,
    o.ordered_on::date as ordered_on,
    line.item as item,
    line.qty as qty,
    line.qty * p.price as revenue
}
```

The setting `materialized` matters only for a build, which you run in [Building the Tables](./building-tables.md). Until then, each read of the model runs its query.

The `left join` keeps an order line when its item isn't in the price list. Its `revenue` is then null, because a calculation with null returns null.

## Testing the Lines

You learned in [Chapter 13](../sales-report/index.md) that a join can lose rows without an error. Test for the two mistakes that are likely here, which are a wrong number of rows and an item without a price:

```wvlet title="lines_test.wv"
from order_lines
test _.size should be 5

from order_lines
where revenue = null
test _.size should be 0
```

```bash
wvlet run -f lines_test.wv
```

```bash
[ok]: 5 was equal to 5 (lines_test.wv:2:13)
[ok]: 0 was equal to 0 (lines_test.wv:6:13)
```

The second test is important later. When the shop sells a new item, someone has to add its price, and this test tells you so.
