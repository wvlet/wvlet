---
description: "Add up the orders of each day and compare each day with the previous one."
sidebar_label: "18.3 Comparing the Days"
title: "Comparing the Days"
---

# Comparing the Days

Add two models to `models.wv`, below the first one. `daily_sales` uses the groups of [Chapter 5](../aggregation/index.md), and `daily_report` uses the windows of [Chapter 6](../window-functions/index.md):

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

model daily_sales with { materialized: 'incremental' } = {
  from order_lines
  group by ordered_on
  agg
    order_id.count_distinct as num_orders,
    revenue.sum as revenue
}

model daily_report with { materialized: 'table' } = {
  from daily_sales
  add revenue.lag over (order by ordered_on) as previous
  add revenue - previous as change
}
```

An order with two items has two rows in `order_lines`. `_.count` would therefore count it twice. `count_distinct` is new, and it counts the different order IDs. [Grouping and Aggregation](../../syntax/aggregation.md#aggregate-functions) lists the other aggregate functions.

`daily_report` is a `table`, because its window covers all the days. A build computes such a model again when its data changes, even if it is `incremental`.

```bash
wvlet run "from daily_report order by ordered_on"
```

```bash
┌────────────┬────────────┬─────────┬──────────┬────────┐
│ ordered_on │ num_orders │ revenue │ previous │ change │
│    date    │    long    │  long   │   long   │  long  │
├────────────┼────────────┼─────────┼──────────┼────────┤
│ 2026-01-05 │          2 │      42 │          │        │
│ 2026-01-06 │          1 │      23 │       42 │    -19 │
├────────────┴────────────┴─────────┴──────────┴────────┤
│ 2 rows                                                │
└───────────────────────────────────────────────────────┘
```

`previous` is the revenue of the row before. If the shop sold nothing on a day, that day has no row, and `previous` comes from the last day with a sale.

Check one day by hand. On January 5, the shop sold 10 pens for 20, 4 pads for 12, and 2 inks for 10. The sum is 42.
