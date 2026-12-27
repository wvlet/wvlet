---
description: "Join orders to customers and add up the amounts of each city and month."
sidebar_label: "13.3 Adding Up Each City"
title: "Adding Up Each City"
---

# Adding Up Each City

The amounts are in one file and the cities are in the other, so the report needs a `join`. Split the work into two parts. The model `order_cities` returns one row for each order, with its city and month. The `def` named `city_totals` adds up those rows:

```wvlet title="report.wv"
model order_cities = {
  from clean_orders as o
  join 'data/customers.csv' as c on o.customer_id = c.customer_id
  select
    o.order_id,
    c.city,
    o.ordered_on.month as month,
    o.amount
}

def city_totals =
  group by city, month
  | agg _.count as num_orders, amount.sum as total

model city_report = {
  from order_cities
  apply city_totals
  order by month, total desc
}
```

`as o` and `as c` give the two tables short names for this query. Both have a column `customer_id`, so the condition needs the table names, as in [Chapter 7](../combining-tables/joins.md).

Read the report:

```bash
wvlet run "from city_report"
```

```bash
┌────────┬───────┬────────────┬───────┐
│  city  │ month │ num_orders │ total │
│ string │ long  │    long    │ long  │
├────────┼───────┼────────────┼───────┤
│ Oslo   │     1 │          1 │   120 │
│ Rome   │     1 │          1 │    80 │
│ Oslo   │     2 │          1 │   200 │
│ Rome   │     2 │          1 │    60 │
├────────┴───────┴────────────┴───────┤
│ 4 rows                              │
└─────────────────────────────────────┘
```

The `month` is a number from 1 to 12. All the orders here are from 2026. If your orders cover several years, add `o.ordered_on.year as year` to the `select`, and use `year` in the `group by` and the `order by` too.

The report looks right. Nothing in it says that something is missing.
