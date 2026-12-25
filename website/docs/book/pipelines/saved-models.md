---
description: "Mark the models whose results a build saves as tables."
sidebar_label: "14.1 Saved Models"
title: "Saved Models"
---

# Saved Models

Create a data file with three orders:

```csv title="data/orders.csv"
order_id,ordered_on,city,amount
a1,2026-01-05,Oslo,120
a2,2026-01-05,Rome,80
a3,2026-01-06,Oslo,200
```

Then define three models. The last one, `orders`, reads the file, and the other two read `orders`:

```wvlet title="models.wv"
model city_totals with { materialized: 'table' } = {
  from orders
  group by city
  agg amount.sum as total
}

model daily_totals with { materialized: 'table' } = {
  from orders
  group by ordered_on
  agg _.count as num_orders, amount.sum as total
}

model orders with { materialized: 'table' } = {
  from 'data/orders.csv'
  select order_id, ordered_on::date as ordered_on, city, amount
}
```

The part in braces after `with` configures the model. `materialized: 'table'` marks it as a table to save. To *materialize* a model means to save its result.
