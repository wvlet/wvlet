---
description: "Write a Wvlet flow with stages, run it, and see which stages run after a failure."
sidebar_label: "15.1 Stages"
title: "Stages"
---

# Stages

A *flow* has a name and a list of *stages*. Each stage is a query. In a stage, put `|` between two operators, as in the body of a `def`:

```wvlet title="report.wv"
flow city_report = {
  stage orders = from 'data/orders.csv'
  stage totals = from orders | group by city | agg amount.sum as total
  stage report = from totals | order by city | save to 'report.csv'
}
```

The stage `totals` reads the stage `orders`, so it runs after `orders`. This is the same rule as for models in a build.

Run the flow. The file `data/orders.csv` doesn't exist, so the first stage fails:

```bash
wvlet flow run city_report
```

```bash
flow city_report (run: 01manys28vj9hhr0524g1dzvw4):
  stage orders: failed (attempts: 1): No such file: ./data/orders.csv
  stage totals: skipped (attempts: 0)
  stage report: skipped (attempts: 0)
```

By default, a stage runs only if every stage that it reads succeeded. The other two stages have no table to read, so the flow skips them.

Create the file, and run the flow again:

```csv title="data/orders.csv"
order_id,city,amount
a1,Oslo,120
a2,Rome,80
a3,Oslo,200
```

```bash
wvlet flow run city_report
```

```bash
  stage orders: success (attempts: 1)
  stage totals: success (attempts: 1)
  stage report: success (attempts: 1)
```

The last stage wrote the file `report.csv`:

```bash
cat report.csv
```

```bash
city,total
Oslo,320
Rome,80
```
