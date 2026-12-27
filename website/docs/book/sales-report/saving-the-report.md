---
description: "Save the report to a CSV file, and run it again when new orders arrive."
sidebar_label: "13.5 Saving the Report"
title: "Saving the Report"
---

# Saving the Report

A model runs its query at each read. To give the report to someone else, save its result to a file:

```wvlet title="main.wv"
from city_report
save to 'city_report.csv'

from 'city_report.csv'
```

```bash
wvlet run -f main.wv
```

```bash
┌─────────┬───────┬────────────┬───────┐
│  city   │ month │ num_orders │ total │
│ string  │ long  │    long    │ long  │
├─────────┼───────┼────────────┼───────┤
│ Oslo    │     1 │          1 │   120 │
│ Rome    │     1 │          1 │    80 │
│ Oslo    │     2 │          1 │   200 │
│ Rome    │     2 │          1 │    60 │
│ unknown │     2 │          1 │    40 │
├─────────┴───────┴────────────┴───────┤
│ 5 rows                               │
└──────────────────────────────────────┘
```

The report now has a row for the unknown city. The project folder has these files:

| File | What it holds |
| --- | --- |
| `data/customers.csv`, `data/orders.csv` | The data |
| `orders.wv` | The model that cleans the orders |
| `report.wv` | The models and the `def` for the report |
| `orders_test.wv`, `report_test.wv` | The tests |
| `main.wv` | The query that saves the report |
| `city_report.csv` | The saved report |

When new orders arrive, add them to `data/orders.csv`. Update the expected count in `orders_test.wv`, and the expected count and total in `report_test.wv`. Run both tests, and then run `main.wv`.

## Summary

You turned two files into a tested report:

- You looked at the data before you wrote a query, and you fixed its problems in one model.
- You split the report into parts that you can test separately.
- A test with the count and the total that you expected found an order that the `join` left out.
- You saved the result to a file, and the models stay ready for new data.

[Naming and Reusing Queries](../../syntax/data-models.md) and [Test Syntax](../../syntax/test-syntax.md) have the details of the statements in this project.

You ran each file of this project yourself. In [Chapter 14](../pipelines/index.md), one command saves the models that you mark as tables, in the right order.
