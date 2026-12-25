---
description: "Project: turn two CSV files into a sales report with Wvlet. Clean the data in a model, join and total it, find a lost order with a test, and save the report to a file."
sidebar_label: "13. Project: A Sales Report in Files"
title: "Project: A Sales Report in Files"
---

# Project: A Sales Report in Files

How do you know that a report with several steps is right? *Put each step in a model or a `def`, and test it before you build on it.* In this project, you turn two CSV files into a report that shows how much the customers of each city spent in each month. You save the report to a file at the end. One of the tests finds a mistake that prints no error.

You need a terminal. Create an empty folder for the project, and a folder `data` inside it. Run every command in the project folder.

## Look at the Data First

Create the file of the customers:

```csv title="data/customers.csv"
customer_id,name,city
1,Ann,Oslo
2,Bob,Rome
3,Cy,Oslo
```

Then create the file of their orders:

```csv title="data/orders.csv"
order_id,customer_id,ordered_on,amount
a1,1,2026-01-05,120
a2,2,2026-01-17,80
a3,1,2026-02-03,200
a4,3,2026-02-11,
a5,2,2026-02-20,60
a5,2,2026-02-20,60
a6,9,2026-02-25,40
```

Before you write a query, read the file and look at its rows:

```bash
wvlet run "from 'data/orders.csv'"
```

```bash
┌──────────┬─────────────┬────────────┬────────┐
│ order_id │ customer_id │ ordered_on │ amount │
│  string  │    long     │   string   │  long  │
├──────────┼─────────────┼────────────┼────────┤
│ a1       │           1 │ 2026-01-05 │    120 │
│ a2       │           2 │ 2026-01-17 │     80 │
│ a3       │           1 │ 2026-02-03 │    200 │
│ a4       │           3 │ 2026-02-11 │        │
│ a5       │           2 │ 2026-02-20 │     60 │
│ a5       │           2 │ 2026-02-20 │     60 │
│ a6       │           9 │ 2026-02-25 │     40 │
├──────────┴─────────────┴────────────┴────────┤
│ 7 rows                                       │
└──────────────────────────────────────────────┘
```

This data has three problems, which are common in real files:

- Order `a4` has no amount, so its `amount` is null.
- Order `a5` appears twice.
- `ordered_on` is a `string` and not a `date`, so you can't get the month from it yet.

There is a fourth one that is harder to see. You find it later in this chapter.

## Clean the Orders in a Model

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

The `where` line removes order `a4`, so the report doesn't count an order without an amount. `dedup` is new. If several rows are equal in every column, it keeps one of them. The [Rows and Columns](../syntax/rows-and-columns.md#remove-duplicate-rows-with-dedup) page describes it. The `select` converts `ordered_on` with `::`, as in [Chapter 4](./every-value-has-a-type.md).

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

## Add Up the Orders of Each City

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

`as o` and `as c` give the two tables short names for this query. Both have a column `customer_id`, so the condition needs the table names, as in [Chapter 7](./joins-pair-rows.md).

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

## A Test Finds the Lost Order

Test the two parts separately. For `city_totals`, use three rows that you can add up yourself. For `order_cities`, work out the result from the clean orders. All five should still be there, and their amounts should add up to 120 + 80 + 200 + 60 + 40, which is 500:

```wvlet title="report_test.wv"
from [
  ['Oslo', 1, 10],
  ['Oslo', 1, 30],
  ['Rome', 1, 20],
] as t(city, month, amount)
apply city_totals
test _.rows should be {['Oslo', 1, 2, 40], ['Rome', 1, 1, 20]}

from order_cities
agg _.count as num_orders, amount.sum as total
test _.rows should be [[5, 500]]
```

```bash
wvlet run -f report_test.wv
```

The first test passes, and the second one fails:

```bash
[TEST_FAILED] [[4, 460]] was not equal to [[5, 500]]
```

One order is missing, and its amount is 40. That is order `a6`. Its customer has the ID 9, and `customers.csv` has no such customer. The `join` found no pair for the order, so it left the order out. This is the fourth problem in the data.

Should the report include an order from an unknown customer? The money was paid, so this report shows it with the city `unknown`. Change the model to use a `left join`, and replace the null city:

```wvlet title="report.wv"
model order_cities = {
  from clean_orders as o
  left join 'data/customers.csv' as c on o.customer_id = c.customer_id
  select
    o.order_id,
    c.city.or_else('unknown') as city,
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

Run the tests again:

```bash
wvlet run -f report_test.wv
```

Both pass now:

```bash
[ok]: The rows are the same (report_test.wv:7:13)
[ok]: [[5, 500]] was equal to [[5, 500]] (report_test.wv:11:13)
```

## Save the Report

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

[Naming and Reusing Queries](../syntax/data-models.md) and [Test Syntax](../syntax/test-syntax.md) have the details of the statements in this project.

You ran each file of this project yourself. In [Chapter 14](./builds-save-models.md), one command saves all the models of a project in the right order.
