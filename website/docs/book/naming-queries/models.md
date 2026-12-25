---
description: "Define a query once as a model, read it from any file, and learn when it runs."
sidebar_label: "9.2 Models"
title: "Models"
---

# Models

To use a query in more than one place, define a *model*. A model is a named query that every `.wv` file in the same folder can read. Create this data file:

```csv title="sales.csv"
shop,item,amount
east,pen,10
east,ink,30
west,pen,20
west,pad,5
west,ink,15
```

This file defines two models that read it:

```wvlet title="sales_models.wv"
model shop_totals = {
  from 'sales.csv'
  group by shop
  agg amount.sum as total
}

model sales_of(shop_name: string) = {
  from 'sales.csv'
  where shop = shop_name
}
```

`from` with a path in quotes reads a file. The first line of a CSV file has the column names.

Another file can now read the first model like a table:

```wvlet title="report.wv"
from shop_totals
order by shop
```

Run the report:

```bash
wvlet run -f report.wv
```

```bash
┌────────┬───────┐
│  shop  │ total │
│ string │ long  │
├────────┼───────┤
│ east   │    40 │
│ west   │    40 │
├────────┴───────┤
│ 2 rows         │
└────────────────┘
```

`report.wv` doesn't mention `sales_models.wv`. Wvlet finds the model because both files are in the folder where you run the command.

The second model has a *parameter*, which is a value that you choose each time you read the model:

```wvlet title="east.wv"
from sales_of('east')
```

```bash
wvlet run -f east.wv
```

```bash
┌────────┬────────┬────────┐
│  shop  │  item  │ amount │
│ string │ string │  long  │
├────────┼────────┼────────┤
│ east   │ pen    │     10 │
│ east   │ ink    │     30 │
├────────┴────────┴────────┤
│ 2 rows                   │
└──────────────────────────┘
```

A parameter needs a type, such as `string` here. Its name must differ from the columns of the table. If the parameter were `shop`, the condition would be `shop = shop`, and Wvlet couldn't tell the two apart.

## When a Model Runs

A model holds no rows. The definition stores the query, and the query runs each time you read the model. You can see it with `random`, a function that returns another number each time it runs:

```wvlet title="dice.wv"
model dice = {
  select random() as number
}

from dice
concat {
  from dice
}
```

The query reads `dice` twice, and the two rows have different numbers. If the model held a result, they would be equal. Run it a few times:

```bash
wvlet run -f dice.wv
```

These are the two rows of one run. Your numbers will be different:

```bash
│  0.7162160632808674 │
│ 0.18564523615060835 │
```

This has two consequences:

- The result is always up to date. When you add a line to `sales.csv`, the next read of `shop_totals` includes it.
- Every read does the work again. If ten queries read a model over a large file, the file is read ten times. To do the work once, save the result as a table, which [Chapter 11](../storing-tables/index.md) explains.

An unused model costs nothing, because its query doesn't run. For the same reason, a mistake in its query, such as a table that doesn't exist, can stay unnoticed until something reads the model.

A `with` holds no saved result either, but it runs less often. A query that reads the same `with` name twice runs its steps once on the Wvlet engine. With `with dice as { ... }`, the two rows above have the same number.
