---
description: "How to name parts of a Wvlet query: val for a value or a small table, with for a step of one query, model for a query that other files read, and def for an expression or a few lines."
sidebar_label: 9. A Name Stands for a Query
title: A Name Stands for a Query
---

# A Name Stands for a Query

How do you use a query again without copying it? You give it a name. This chapter shows four ways to name something, and explains what happens when you use the name. *A name stands for the text that you wrote, not for a saved result. When a query reads a model by its name, Wvlet runs the query of the model.*

Some examples in this chapter use files, so open a terminal and create an empty folder for them.

## `val` Names a Value

You have used `val` in most chapters to write out a small table. It can also name a single value. This query names the smallest amount that it accepts:

```wvlet run
val sales(shop, item, amount) = [
  ['east', 'pen', 10],
  ['east', 'ink', 30],
  ['west', 'pen', 20],
  ['west', 'pad', 5],
  ['west', 'ink', 15],
]

val min_amount = 20

from sales
where amount >= min_amount
```

The name says what the number means, and you can change the number in one place. A `val` is visible in the rest of the file.

## `with` Names a Step of One Query

Some queries read two tables, and one of the two needs its own query. The next example compares the total of each shop with a target. The totals come from a `group by`, so they have to be ready before the `join`. `with` gives that query a name:

```wvlet run
val sales(shop, item, amount) = [
  ['east', 'pen', 10],
  ['east', 'ink', 30],
  ['west', 'pen', 20],
  ['west', 'pad', 5],
  ['west', 'ink', 15],
]

val targets(shop_name, target) = [
  ['east', 35],
  ['west', 50],
]

with totals as {
  from sales
  group by shop
  agg amount.sum as total
}
from targets
join totals on shop_name = shop
select shop, total, target
```

The query in the braces is an ordinary query. Below it, `totals` works like a table with the columns `shop` and `total`. You can read the steps in the order in which you think of them. First you compute the totals, and then you compare them.

The name `totals` exists only in the query that follows the `with`. This file has two queries after it:

```wvlet
val sales(shop, item, amount) = [
  ['east', 'pen', 10],
  ['east', 'ink', 30],
  ['west', 'pen', 20],
  ['west', 'pad', 5],
  ['west', 'ink', 15],
]

with totals as {
  from sales
  group by shop
  agg amount.sum as total
}
from totals
where shop = 'east'

from totals
where shop = 'west'
```

The second `from totals` fails:

```bash
Table not found: totals
```

## `model` Names a Query for Every File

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

## Reading a Model Runs Its Query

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
- Every read does the work again. If ten queries read a model over a large file, the file is read ten times. To do the work once, save the result as a table, which [Chapter 11](./where-tables-live.md) explains.

An unused model costs nothing, because its query doesn't run. For the same reason, a mistake in its query, such as a table that doesn't exist, can stay unnoticed until something reads the model.

A `with` holds no saved result either, but it runs less often. A query that reads the same `with` name twice runs its steps once on the Wvlet engine. With `with dice as { ... }`, the two rows above have the same number.

## `def` Names an Expression or a Few Lines

A model names a whole query. When only a part repeats, use `def`. It names an expression, and the result is a function that you call in a query:

```wvlet run
def with_tax(price: int): double = price * 1.1

val sales(shop, item, amount) = [
  ['east', 'pen', 10],
  ['east', 'ink', 30],
  ['west', 'pen', 20],
  ['west', 'pad', 5],
  ['west', 'ink', 15],
]

from sales
select item, amount, with_tax(amount) as amount_with_tax
```

The parameter `price` is an `int`. The type after the parentheses is the type of the result. The functions in [Chapter 4](./every-value-has-a-type.md) belong to a type, so you call them with a dot after the value. This `def` belongs to no type, so you put the value in the parentheses.

A `def` can also name lines of a query, such as a `where`. The `apply` operator then uses those lines on the table above:

```wvlet run
def of_shop(name: string) = where shop = name

val sales(shop, item, amount) = [
  ['east', 'pen', 10],
  ['east', 'ink', 30],
  ['west', 'pen', 20],
  ['west', 'pad', 5],
  ['west', 'ink', 15],
]

from sales
apply of_shop('east')
```

`of_shop` works on any table that has a `shop` column. A model always starts from the same table, and a `def` like this one starts from the table that you apply it to.

Like models, the `def`s in a folder are visible in all its files.

## Choose a Name by Who Needs It

| To name | Use | Visible in |
| --- | --- | --- |
| A value or a few rows | `val` | The rest of the file |
| A step of one query | `with` | The query that follows |
| A query | `model` | Every file in the folder |
| An expression or a few lines | `def` | Every file in the folder |

Start with a `with`, because its name can't affect other queries. When a second query needs the same steps, move them into a model.

## Summary

A name stands for the text that you wrote, and reading a model runs its query:

- `val` names a value or a small table that you write out.
- `with` names a step for the query that follows it.
- `model` names a query for every file in the folder, and it can have parameters.
- A model holds no rows, so its result is always up to date, and each read does the work again.
- `def` names an expression, or lines that you use with `apply`.

[Naming and Reusing Queries](../syntax/data-models.md) covers more forms, such as reading a `.wv` file with `from`.

The parameters in this chapter had types. In [Chapter 10](./types-describe-tables.md), you give types to the columns of a table too.
