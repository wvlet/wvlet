---
description: "Split a Wvlet project into files and folders, and run a query from the project folder or from another one."
sidebar_label: "9.4 Splitting a Project into Files"
title: "Splitting a Project into Files"
---

# Splitting a Project into Files

The *project folder* is the folder in which you run the command. All the files in it can use each other's models and `def`s. You don't have to say in which file a model is, so you can put each one where a reader would look for it.

For this section, create another empty folder with the folders `data` and `models` inside it. The data goes into its own file:

```csv title="data/sales.csv"
shop,amount
east,10
west,20
east,30
```

A model reads that file. The path starts at the project folder, although the model is in the folder `models`:

```wvlet title="models/sales.wv"
model shop_sales = {
  from 'data/sales.csv'
}
```

The report is at the top of the project:

```wvlet title="report.wv"
from shop_sales
group by shop
agg amount.sum as total
order by shop
```

```bash
wvlet run -f report.wv
```

```bash
┌────────┬───────┐
│  shop  │ total │
│ string │ long  │
├────────┼───────┤
│ east   │    40 │
│ west   │    20 │
├────────┴───────┤
│ 2 rows         │
└────────────────┘
```

Wvlet found the model in the folder below. The names of the files have no effect on the result. If you move the model to another file in the project, the report still works. Give each model in a project its own name.

## Running from Another Folder

To run a query while you are in another folder, name the project folder with `-w`. The path after `-f` then starts at the project folder too:

```bash
mkdir notes
cd notes
wvlet run -w .. -f report.wv
cd ..
```

## Reading a Query File

A file that ends with a query can also be read by its path, like a table:

```wvlet title="large_shops.wv"
from 'report.wv'
where total > 30
```

```bash
wvlet run -f large_shops.wv
```

```bash
│ east   │    40 │
```

This is useful for a query that one other file reads. If more files read it, or if it needs a parameter, make it a model.

## Summary

The name of a query stands for the text that you wrote, and reading a model runs its query:

- `val` names a value or a small table that you write out.
- `with` names a step for the query that follows it.
- `model` names a query for every file in the folder, and it can have parameters.
- A model holds no rows, so its result is always up to date, and each read does the work again.
- `def` names an expression, or lines that you use with `apply`.
- Models and `def`s are visible in all the files of a project folder.

[Naming and Reusing Queries](../../syntax/data-models.md) covers more forms, such as how to document a model.

The parameters in this chapter had types. In [Chapter 10](../types-and-traits/index.md), you give types to the columns of a table too.
