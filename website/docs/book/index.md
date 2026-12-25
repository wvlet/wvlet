---
description: "The Wvlet Book teaches the Wvlet query language in order, one mental model per chapter, with examples you can run in your browser."
sidebar_label: Introduction
title: The Wvlet Book
---

# The Wvlet Book

Wvlet is a query language for tables. A query starts with a table and has one step per line, and the last line returns the answer. Read the chapters in order, because each one uses what the earlier ones taught.

Each chapter gives you one *mental model*, which is a short rule about how a part of Wvlet works. With the rule, you can predict what a query returns before you run it. A step such as `where` or `limit` is called an *operator*. The reference pages tell you what each operator does. The models help you find out why a query returned twice as many rows as you expected.

## Who This Book Is For

This book assumes that you have used tables. You need to know what a table is. You also need to have filtered or summed one before, for example in a spreadsheet, a dataframe library, or SQL. You don't need to know SQL. If you do, [Coming from SQL](../syntax/coming-from-sql.md) maps each SQL clause to its Wvlet operator.

Most examples run on the page. For the others, you need a terminal.

## How to Use This Book

Each chapter builds on the earlier ones. It starts with a page that states its question and its model. Most chapters then have sections, and each chapter ends with a summary.

A *concept chapter* teaches one model and uses it to explain several operators. In a *project chapter*, you build something, and the model is a way to work. When a project uses an operator for the first time, the text explains it briefly and links to its reference page.

- In [Chapter 1](./getting-started/index.md), you install Wvlet and run one query in three places.
- In [Chapter 2](./first-question/index.md), a project, you answer a question about sales data. You build the query one line at a time.
- In [Chapter 3](./table-flow/index.md), you learn the rule behind that project. Each line takes a table and returns a table.
- In [Chapter 4](./common-concepts/index.md), you learn how to change the columns of a table, how the type of a value decides what you can do with it, and what null means.
- In [Chapter 5](./aggregation/index.md), you learn how `group by` and `agg` compute one value from many rows.
- In [Chapter 6](./window-functions/index.md), you learn how a window function computes a value from many rows and keeps every row.
- In [Chapter 7](./combining-tables/index.md), you learn how many rows a `join` returns, and how to put the rows of two tables together.
- In [Chapter 8](./arrays-and-structs/index.md), you learn how one value can hold a list or a set of named values.
- In [Chapter 9](./naming-queries/index.md), you learn how to name parts of a query, and when a named query runs.
- In [Chapter 10](./types-and-traits/index.md), you learn how to declare the columns of a table, so that Wvlet finds mistakes before a query runs.
- In [Chapter 11](./storing-tables/index.md), you learn how long a saved table lasts, and how to keep one in a database.
- In [Chapter 12](./writing-tests/index.md), you learn how to test a query and its data.
- In [Chapter 13](./sales-report/index.md), a project, you turn two files into a tested report.
- In [Chapter 14](./pipelines/index.md), you learn how a build saves models as tables, and how it processes only the changes.
- In [Chapter 15](./flows/index.md), you learn how a flow runs steps on a schedule, and what it does when a step fails.
- In [Chapter 16](./other-engines/index.md), you learn how to run the same query on another engine.
- In [Chapter 17](./advanced-features/index.md), you learn how to search texts, count overlapping intervals, follow links between rows, and call your own code.
- In [Chapter 18](./final-project/index.md), the final project, you use models, tests, a build, and a flow to make a daily report from raw files.
- The [Appendix](./appendix/index.md) lists keywords and operators, and shows the Wvlet form of SQL clauses.

The [Syntax](../syntax/index.md) page lists every operator and links to the page that explains it.

This book covers the common uses of each operator. For the other options, see the [documentation](../index.md).

## Running the Examples

Most examples have a **Run** button. They run in your browser, on the same engine that the `wvlet` command uses. You can edit the query on the page and run it again. Try this one:

```wvlet run
from tpch.tiny.region
select r_regionkey, r_name
```

Change the examples, too. Misspell a column, delete a line, or swap two lines, and predict the result before you click **Run**. If the result surprises you, read the section again.

Some examples fail on purpose. The text says so and shows the error message. A Wvlet error message usually names what is missing and what you can use instead.
