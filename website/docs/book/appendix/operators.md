---
description: "The Wvlet operators that the book teaches, with the chapter that explains each one."
sidebar_label: "B. Operators"
title: "Operators"
---

# Operators

This list has the operators of the book. The [Syntax](../../syntax/index.md) page has all of them.

## Rows

| Operator | What it does | Section |
| --- | --- | --- |
| `from` | Reads a table, a file, or a model | [Hello, Wvlet!](../getting-started/hello-wvlet.md), [Models](../naming-queries/models.md) |
| `where` | Keeps the rows for which a condition is true | [Filtering and Sorting Rows](../common-concepts/filtering-and-sorting.md) |
| `order by` | Sorts the rows | [Filtering and Sorting Rows](../common-concepts/filtering-and-sorting.md) |
| `limit` | Keeps the first rows | [Filtering and Sorting Rows](../common-concepts/filtering-and-sorting.md) |
| `dedup` | Keeps one of several equal rows | [Cleaning the Orders](../sales-report/cleaning-the-orders.md) |
| `count` | Returns the number of rows | [Answering a First Question](../first-question/index.md) |

## Columns

| Operator | What it does | Section |
| --- | --- | --- |
| `add` | Adds a column on the right | [Adding, Renaming, and Removing Columns](../common-concepts/changing-columns.md) |
| `rename` | Changes the name of a column | [Adding, Renaming, and Removing Columns](../common-concepts/changing-columns.md) |
| `exclude` | Removes columns | [Adding, Renaming, and Removing Columns](../common-concepts/changing-columns.md) |
| `shift` | Moves columns to the left end | [Adding, Renaming, and Removing Columns](../common-concepts/changing-columns.md) |
| `select` | Returns only the columns that you list | [Adding, Renaming, and Removing Columns](../common-concepts/changing-columns.md) |
| `describe` | Returns the names and types of the columns | [Answering a First Question](../first-question/index.md) |

## Groups and Windows

| Operator | What it does | Section |
| --- | --- | --- |
| `group by` | Makes a group for each value of the key | [`group by` and `agg`](../aggregation/group-by-and-agg.md) |
| `agg` | Computes values from each group | [`group by` and `agg`](../aggregation/group-by-and-agg.md) |
| `pivot`, `unpivot` | Turns values into columns, and columns into rows | [Pivot Tables](../aggregation/pivot.md) |
| `over (...)` | Computes a value from a window, in an `add` or a `select` | [Running Totals](../window-functions/running-totals.md) |

## Several Tables

| Operator | What it does | Section |
| --- | --- | --- |
| `join` | Returns a row for each pair that matches | [Joins](../combining-tables/joins.md) |
| `left join` | Also keeps the rows without a match | [Left Joins and Missing Rows](../combining-tables/left-joins.md) |
| `cross join unnest(...)` | Returns a row for each element of an array | [Arrays and `unnest`](../arrays-and-structs/arrays-and-unnest.md) |
| `concat` | Returns the rows of both tables | [Stacking Rows with `concat`](../combining-tables/concat.md) |

## Reuse, Tests, and Saved Tables

| Operator | What it does | Section |
| --- | --- | --- |
| `apply` | Uses the lines of a `def`, or an operator such as `search` | [Functions](../naming-queries/functions.md) |
| `test` | Checks the table above it | [How to Write Tests](../writing-tests/how-to-write-tests.md) |
| `save to` | Creates or replaces a table or a file | [Files and Session Tables](../storing-tables/files-and-session-tables.md) |
| `append to` | Adds rows to a table | [Changing Rows](../storing-tables/changing-rows.md) |
| `delete` | Removes the rows that the query returns | [Changing Rows](../storing-tables/changing-rows.md) |

## Search, Intervals, and Graphs

Use these after `apply`:

| Operator | What it does | Section |
| --- | --- | --- |
| `search` | Finds rows by the words in their texts | [Full-Text and Vector Search](../advanced-features/text-and-vector-search.md) |
| `nearest` | Finds the rows whose vectors are closest to yours | [Full-Text and Vector Search](../advanced-features/text-and-vector-search.md) |
| `interval_depth` | Counts the intervals that overlap at each moment | [Intervals](../advanced-features/intervals.md) |
| `interval_merge` | Combines overlapping intervals into ranges | [Intervals](../advanced-features/intervals.md) |
| `reachable` | Follows links for any number of steps | [Graphs](../advanced-features/graphs.md) |
| `connected_components` | Finds what is linked together | [Graphs](../advanced-features/graphs.md) |
