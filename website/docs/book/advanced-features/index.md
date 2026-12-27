---
description: "Search text and vectors, work with intervals and graphs, and call your own code from a Wvlet query."
sidebar_label: "17. Advanced Features"
title: "Advanced Features"
---

# Advanced Features

How do you answer a question that filters, groups, and joins don't answer well? You may want to search in texts, count how many jobs ran at the same time, or list everyone who works under a manager. Wvlet has an operator for each of these. You use them with `apply`, as you did with a `def` in [Chapter 9](../naming-queries/functions.md).

The rule from [Chapter 3](../table-flow/index.md) still holds. *An operator after `apply` takes the table from the line above and returns a new table.* To use one, you need to know which columns it takes and which columns it returns. The lines below it work as before. The last section is different. It calls a function of your own, which returns one value for each row.

The sections don't depend on each other, so you can read only the ones that you need.

This chapter has these sections:

- [Full-Text and Vector Search](./text-and-vector-search.md) finds rows by the words or the meaning of a text.
- [Intervals](./intervals.md) works with rows that have a start and an end.
- [Graphs](./graphs.md) follows links from row to row.
- [User-Defined Functions](./user-defined-functions.md) calls a program of your own from a query.
