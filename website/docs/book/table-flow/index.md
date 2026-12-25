---
description: "Each line of a Wvlet query takes the table from the line above and returns a new table. Use this rule to predict a query's columns and rows before you run it."
sidebar_label: "3. Understanding Table Flow"
title: "Understanding Table Flow"
---

# Understanding Table Flow

Which columns can a line of a query use? In [Chapter 2](../first-question/index.md), `add` could use `revenue`, which is in no table of the database. `where` couldn't use `c_mktsegment` above the `join`. One rule explains both. *Each line takes the table from the line above and returns a new table.*

With this rule, you can work out the columns and rows of a query before you run it.

This chapter has these sections:

- [What Each Line Returns](./line-results.md) shows the table after each line of a query.
- [Which Columns a Line Can Use](./available-columns.md) explains the "Column not found" error and how to fix it.
- [The Order of Lines](./line-order.md) shows how the result changes when you swap two lines, and lets you predict a result.
