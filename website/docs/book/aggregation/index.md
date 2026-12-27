---
description: "Use group by to put rows into groups and agg to compute one value from the rows of each group."
sidebar_label: "5. Grouping and Aggregation"
title: "Grouping and Aggregation"
---

# Grouping and Aggregation

How does a query turn many rows into one number? In [Chapter 2](../first-question/index.md), two lines turned 2,312 orders into five rows, one for each market segment. The rule behind them has two parts. *`group by` returns one row for each value of a column, and that row holds all the rows of its group. `agg` computes values from the rows of each group.*

This chapter has these sections:

- [`group by` and `agg`](./group-by-and-agg.md) puts rows into groups and computes values from each group.
- [Filtering Groups](./filtering-groups.md) shows where to put a `where` to filter rows or groups.
- [Pivot Tables](./pivot.md) turns the values of a column into columns, and columns into rows.
