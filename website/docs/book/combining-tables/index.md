---
description: "Learn how many rows a join returns, how to keep rows without a match, and how to stack the rows of two tables."
sidebar_label: "7. Combining Tables"
title: "Combining Tables"
---

# Combining Tables

How many rows does a join return? In [Chapter 2](../first-question/index.md), you counted the rows before and after a `join`, because the number can change. This chapter explains when. *`join` returns one row for each pair of rows that matches its condition. `concat` returns the rows of both tables.*

This chapter has these sections:

- [Joins](./joins.md) explains which rows a `join` returns, and why a sum after it can count a row twice.
- [Left Joins and Missing Rows](./left-joins.md) keeps the rows that have no match.
- [Stacking Rows with `concat`](./concat.md) puts the rows of two tables into one.
