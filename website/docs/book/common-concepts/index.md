---
description: "Add, rename, and remove columns, and learn how the type of a Wvlet value decides what you can do with it and what null means."
sidebar_label: "4. Common Query Concepts"
title: "Common Query Concepts"
---

# Common Query Concepts

What can you write after `where` or `add`? Chapters 2 and 3 used conditions such as `qty > 2` and calculations such as `price * qty`. Both are *expressions*. In a `where` or an `add`, an expression computes one value for each row. One rule tells you which expressions work. *Every value has a type, and the type decides what you can do with the value.*

A value can also be missing. The section on null values explains what an expression returns in that case.

This chapter has these sections:

- [Filtering and Sorting Rows](./filtering-and-sorting.md) covers `where`, `order by`, and `limit`.
- [Adding, Renaming, and Removing Columns](./changing-columns.md) covers `add`, `rename`, `exclude`, `shift`, and `select`.
- [Data Types](./data-types.md) explains where a type comes from, which functions it has, and how to convert a value.
- [Null Values](./null-values.md) explains what a missing value does to a calculation or a condition.
- [Conditions with `if` and `case`](./conditions.md) chooses a value for each row.
- [Comments](./comments.md) explains a query to the people who read it.
