---
description: "Name values, steps, queries, and expressions in Wvlet, and learn when a named query runs."
sidebar_label: "9. Naming and Reusing Queries"
title: "Naming and Reusing Queries"
---

# Naming and Reusing Queries

How do you use a query again without copying it? You give it a name. This chapter shows four ways to name something, and explains what happens when you use the name. *The name of a query stands for the text that you wrote, not for a saved result. When a query reads a model by its name, Wvlet runs the query of the model.* A `val` names a value instead, which stays the same for the whole run.

Some examples in this chapter use files, so open a terminal and create an empty folder for them.

This chapter has these sections:

- [`val` and `with`](./val-and-with.md) names a value, and names one step of a query.
- [Models](./models.md) names a query that every file can read.
- [Functions](./functions.md) names an expression or a few lines, and helps you choose the right kind of name.
- [Splitting a Project into Files](./project-files.md) puts models, queries, and data in their own files.
