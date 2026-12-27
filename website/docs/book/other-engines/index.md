---
description: "Run one Wvlet query on the built-in engine, DuckDB, or Trino, and join a database table with a file on your computer."
sidebar_label: "16. Using Other Engines"
title: "Using Other Engines"
---

# Using Other Engines

What if your data is already in a database of your company? You don't have to copy it, and you don't have to write the query again. *A query says what the result is, and an engine computes it. To run a query on another engine, you usually change only the names of its tables.*

Open a terminal, create an empty folder, and create a folder `data` inside it.

This chapter has these sections:

- [Connectors](./connectors.md) runs the same query on another engine, prints its SQL, and connects to a database with a profile.
- [Queries Across Databases](./queries-across-databases.md) joins a database table with a file on your computer in one query.
