---
description: "Test the table at any line of a Wvlet query, the logic of a query, and the data it reads."
sidebar_label: "12. Writing Tests"
title: "Writing Tests"
---

# Writing Tests

How do you know that a query is right? In [Chapter 7](../combining-tables/joins.md), a sum was too large, and Wvlet printed no error. You can find such a mistake only if you know what the result should be. A test lets you write that down. *A test is a line that states a fact about the table that the line above returns. If the fact is false, the run fails.*

Open a terminal and create an empty folder for the examples.

This chapter has these sections:

- [How to Write Tests](./how-to-write-tests.md) checks the table at one line, and finds the line that causes a mistake.
- [Testing Logic and Data](./logic-and-data.md) tests the steps of a query and the data that it reads.
