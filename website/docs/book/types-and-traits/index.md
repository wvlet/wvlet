---
description: "Declare the columns and types of your tables, so that Wvlet finds mistakes before a query runs."
sidebar_label: "10. Types and Traits"
title: "Types and Traits"
---

# Types and Traits

How do you find a mistake in a query before it runs for an hour? In [Chapter 1](../getting-started/query-files.md), a misspelled column failed at once, because Wvlet knew the columns of the sample data. In this chapter, you tell Wvlet about your own data. *A declared type says which columns and types you expect. Wvlet checks the names and types in a query before it reads any rows, and it checks the values when it writes them.*

The examples use files, so open a terminal and create an empty folder for them.

This chapter has these sections:

- [Declaring Tables](./declaring-tables.md) declares the columns of a table and checks a query without running it.
- [Typed Parameters](./typed-parameters.md) checks the values that you pass to a model or a function.
- [Adding Functions with Traits](./traits.md) declares a type of your own that has more functions.
