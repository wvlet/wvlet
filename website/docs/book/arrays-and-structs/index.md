---
description: "Work with a value that holds other values, and turn a list into rows with unnest."
sidebar_label: "8. Arrays and Structs"
title: "Arrays and Structs"
---

# Arrays and Structs

What do you do when one row has a list of things, such as the items in a basket? Data from applications often looks like this. You saw such a column in [Chapter 5](../aggregation/group-by-and-agg.md), where one row held all the sales of a shop. *One value can hold many values. An array holds a list of them, and `unnest` returns one row for each element of the list.*

This chapter has these sections:

- [Arrays and `unnest`](./arrays-and-unnest.md) stores a list in one value and turns its elements into rows.
- [Structs](./structs.md) stores values with names, and reads an array of structs as a table.
- [Lambdas](./lambdas.md) works on the elements of an array without making rows.
