---
description: "Compute a value from a set of rows, such as a total, a rank, or a moving average, and keep every row."
sidebar_label: "6. Window Functions"
title: "Window Functions"
---

# Window Functions

How do you compare a row with other rows? An `agg` can tell you that a shop sold 40 in total, but its result no longer has the sales. To compute each sale's share of the total, you need the sale and the total on the same row. *A window function computes a value for each row from a set of rows, and the result keeps every row.* That set of rows is the *window*.

This chapter has these sections:

- [Running Totals](./running-totals.md) computes totals that keep every row, and compares a row with the previous one.
- [Ranking Rows](./ranking-rows.md) finds the top rows of each group.
- [Window Frames](./window-frames.md) chooses which rows are in a window.
