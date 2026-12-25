---
description: "Turn raw JSON orders and a CSV price list into a daily report with Wvlet models, tests, an incremental build, and a scheduled flow."
sidebar_label: "18. Final Project: A Daily Report"
title: "Final Project: From Raw Files to a Daily Report"
---

# Final Project: From Raw Files to a Daily Report

How do the parts of this book fit together? In this project, you build a report that updates itself. A shop writes its orders to a file, and each morning you want to know how much it sold on the day before, and how that compares with the day before that. *Start with models that you can test, then save them with a build, and add a schedule at the end.*

Create an empty folder for the project, and a folder `raw` inside it. Run every command in the project folder.

This chapter has these sections:

- [Looking at the Raw Files](./raw-files.md) creates the files and checks their types.
- [Reading the Order Lines](./order-lines.md) returns one row for each item of an order, and tests the rows.
- [Comparing the Days](./daily-report.md) adds up each day and compares it with the previous one.
- [Building the Tables](./building-tables.md) saves the models as tables and updates them after a new order.
- [Writing the Report Every Night](./nightly-flow.md) writes the report to a file on a schedule.
