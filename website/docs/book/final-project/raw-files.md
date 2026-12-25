---
description: "Create the raw JSON orders and CSV prices of the project, and check their types."
sidebar_label: "18.1 Looking at the Raw Files"
title: "Looking at the Raw Files"
---

# Looking at the Raw Files

The project reads two files. Create the price list, which is a CSV file:

```csv title="raw/products.csv"
item,price
pen,2
ink,5
pad,3
```

Then create the file of the orders. It is a JSON file with one order on each line of the file. In each order, `lines` is a list, and each of its elements has an item and a quantity:

```json title="raw/orders.jsonl"
{"order_id":"a1","ordered_on":"2026-01-05","lines":[{"item":"pen","qty":10},{"item":"pad","qty":4}]}
{"order_id":"a2","ordered_on":"2026-01-05","lines":[{"item":"ink","qty":2}]}
{"order_id":"a3","ordered_on":"2026-01-06","lines":[{"item":"pad","qty":6},{"item":"ink","qty":1}]}
```

`from` reads a JSON file in the same way as a CSV file. [Rows and Columns](../../syntax/rows-and-columns.md) lists the file formats. Check the types before you write a query:

```bash
wvlet run "from 'raw/orders.jsonl' describe"
```

```bash
│ order_id    │ string                              │
│ ordered_on  │ string                              │
│ lines       │ array(record(item:string,qty:long)) │
```

Two things need work. `ordered_on` is a `string`, and `lines` is an array of structs. A struct is called `record` here.
