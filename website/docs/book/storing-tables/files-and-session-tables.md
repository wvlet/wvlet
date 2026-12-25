---
description: "Save the result of a query for one run, or in a CSV or Parquet file."
sidebar_label: "11.1 Files and Session Tables"
title: "Files and Session Tables"
---

# Files and Session Tables

End a query with `save to` and a name, and the result becomes a table:

```wvlet title="session.wv"
from [
  ['pen', 10],
  ['ink', 30],
] as t(item, amount)
save to sales

from sales
where amount > 20
```

```bash
wvlet run -f session.wv
```

```bash
┌────────┬────────┐
│  item  │ amount │
│ string │  int   │
├────────┼────────┤
│ ink    │     30 │
├────────┴────────┤
│ 1 rows          │
└─────────────────┘
```

The file has two queries. The first one saves two rows as `sales`, and the second one reads them.

A saved table differs from the models of [Chapter 9](../naming-queries/models.md). A model stores a query, and the query runs at each read. A table stores rows. Its query ran once, and later reads return the stored rows.

## Session Tables

A session table is gone after the run. Try to read `sales` from another file:

```wvlet title="read_sales.wv"
from sales
```

```bash
wvlet run -f read_sales.wv
```

```bash
Table not found: sales
```

The table existed only while `session.wv` ran. A *session* is one run of `wvlet run`, or the time from the start of the shell until you leave it. A table that you save by name lasts until the end of the session, unless you make a database the current one with `use`, as [Databases](./databases.md) shows.

Use a session table when several queries in the same file read a result that takes long to compute.

## Files

A file lasts until you delete it. If you put a path in quotes after `save to`, the result goes to a file. The end of the name decides the format:

```wvlet title="to_file.wv"
from [
  ['pen', 10],
  ['ink', 30],
] as t(item, amount)
save to 'sales.csv'
```

```bash
wvlet run -f to_file.wv
```

The folder now has the file `sales.csv`. Any later query can read it with the same path, and so can other programs, such as a spreadsheet:

```bash
wvlet run "from 'sales.csv'"
```

```bash
┌────────┬────────┐
│  item  │ amount │
│ string │  long  │
├────────┼────────┤
│ pen    │     10 │
│ ink    │     30 │
├────────┴────────┤
│ 2 rows          │
└─────────────────┘
```

A CSV file holds text without types. Wvlet chooses a type from the values, so `amount` is now a `long`. To keep the types, save to a file that ends with `.parquet`.

A file is a good place for a result that other programs read. It is less useful for a table that changes. A second `save to 'sales.csv'` replaces the file, and the old rows are lost.
