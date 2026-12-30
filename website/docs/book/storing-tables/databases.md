---
description: "Create a database folder, save tables in it, and read them in a later run."
sidebar_label: "11.2 Databases"
title: "Databases"
---

# Databases

Run these examples in the same folder as those of the previous section.

A database keeps tables between runs. A *database* is a folder in which Wvlet stores tables. This file creates one and saves a table in it:

```wvlet title="setup.wv"
create database 'data/mydb' if not exists
use mydb

from [
  ['pen', 10],
  ['ink', 30],
] as t(item, amount)
save to sales
```

- `create database` creates the folder `data/mydb`, and names the database `mydb` after it. With `if not exists`, you can run the file again without an error.
- `use mydb` makes it the current database, so `save to sales` puts the table there and not in the session.

```bash
wvlet run -f setup.wv
```

Another file can now open the database and read the table:

```wvlet title="read_mydb.wv"
import database 'data/mydb'
use mydb

from sales
```

```bash
wvlet run -f read_mydb.wv
```

This command prints a warning, because two files in the folder now write to a table `sales`. You can ignore the warning in this chapter.

```bash
┌────────┬────────┐
│  item  │ amount │
│ string │  int   │
├────────┼────────┤
│ pen    │     10 │
│ ink    │     30 │
├────────┴────────┤
│ 2 rows          │
└─────────────────┘
```

`import database` opens a database that exists. The table is still there, although the session that saved it is over.

## Choosing a Place

Choose the place by who reads the table.

| Place | Write | Lasts | Good for |
| --- | --- | --- | --- |
| Session | `save to sales` | Until the end of the run or the shell | A result that several queries in one file read |
| File | `save to 'sales.csv'` | Until you delete or replace the file | A result for other programs |
| Database | `use mydb`, then `save to sales` | Until you remove it with `drop table` | Tables that change, and tables that later runs read |
