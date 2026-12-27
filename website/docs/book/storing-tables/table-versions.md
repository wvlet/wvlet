---
description: "Read an earlier version of a table, and restore it after a mistake."
sidebar_label: "11.4 Table Versions"
title: "Table Versions"
---

# Table Versions

Run these examples in the same folder as those of the previous section.

A database keeps the earlier versions of a table. Each change to a table creates a new version of the database. By default, the database keeps the versions of the last 7 days. `show versions in` lists the ones that changed the table:

```wvlet title="versions.wv"
import database 'data/mydb'
use mydb

show versions in sales
select version, change, row_count
```

```bash
wvlet run -f versions.wv
```

```bash
┌─────────┬────────┬───────────┐
│ version │ change │ row_count │
│  long   │ string │   long    │
├─────────┼────────┼───────────┤
│       3 │ update │         2 │
│       2 │ append │         3 │
│       1 │ create │         2 │
├─────────┴────────┴───────────┤
│ 3 rows                       │
└──────────────────────────────┘
```

The newest version is at the top. Version 3 is the `delete`, which the `change` column shows as `update`. Version 2 is the table after the `append to`, when it still had the ink. Read it with `at version`:

```wvlet title="before_delete.wv"
import database 'data/mydb'
use mydb

from sales at version 2
```

```bash
wvlet run -f before_delete.wv
```

```bash
┌────────┬────────┐
│  item  │ amount │
│ string │  int   │
├────────┼────────┤
│ pen    │     10 │
│ ink    │     30 │
│ pad    │      5 │
├────────┴────────┤
│ 3 rows          │
└─────────────────┘
```

If you delete the wrong rows, `restore table` puts an earlier version back:

```wvlet title="restore.wv"
import database 'data/mydb'
use mydb

restore table sales at version 2

from sales
```

```bash
wvlet run -f restore.wv
```

The table has three rows again. The restore is a new version too, so you can also go back to the table before it.

[Retention and expiry](../../engines/wvlet-engine-lstore.md#retention-and-expiry) explains how to keep versions for longer than 7 days. Session tables and files don't have versions.

## Summary

The place of a table decides how long it lasts and who can read it:

- `save to` with a name creates or replaces a table. Without a database, the table is gone at the end of the session.
- `save to` with a path in quotes writes a file.
- `create database` makes a database folder, `import database` opens it in a later run, and `use` makes it the current one.
- `append to` adds rows, and `delete` removes the rows that the query above it returns.
- A database keeps the versions of the last 7 days by default. `at version` reads one, and `restore table` puts it back.

[Save Tables in a Database](../../usage/databases.md) shows more commands for databases. [Tables and Files](../../engines/wvlet-engine-tables.md) covers the file formats and files on other computers.

A saved table can be wrong without an error, for example when a join repeats rows. In [Chapter 12](../writing-tests/index.md), you write tests that find such mistakes.
