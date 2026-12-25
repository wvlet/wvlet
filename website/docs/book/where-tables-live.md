---
description: "Where Wvlet tables live: a file, the current run, or a database folder. Save query results with save to and append to, open a database again, and read an earlier version of a table."
sidebar_label: 11. The Place of a Table Decides How Long It Lasts
title: The Place of a Table Decides How Long It Lasts
---

# The Place of a Table Decides How Long It Lasts

Where does a result go when a query is done? So far, every result was gone when the run ended. This chapter shows how to keep one. *You can save a result in the current session, in a file, or in a database. The place decides how long the table lasts and who can read it.*

Open a terminal and create an empty folder for the examples.

## `save to` Keeps the Result of a Query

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

A saved table differs from the models of [Chapter 9](./names-stand-for-queries.md). A model stores a query, and the query runs at each read. A table stores rows. Its query ran once, and later reads return the stored rows.

## A Session Table Is Gone After the Run

Try to read `sales` from another file:

```wvlet title="read_sales.wv"
from sales
```

```bash
wvlet run -f read_sales.wv
```

```bash
Table not found: sales
```

The table existed only while `session.wv` ran. A *session* is one run of `wvlet run`, or the time from the start of the shell until you leave it. A table that you save by name lasts until the end of the session, unless you make a database the current one with `use`, as a later section shows.

Use a session table when several queries in the same file read a result that takes long to compute.

## A File Lasts Until You Delete It

If you put a path in quotes after `save to`, the result goes to a file. The end of the name decides the format:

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

## A Database Keeps Tables Between Runs

A *database* is a folder in which Wvlet stores tables. This file creates one and saves a table in it:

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

The command prints a warning, because two files in the folder now write to a table `sales`. You can ignore the warning in this chapter.

Another file can now open the database and read the table:

```wvlet title="read_mydb.wv"
import database 'data/mydb'
use mydb

from sales
```

```bash
wvlet run -f read_mydb.wv
```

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

## `append to` Adds Rows, and `delete` Removes Them

`save to` replaces the whole table. To add rows and keep the old ones, use `append to`. To remove rows, select them with a query and end it with `delete`:

```wvlet title="change.wv"
import database 'data/mydb'
use mydb

from [['pad', 5]] as t(item, amount)
append to sales

from sales
where item = 'ink'
delete

from sales
```

```bash
wvlet run -f change.wv
```

```bash
┌────────┬────────┐
│  item  │ amount │
│ string │  int   │
├────────┼────────┤
│ pen    │     10 │
│ pad    │      5 │
├────────┴────────┤
│ 2 rows          │
└─────────────────┘
```

`delete` removes every row that the query above it returns. Before you delete, run the query without its last line and check the rows.

If you run `change.wv` again, the table gets a second row for the pad, because `append to` adds the row each time. Don't run it again now, because the next section shows the versions after one run. A file that uses only `save to` returns the same table on each run.

## A Database Keeps the Earlier Versions of a Table

Each change to a table creates a new version of the database. By default, the database keeps the versions of the last 7 days. `show versions in` lists the ones that changed the table:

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

[Retention and expiry](../engines/wvlet-engine-lstore.md#retention-and-expiry) explains how to keep versions for longer than 7 days. Session tables and files don't have versions.

## Choose the Place by Who Reads the Table

| Place | Write | Lasts | Good for |
| --- | --- | --- | --- |
| Session | `save to sales` | Until the end of the run or the shell | A result that several queries in one file read |
| File | `save to 'sales.csv'` | Until you delete or replace the file | A result for other programs |
| Database | `use mydb`, then `save to sales` | Until you remove it with `drop table` | Tables that change, and tables that later runs read |

## Summary

The place of a table decides how long it lasts and who can read it:

- `save to` with a name creates or replaces a table. Without a database, the table is gone at the end of the session.
- `save to` with a path in quotes writes a file.
- `create database` makes a database folder, `import database` opens it in a later run, and `use` makes it the current one.
- `append to` adds rows, and `delete` removes the rows that the query above it returns.
- A database keeps the versions of the last 7 days by default. `at version` reads one, and `restore table` puts it back.

[Save Tables in a Database](../usage/databases.md) shows more commands for databases. [Tables and Files](../engines/wvlet-engine-tables.md) covers the file formats and files on other computers.

A saved table can be wrong without an error, for example when a join repeats rows. In [Chapter 12](./tests-check-one-line.md), you write tests that find such mistakes.
