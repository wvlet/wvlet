---
description: "Save query results as tables in a database folder with the wvlet CLI, list databases and tables, see each table's versions, and read an earlier version."
sidebar_label: Save Tables in a Database
---

# Save Tables in a Database

With the `wvlet` CLI, you can keep query results as tables in a database folder on your machine. You don't need a server or any setup. You can list the database's tables, see every version of a table, and read a table as it was before a change.

:::note
Databases work in every `wvlet` CLI: the [Homebrew or release-package `wvlet`](install.md#homebrew-recommended), the npm package, and the native CLI. The [playground](playground.md) doesn't open them.
:::

## Create a database and save a table

Save this as `setup.wv` and run `wvlet run -f setup.wv`, or type the lines in the [shell](repl.md):

```wvlet
create database 'data/mydb' if not exists
use mydb

from [[1, 'apple', 120], [2, 'banana', 80]] as t(id, name, price)
save to products
```

- `create database` makes a database in the folder `data/mydb` and names it `mydb`, after the folder. With `if not exists`, the same script also works on later runs: it opens the database that is already there.
- `use mydb` makes it the current database, so `products` means `mydb.products`.
- `save to products` creates the table, or replaces its rows and columns if it exists.

## Add and delete rows

```wvlet
from [[3, 'cherry', 300]] as t(id, name, price)
append to products

from products
where name = 'banana'
delete
```

`append to` adds rows to a table. `delete` removes the rows that the query above it selects, so run the query without `delete` first to check them.

## List databases and tables

In the same session:

```wvlet
show databases          -- the connector's catalog (wvlet), mydb, and the sample catalogs tpch and tpcds
show tables in mydb     -- products
describe products       -- its columns and types
```

## Group tables in schemas

A database keeps its tables in schema `main` until you create others. Schemas group tables, and writes to several schemas still commit together:

```wvlet
create schema mydb.sales
from products
save to mydb.sales.products    -- another table than mydb.main.products
show schemas in mydb           -- main, sales, and system
```

:::warning
The first `create schema` changes the database's format for good: older wvlet releases then refuse to open it with `UNSUPPORTED_LOG_FORMAT`. Upgrade every process that opens the database first.
:::

See [Schemas](../engines/wvlet-engine-lstore.md#schemas) to rename and drop them.

## See a table's versions

Each write is a new version of the database. `show versions in` lists the versions that changed a table, newest first:

```wvlet
show versions in products
```

```
┌─────────┬────────────────────────────┬────────┬───────────┬────────┬─────────┐
│ version │            time            │ change │ row_count │ author │ expired │
│  long   │         timestamp          │ string │   long    │ string │ boolean │
├─────────┼────────────────────────────┼────────┼───────────┼────────┼─────────┤
│       3 │ 2026-12-30 20:10:22.189+00 │ update │         2 │ wvlet  │ false   │
│       2 │ 2026-12-30 20:10:22.18+00  │ append │         3 │ wvlet  │ false   │
│       1 │ 2026-12-30 20:10:22.165+00 │ create │         2 │ wvlet  │ false   │
├─────────┴────────────────────────────┴────────┴───────────┴────────┴─────────┤
│ 3 rows                                                                       │
└──────────────────────────────────────────────────────────────────────────────┘
```

The top row is the table's current version. Earlier versions stay readable, so you can see the rows before the `delete`:

```wvlet
from products at version 2
```

## Open the database again

In a new session or script, open the database by its folder:

```wvlet
import database 'data/mydb'   -- fails if the folder holds no database
use mydb
from products
```

## Next steps

- [L-Store](../engines/wvlet-engine-lstore.md) covers snapshots, clones, branches, transactions, and making a database your profile's default.
- [Tables and Files](../engines/wvlet-engine-tables.md) covers querying files and the other places to keep tables.
- [Managing Tables and Schemas](../syntax/table-management.md) covers `create table`, `drop table`, `truncate`, and `rename table`.
