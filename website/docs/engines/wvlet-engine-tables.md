---
sidebar_label: Tables and Files
description: "Query Parquet, Iceberg, JSON, and CSV files in place, name them as tables, save results, and keep tables across sessions as Iceberg tables that other engines can read."
---

# Tables and Files

The [Wvlet engine](wvlet-engine.md) queries your files where they are, and keeps results as files or as open [Apache Iceberg](https://iceberg.apache.org/) tables that DuckDB, Spark, Trino, and pyiceberg can read. There is no database to install and nothing to load first.

## Query a file

Put a path in `from`:

```bash
wvlet run "from 'data/orders.parquet' group by o_orderstatus agg _.count"
```

The path can be a Parquet, JSON, or CSV file, a folder of Parquet files (including Hive partitions), or an Iceberg table. With no data at hand, query the [built-in sample data](wvlet-engine-sample-data.md):

```bash
wvlet run "from tpch.tiny.orders group by o_orderstatus agg _.count"
```

### Remote files

Read a Parquet, CSV, or JSON file, or an Iceberg table, on https or S3 by its path:

```wvlet
from 'https://data.example.com/orders.parquet'
from 's3://bucket/sales/orders.parquet'
from 'https://raw.githubusercontent.com/mwaskom/seaborn-data/master/tips.csv'
from 's3://bucket/warehouse/orders'
```

S3 uses your AWS credentials (environment, profile, SSO, or role), so no keys go in a Wvlet profile. See [Remote files](wvlet-engine-tables-reference.md#remote-files) for S3-compatible services and public buckets.

## Name your tables

To write `from orders` instead of a path, point a profile at your data folder:

```json title='~/.wvlet/profiles.json'
{
  "profiles": [
    {
      "name": "local",
      "connectors": [
        {
          "name": "wvlet",
          "type": "wvlet",
          "properties": {
            "dataDir": "data",
            "tables": { "events": "logs/events.jsonl" }
          }
        }
      ]
    }
  ]
}
```

```bash
wvlet run --profile local "from orders join customer on o_custkey = c_custkey agg _.count"
```

Each file and sub-folder of `dataDir` becomes a table: `orders.parquet` is `orders`. `tables` names individual paths. These tables are read-only: writing to them by name is an error. Saving to a file's path still replaces the file.

## Save results

### To a file

The extension selects the format: Parquet, CSV, TSV, or JSON lines. `save to` a file also works for results from Trino and Snowflake.

```wvlet
from 'data/orders.parquet'
where o_orderstatus = 'F'
save to 'out/finished_orders.parquet' with compression: 'zstd'

-- Add rows to an existing file
from 'data/orders_today.parquet'
where o_orderstatus = 'F'
append to 'out/finished_orders.parquet'
```

See [File formats and options](wvlet-engine-tables-reference.md#file-formats-and-options) for the other options.

### To an Iceberg table {#iceberg-tables}

To turn Parquet files into an [Apache Iceberg](https://iceberg.apache.org/) table, save to a folder with `format: 'iceberg'`. No warehouse, catalog, or profile is needed:

```wvlet
-- Create a table from a Parquet file or folder, partitioned by country
from 'data/events.parquet'
save to 'lake/events' with format: 'iceberg', partition_by: 'country'

-- Add rows in a new snapshot
from 'data/events_today.parquet'
append to 'lake/events'

-- Read the latest data, or an earlier version
from 'lake/events'
from 'lake/events/metadata/v1.metadata.json'
```

- `save to` with `format: 'iceberg'` on an existing Iceberg table replaces its rows in a new snapshot.
- DuckDB, Spark, Trino, and pyiceberg can read the table. The engine also reads Iceberg tables that other tools wrote, but it doesn't write to tables owned by a catalog.
- The folder must be local: the engine reads Iceberg tables on S3 and https but doesn't write there.
- To keep named tables as Iceberg tables without writing paths, set a [warehouse](#persistent-tables).

See [Iceberg compatibility](wvlet-engine-tables-reference.md#iceberg-compatibility) for the supported features.

### To a table

Save to a name to build on a result in later queries, then append, update by key, or delete rows:

```wvlet
from 'data/orders.parquet'
where o_orderstatus = 'F'
save to finished_orders

-- Add rows
from 'data/orders_today.parquet'
where o_orderstatus = 'F'
append to finished_orders

-- Insert new keys and update existing ones
append to finished_orders on o_orderkey {
  from 'data/order_fixes.parquet'
}

-- Remove rows
from finished_orders
where o_totalprice < 100
delete
```

`append to` matches columns by position, or by the names you list as `append to t (c1, c2)`. With `on <key>`, it matches them by name, and rows with a NULL key are always inserted.

## Keep tables across sessions {#persistent-tables}

Tables last for the session by default. Add a `warehouse` folder to the connector to keep them:

```json
"properties": { "warehouse": "warehouse" }
```

Every named table is now stored as an Iceberg table at `<warehouse>/<schema>/<table>` (`main` is the default schema). The next session sees your tables, and other Iceberg engines can read them directly. Each write is atomic.

Iceberg keeps the data of earlier versions. To limit disk use, set `keepSnapshots`, such as `"keepSnapshots": 10`.

:::caution
These operations delete data permanently:

- `drop table` deletes a warehouse table's folder, and `drop schema` the schema's folder, with any other files you put there. A schema that still holds tables is dropped only `with cascade: true`. Dropping a table registered from files leaves the files in place.
- `keepSnapshots` deletes data files that only older snapshots use.
- `rename table` keeps only the current snapshot, so you can no longer read earlier ones.
:::

To keep tables in an L-Store database instead, set `"lstore": "<folder>"` in place of `warehouse`. Each write commits at one database version, and a write that conflicts with another writer's change, such as a `delete` after another session appended to the table, fails instead of losing rows. The database has no schemas, so every table is in `main`. `drop table` removes a table from the database but keeps its files for earlier versions. L-Store databases work in the JVM `wvlet` CLI; the npm package and the browser playground don't open them yet.

`wvlet build` and `wvlet flow run` keep their tables in `target/warehouse` unless you set a `warehouse`. The browser playground keeps tables in memory.

## Versions and other databases {#lstore-databases}

An L-Store database numbers its commits 1, 2, 3, and so on, across all of its tables, and every version stays readable. Read a table as it was at a version, or at a version you named with a snapshot:

```wvlet
from orders at version 120         -- the rows of version 120

create snapshot month_close        -- name the current version
from orders at snapshot month_close

create table orders_test clone orders at version 120   -- a new table with those rows, no data copied
```

`from system.tables`, `system.columns`, `system.partitions` (data files), `system.snapshots`, and `system.commits` read the database's own catalog, and take `at version` too.

A session can open more databases by path, each under an alias. `import` brings one that exists into scope, and `create database` makes a new one:

```wvlet
import 'data/prod' as prod
create database 'scratch' as dev

from prod.main.orders as o
join dev.main.labels as l on o.id = l.id
save to dev.main.labeled_orders

use database prod                  -- prod is now the current database (or just: use prod)
from orders at version 120         -- prod.main.orders as of version 120
```

- `create database '<path>' as <alias> if not exists` creates the database when the folder has none and imports it otherwise, so the same script works on its first run and every later one. Without `if not exists`, `create database` fails when the folder holds a database, and `import` fails when it doesn't.
- `import` gives a database a name, and `use` switches to a name that exists: `use database prod`, `use connector c`, `use schema s`, `use branch b`, or `use device gpu`. The short form `use prod` works too.
- An alias can't be a connector name of the profile, a device (`gpu`, `cpu`), or another catalog (`system`, `tpch`, `tpcds`, the connector's own catalog): the first part of `<alias>.main.<table>` would be ambiguous, so `import` and `create database` report an error and you pick another alias.
- Name an imported database's tables `<alias>.main.<table>`. After `use database prod`, `orders` and `main.orders` name `prod.main.orders`; `use database <connector catalog>` (`use database wvlet` by default) returns to the connector's own tables. `use database nope` fails with `CATALOG_NOT_FOUND` when no database is imported as `nope`.
- A database has no version of its own: read a table of it at a version with `from prod.main.orders at version 120`.
- `from system.catalogs` lists the imported databases with their path, version, and whether each is current.
- `import` and `create database` work whichever connector is active. While Trino or Snowflake is active, the database opens on the profile's Wvlet engine (its `wvlet` connector, or a default one), and a query that reads only `<alias>.main.<table>` runs there. A database imported on the engine stays readable after `use <connector>`. DuckDB keeps attaching `import '<file>' as x` itself.
- A query joining an imported database with tables of the active Trino or Snowflake connector runs on the Wvlet engine, which reads the connector's tables with a query of their own (see [Connectors](../usage/connectors.md)).
- A write never spans two databases, and a clone stays in its source's database.
- Saving to an alias that isn't imported is an error.

### Branches {#lstore-branches}

A branch is a writable copy of the connector's database that costs nothing to make: it shares the data files and the history up to the version it starts from, and its own commits stay off `main`. Use it as a sandbox, for example for an agent, and drop it when you are done. Branches aren't merged back.

```wvlet
create branch exp                  -- from the current branch at its latest version
create branch old at version 120   -- or from an older version
use branch exp                     -- reads and writes now go to exp

from 'raw/orders.parquet'
save to orders                     -- main doesn't see this

from orders at branch main         -- read main without switching
use branch main
show branches                      -- name, parent, fork_version, version, current
drop branch exp
```

- Versions keep counting on a branch: one started at version 120 commits 121, 122, and so on, independent of `main`'s.
- `drop branch` refuses `main`, the branch the session uses, and a branch that other branches start from.
- `from system.tables at branch exp` reads a branch's catalog.

### Builds commit at one version {#lstore-builds}

`wvlet build` on an L-Store database commits all the models it builds together, at one version, when the build ends. If a model fails, none of them is published, and readers keep seeing the previous build.

`at version` works in SQL files as `FOR VERSION AS OF 120`, which Trino also reads. Snapshots, clones, branches, and imported L-Store databases run on the wvlet engine only; `use database`, writes, and snapshots of an imported database need the Wvlet engine to be the active connector.

### Commit several tables at once {#transactions}

A `transaction { … }` block makes all of its writes visible together, at one version of the database:

```wvlet
transaction {
  from 'raw/orders.parquet'
  save to orders

  from orders
  group by order_date
  agg _.count as n
  save to daily_orders

  -- an audit: it reads the block's own writes, and a failure publishes nothing
  from daily_orders
  test _.size should not be 0
}
```

- Statements in the block read the database as of the version the block started on, plus the block's own writes. Other sessions see none of them until the block ends.
- A failed `test` or an error discards every write of the block. This is the write-audit-publish pattern: put the checks at the end of the block.
- If another session commits a conflicting change first, for example a `save to` of the same table, the block runs again on the new version, up to 3 times, before it reports `COMMIT_CONFLICT`. An `append to` conflicts only with a dropped table.
- A block writes to one L-Store database, and blocks don't nest. `import '<path>' as x`, `create database`, `use database x` (or `use x`), and `create snapshot` can't run inside a block.
- In SQL files, write `BEGIN; … COMMIT;`, or end with `ROLLBACK;` to discard the writes.
- Compiled for DuckDB or Snowflake, the block becomes `BEGIN TRANSACTION; … COMMIT;`. Other SQL targets reject it, and `wvlet run` runs it only on the wvlet engine.

## Define and change tables

Declare columns, defaults, and constraints, and every write to the table checks them:

```wvlet
table accounts = {
  id: int primary key
  email: string unique not null
  status: string = 'active'
  note: string
}

create table accounts

-- status gets its default
append to accounts (id, email) {
  from [[1, 'alice@example.com']] as t(id, email)
}
```

Change the columns with `reshape` (or SQL `alter table`), keeping the rows:

```wvlet
reshape accounts {
  add signup_date: date      -- NULL in existing rows
  rename status as state
  cast id as long            -- change a column's type
  exclude note               -- drop a column (not one in a key)
  set state not null         -- existing rows must have a state
  set state = 'active'       -- default for new rows
}

rename table accounts to members
truncate members
drop table members
```

- `create table t if not exists` keeps an existing table, and `create or replace table t` starts over.
- `create schema s` and `save to s.t` group tables under a schema.

## Next

- [Table and File Reference](wvlet-engine-tables-reference.md): connector properties, formats, remote access, and Iceberg support.
- [Sample Data](wvlet-engine-sample-data.md): TPC-H and TPC-DS tables with no setup.
- [Table Keys](wvlet-engine-table-keys.md): declare the keys of your Parquet files for faster joins.
