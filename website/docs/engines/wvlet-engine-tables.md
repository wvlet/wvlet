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

- `save to` with `format: 'iceberg'` on an existing Iceberg table replaces its rows in a new snapshot. When the folder is also a warehouse table or a table registered in the profile, the next statements read it with the new rows, columns, and constraints.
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

To keep tables in an L-Store database instead, set `"lstore": "<folder>"` in place of `warehouse`. See [Versioned tables](#lstore-databases).

With `"lstoreSchemas": "<folder>"`, each schema has its own L-Store database at `<folder>/<schema>`: the connector's schema and the existing ones open with the session, and the first write to a table of a new schema (`create table marts.t ...`) creates its database. `wvlet build` and `wvlet flow run` keep their tables this way in `target/lstore` unless the connector sets `lstore`, `lstoreSchemas`, or `warehouse`. The browser playground keeps tables in memory.

## Versioned tables (L-Store) {#lstore-databases}

With `"lstore": "<folder>"`, every commit is a numbered version of the database, and earlier versions stay readable:

```wvlet
from orders at version 120
create snapshot month_close
create branch exp
```

[L-Store](wvlet-engine-lstore.md) covers versions, snapshots, clones, branches, `transaction` blocks, builds that commit at one version, opening other databases with `import` and `use`, and which engines run each feature.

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

- [L-Store](wvlet-engine-lstore.md): versioned tables, branches, and transactions.
- [Table and File Reference](wvlet-engine-tables-reference.md): connector properties, formats, remote access, and Iceberg support.
- [Sample Data](wvlet-engine-sample-data.md): TPC-H and TPC-DS tables with no setup.
- [Table Keys](wvlet-engine-table-keys.md): declare the keys of your Parquet files for faster joins.
