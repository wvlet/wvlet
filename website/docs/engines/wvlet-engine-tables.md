---
sidebar_label: Tables and Files
description: "Query Parquet, Iceberg, JSON, and CSV files in place, name them as tables, save results, and keep tables across sessions in an L-Store database or as Iceberg tables."
---

# Tables and Files

Wvlet queries your files where they are, with no database to install and nothing to load first. You can save results as files, as open [Apache Iceberg](https://iceberg.apache.org/) tables that DuckDB, Spark, Trino, and pyiceberg read, or as tables in a versioned database folder. These queries run on the in-process [Wvlet engine](wvlet-engine.md), the default of `wvlet run` and the shell.

## Where a table lives

Every query starts with `from`, and the name or path after it says where the data lives. There are three places, and one query can read from more than one:

| Where | You write | Lasts | Choose it when |
| --- | --- | --- | --- |
| **A file or folder** (Parquet, Iceberg, JSON, CSV), local or remote | `from 'data/orders.parquet'` | As long as the file | The data already exists as files, or you want results other tools can open |
| **A table the Wvlet engine keeps** | `from orders` | The session, or across sessions in a [database folder](#persistent-tables) | Later queries build on the result: append, update, or delete rows, or read earlier versions |
| **A table in a connector's database** (DuckDB, Trino, Snowflake) | `from orders` with that connector's profile | As long as that database keeps it | The data already lives in a database; see [Run Wvlet Anywhere](./index.md) |

- Start with files. They need no setup, and most data tools can read them.
- Save to a named table when later queries build on the result. A session table is gone when the session ends. A [database folder](#persistent-tables) keeps it across sessions, along with its earlier versions.
- Use a connector when the data is already in a database. The same write statements ([Managing Tables and Schemas](../syntax/table-management.md)) compile to that database's SQL.

The rest of this page follows that order: query files, name them, save results, keep tables, and declare their columns. The other pages of this section go deeper:

| Page | Read it to |
| --- | --- |
| [Save Tables in a Database](../usage/databases.md) | Try a versioned database in five minutes |
| [L-Store](wvlet-engine-lstore.md) | Use versions, snapshots, branches, and transactions, and run a database |
| [Managing Tables and Schemas](../syntax/table-management.md) | Create, write, change, and drop tables, with every statement's options |
| [Table Keys](wvlet-engine-table-keys.md) | Declare the keys of Parquet files for faster joins |
| [Sample Data](wvlet-engine-sample-data.md) | Query TPC-H and TPC-DS tables with no files |
| [Table and File Reference](wvlet-engine-tables-reference.md) | Look up connector properties, file formats, remote access, and Iceberg support |

## Query a file

Put a path in `from`:

```bash
wvlet run "from 'data/orders.parquet' group by o_orderstatus agg _.count"
```

The path can be a Parquet, JSON, or CSV file, a folder of Parquet files (including Hive partitions), or an Iceberg table. Relative paths resolve against the working folder, which `-w` sets. To run a query file, use `wvlet run -f report.wv`.

With no data at hand, query the [built-in sample data](wvlet-engine-sample-data.md):

```bash
wvlet run "from tpch.tiny.orders group by o_orderstatus agg _.count"
```

A query that reads only local files runs on the Wvlet engine even when you use a Trino or Snowflake profile.

### Remote files

Read a Parquet, CSV, or JSON file, or an Iceberg table, on https or S3 by its path:

```wvlet
from 'https://data.example.com/orders.parquet'
from 's3://bucket/sales/orders.parquet'
from 'https://raw.githubusercontent.com/mwaskom/seaborn-data/master/tips.csv'
from 's3://bucket/warehouse/orders'
```

S3 uses your AWS credentials (environment, profile, SSO, or role), so no keys go in a Wvlet profile. See [Remote files](wvlet-engine-tables-reference.md#remote-files) for S3-compatible services, public buckets, and limits.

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

Each file and sub-folder of `dataDir` becomes a table: `orders.parquet` is `orders`. `tables` names individual paths. These tables are read-only: `append to`, `update`, and `delete` on them are errors. So is `save to` when the connector sets `warehouse`, `lstore`, or `lstoreSchemas`; without them, it makes a session table that hides the file's table until the session ends. Saving to a file's path still replaces the file.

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

To turn Parquet files into an Iceberg table, save to a folder with `format: 'iceberg'`. No warehouse, catalog, or profile is needed:

```wvlet
-- Create a table from a Parquet file or folder, partitioned by country
from 'data/events.parquet'
save to 'lake/events' with format: 'iceberg', partition_by: 'country'

-- Add rows in a new snapshot
from 'data/events_today.parquet'
append to 'lake/events'

-- Read the latest data
from 'lake/events'
```

To read an earlier version, name its metadata file:

```wvlet
from 'lake/events/metadata/v1.metadata.json'
```

- `save to` with `format: 'iceberg'` on an existing Iceberg table replaces its rows and columns in a new snapshot. When the folder is also a warehouse table or a table registered in the profile, the next statements read it with the new rows, columns, and constraints.
- DuckDB, Spark, Trino, and pyiceberg can read the table. The engine also reads Iceberg tables that other tools wrote, but it doesn't write to tables owned by a catalog.
- The folder must be local. The engine reads Iceberg tables on S3 and https but doesn't write them there. It does [write single files on S3](wvlet-engine-tables-reference.md#write-files-on-s3). *Not released yet: newer than 2026.12.3 (writing files on S3).*

See [Iceberg compatibility](wvlet-engine-tables-reference.md#iceberg-compatibility) for the supported features.

### To a table

Save to a name to build on a result in later queries, then add or remove rows:

```wvlet
from 'data/orders.parquet'
where o_orderstatus = 'F'
save to finished_orders

-- Add rows
from 'data/orders_today.parquet'
where o_orderstatus = 'F'
append to finished_orders

-- Remove rows
from finished_orders
where o_totalprice < 100
delete
```

`append to` matches columns by name, or fills the columns you list in order, as in `append to t (c1, c2)`. To insert new keys and update existing rows, use [`append to ... on <key>`](../syntax/table-management.md#keyed-append-insert-or-update). [Managing Tables and Schemas](../syntax/table-management.md) covers the other write statements.

## Keep tables across sessions {#persistent-tables}

Tables last for the session by default. To keep them, give the `wvlet` connector a folder in one of two forms:

| Property | Tables are kept as | Choose it to |
| --- | --- | --- |
| `"lstore": "<folder>"` | An [L-Store](wvlet-engine-lstore.md) database: every commit is a numbered version | Read earlier versions, use snapshots and branches, or commit several tables at once |
| `"warehouse": "<folder>"` | One Iceberg table per table at `<warehouse>/<schema>/<table>` | Let other Iceberg engines read the tables directly |

```json
"properties": { "lstore": "data/mydb" }
```

The next session sees your tables, and each write is atomic. `main` is the default schema.

- With `"lstoreSchemas": "<folder>"`, each schema has its own L-Store database at `<folder>/<schema>`. The first write to a table of a new schema, such as `create table marts.t`, creates its database.
- `wvlet build` and `wvlet flow run` keep their tables this way in `target/lstore`, unless the connector sets `lstore`, `lstoreSchemas`, or `warehouse`.
- You can also open a database in a script with `create database` and `import database`, without a profile. [Save Tables in a Database](../usage/databases.md) walks through it.
- Iceberg keeps the data of earlier versions. To limit the disk use of a warehouse, set `keepSnapshots`, such as `"keepSnapshots": 10`. An L-Store database [expires old versions](wvlet-engine-lstore.md#retention-and-expiry) by itself.
- The browser playground keeps tables in memory.

:::caution
These operations delete data permanently:

- `drop table` deletes a warehouse table's folder, and `drop schema` the schema's folder, with any other files you put there. A schema that still holds tables or [workspaces](./wvlet-engine-lstore.md#workspaces), or whose own database has other [branches](./wvlet-engine-lstore.md#branches), is dropped only `with cascade: true`. Dropping a table registered from files leaves the files in place.
- `keepSnapshots` deletes data files that only older snapshots use.
- `rename table` on a warehouse table keeps only the current snapshot, so you can no longer read earlier ones.
:::

### Versioned tables (L-Store) {#lstore-databases}

In an L-Store database, earlier versions stay readable:

```wvlet
from orders at version 120
create snapshot month_close
create branch exp
```

[L-Store](wvlet-engine-lstore.md) covers versions, snapshots, clones, branches, `transaction` blocks, builds that commit at one version, and opening other databases with `import` and `use`.

## Define and change tables

Declare a table's columns, defaults, and constraints, and every write to the table checks them. `reshape` changes the columns and keeps the rows:

```wvlet
table accounts = {
  id: int primary key
  email: string unique not null
  status: string = 'active'
}

create table accounts

reshape accounts {
  add signup_date: date      -- NULL in existing rows
  rename status as state
}
```

[Managing Tables and Schemas](../syntax/table-management.md) covers declarations, `create table`, `reshape`, `rename table`, `truncate`, `drop table`, and schemas.
