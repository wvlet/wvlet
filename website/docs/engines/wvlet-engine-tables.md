---
sidebar_label: Tables and Files
description: "Register tables for the Wvlet engine, query the built-in TPC-H and TPC-DS catalogs, save results to tables and files, and persist tables as Iceberg in a warehouse folder."
---

# Tables and Files

The [Wvlet engine](wvlet-engine.md) reads files directly by path. This page covers naming tables, the generated benchmark catalogs, and writing results.

## Registering tables

Define a profile with a `wvlet` connector to reference tables by name. Its properties register tables:

- `dataDir`: a folder whose data files (`.parquet`, `.json`, `.jsonl`, `.csv`, `.tsv`, and their `.gz` variants) and sub-folders (Iceberg tables or folders of Parquet files) become tables named after the file name without its extension
- `tables`: an object mapping table names to paths

```jsonc title='~/.wvlet/profiles.json'
{
  "profiles": [
    {
      "name": "local-engine",
      "connectors": [
        {
          "name": "wvlet",
          "type": "wvlet",
          "properties": {
            // customer.parquet, orders.parquet, ... become tables customer, orders, ...
            "dataDir": "data",
            "tables": {
              "events": "logs/events.jsonl",
              "sales": "warehouse/sales"
            }
          }
        }
      ]
    }
  ]
}
```

```bash
wvlet run --profile local-engine "from orders join customer on o_custkey = c_custkey agg _.count"
```

Relative paths resolve against the working folder. The compiler sees the schemas of Parquet and Iceberg tables (read from file footers), so their column names are checked as for other engines. JSON and CSV tables are read only when a query scans them.

A folder of Parquet files may hold Hive partitions (`key=value/` sub-folders, as DuckDB's `COPY ... (partition_by ...)` writes them). The partition keys become columns after the files' columns. A key whose values are all integers is a `long` column, and one whose values are all `yyyy-MM-dd` dates is a `date` column, as DuckDB types them; other keys are strings, and `__HIVE_DEFAULT_PARTITION__` is NULL. A filter or a join on a partition key reads only the matching partitions. Join order counts the partitions a join on the key skips, so a small filtered dimension joined on a partition key filters the partitioned table early.

A folder's files may hold only some of its columns (columns added later, with the same types): a file without a column reads it as NULL. Local folders and Iceberg tables are read file by file in parallel, and an Iceberg table's manifest statistics skip the data files a filter excludes.

### Remote Parquet files

On the JVM, Native, and Node.js, the engine reads a single Parquet file on https or S3 by its path, in queries and in `tables`:

```wvlet
from 'https://data.example.com/orders.parquet'
from 's3://bucket/sales/orders.parquet'
```

- Public https needs no setup. Plain `http://` is read only from localhost. A URL with a query string (such as a presigned URL) is not supported yet.
- S3 uses the credentials the AWS CLI would use (environment, profile, SSO, or role). Keys are never read from a Wvlet profile.
- Connector properties override the AWS environment: `s3Region`, `s3Endpoint` (an S3-compatible service; also `AWS_ENDPOINT_URL_S3`), `s3PathStyle` (`endpoint/bucket/key` addresses, as MinIO needs), and `s3Anonymous` (no credentials, for public buckets).
- Only the needed byte ranges are read, so the server must support range requests.
- A file that changes while a query reads it fails the query, if the server sends an ETag, as S3 does. With no ETag or a weak one, a change is noticed only by its size or Last-Modified time.
- JSON and CSV files, and writing, are local only. Globs (`s3://bucket/dir/*.parquet`) and Iceberg `metadata.json` files on S3 are read by one thread.
- A [server](../usage/remote-server.md#remote-files) reads remote files only where its operator allows them.

### Declaring table keys

Parquet files carry no key information, so the engine can't tell a join on a composite primary key from a join on columns that merely share values. Declare keys in a sidecar JSON file and the join planner uses them to estimate multi-column joins: a join that covers a declared key of one side is estimated as a foreign key to that primary key, and a join on columns that are no key of either table as independent columns.

- `<name>.keys.json` next to `<name>.parquet` declares the keys of that file. `<name>.parquet.keys.json` works too.
- `_keys.json` inside a folder of Parquet files declares the keys of that folder table. A `_keys.json` in a `dataDir` may instead hold `{"tables": {"<table>": {...}}}`, the keys of each Parquet file in the folder by table name.

```json title='data/lineitem.keys.json'
{
  "primaryKey": ["l_orderkey", "l_linenumber"],
  "uniqueKeys": [["l_comment"]],
  "foreignKeys": [
    {"columns": ["l_partkey", "l_suppkey"], "references": "partsupp", "referencedColumns": ["ps_partkey", "ps_suppkey"]}
  ]
}
```

- `primaryKey` is one column list; `uniqueKeys` is a list of column lists. Both mean that no two rows share all the listed columns' values.
- `foreignKeys` are recorded but not yet used in planning.
- Declare every unique key of a table once you declare one: a join on columns outside every declared key is then taken to be a non-key join.
- The engine trusts the declared keys without checking them, and some rewrites rely on them: grouping by a declared key and other columns of its table may group by the key alone. A wrong declaration can therefore return wrong rows. Declaring `o_custkey` unique on `orders`, for example, merges the groups of different orders of a customer. Declare only keys the data satisfies, and remove a declaration that stops holding.
- A sidecar that can't be parsed, or a key naming a column the table doesn't have, is ignored with a warning. Tables made by `create table` keep their declared `primary key` / `unique` columns themselves.

### Built-in tpch and tpcds catalogs

Every session can read generated TPC-H and TPC-DS tables as `tpch.<schema>.<table>` and `tpcds.<schema>.<table>`, with no profile setting. The schema names the scale factor, as in Trino's tpch and tpcds connectors: `tiny` is 0.01, and `sf<n>` is n (`sf1`, `sf10`, `sf100`). Rows are generated only while a query scans them:

```bash
wvlet run "from tpch.sf1.lineitem group by l_returnflag agg _.count"
wvlet run "from tpcds.tiny.store_sales join tpcds.tiny.item on ss_item_sk = i_item_sk group by i_category agg _.count"
```

- `show tables in tpch.tiny` lists the 8 TPC-H tables and `show tables in tpcds.sf1` the 24 TPC-DS tables; every scale factor has the same tables.
- TPC-H goes up to `sf1000` and TPC-DS up to `sf10`; values differ from `dbgen` / `dsdgen`'s, as described below.
- Columns keep their TPC prefixes (`l_orderkey`), as in DuckDB's tables; Trino's tpch connector drops them unless `tpch.column-naming=STANDARD`.
- A table you register under the same qualified name takes precedence. To name the tables without a qualifier, use the profile properties below.

### TPC-H tables

`prepareTPCH: true` registers the eight TPC-H tables (`lineitem`, `orders`, `customer`, ...), generated while queries scan them, with no data files and no DuckDB. `tpchScaleFactor` sets the size (default 0.01, 60K line items; up to 1000). These are the same properties as the DuckDB connector's, so one profile works on both engines:

```jsonc title='~/.wvlet/profiles.json'
{
  "profiles": [
    {
      "name": "tpch",
      "connectors": [
        {
          "name": "wvlet",
          "type": "wvlet",
          "properties": { "prepareTPCH": true, "tpchScaleFactor": 1 }
        }
      ]
    }
  ]
}
```

```bash
wvlet run --profile tpch "from lineitem group by l_returnflag agg _.count"
```

- Rows, keys, and value domains follow the TPC-H specification, but the values aren't those of the reference `dbgen`, so query answers differ from the official ones. For benchmarks, generate Parquet files with DuckDB's `dbgen` and register them with `dataDir`.
- The tables are read-only, and a name that `dataDir` / `tables` also registers is an error.

### TPC-DS tables

`prepareTPCDS: true` registers the 24 TPC-DS tables (`store_sales`, `item`, `date_dim`, ...) the same way, sized by `tpcdsScaleFactor` (default 0.01, 29K store sales lines; up to 10):

```jsonc title='~/.wvlet/profiles.json'
{
  "profiles": [
    {
      "name": "tpcds",
      "connectors": [
        {
          "name": "wvlet",
          "type": "wvlet",
          "properties": { "prepareTPCDS": true, "tpcdsScaleFactor": 1 }
        }
      ]
    }
  ]
}
```

```bash
wvlet run --profile tpcds "from store_sales join item on ss_item_sk = i_item_sk group by i_category agg _.count"
```

- `date_dim`, `time_dim`, `customer_demographics`, `household_demographics`, and `income_band` equal those of DuckDB's `dsdgen`. The other tables have `dsdgen`'s columns, row counts, keys, NULL shares, and order structure (ticket lines sharing a customer, returns matching their sale), but random values drawn from the literals the TPC-DS queries filter on, so answers differ from the official ones.
- 96 of the 99 TPC-DS queries return rows where they do on `dsdgen`'s tables at scale factor 0.1.
- TPC-H and TPC-DS both have a `customer` table, so a connector can register only one of them.

## Saving results

`save to <table>` keeps a query result as a table, and `append to` and `delete` change it. Without a [warehouse](#persistent-tables), tables live in memory for the rest of the session:

```wvlet
from 'data/orders.parquet'
where o_orderstatus = 'F'
save to finished_orders

-- Add rows; `append to` a table that doesn't exist creates it
from 'data/orders_today.parquet'
where o_orderstatus = 'F'
append to finished_orders

-- Insert-or-update by key: rows with a matching o_orderkey update the existing rows
append to finished_orders on o_orderkey {
  from 'data/order_fixes.parquet'
}

-- Remove rows
from finished_orders
where o_totalprice < 100
delete
```

Appended rows map to the table's columns by position, or to the columns listed in `append to t (c1, c2)` (the others get their declared default, or NULL), and are cast to the column types. A keyed `append to t on k` matches columns by name, as SQL `MERGE` does: matched rows get the new values of the query's columns, and rows with a NULL key always insert. Tables registered from files (`dataDir`, `tables`) are read-only: writing to them reports an error instead of changing the files.

## Creating tables

`create table` makes an empty table from a `table` declaration, including column defaults and `not null`, `primary key`, and `unique` constraints, which every write to the table checks:

```wvlet
table accounts = {
  id: int primary key
  email: string unique not null
  status: string = 'active'
}

create table accounts
-- Fills status with its default
append to accounts (id, email) {
  from [[1, 'alice@example.com']] as t(id, email)
}

truncate accounts
drop table accounts
```

- `create table t if not exists` keeps an existing table, and `create or replace table t` starts over; a plain `create table` of an existing table is an error
- `append to` a declared table that doesn't exist yet creates it from the declaration first
- `create schema s` and `save to s.t` group tables under a schema; `drop schema s with cascade: true` drops them, and `drop schema s` of a schema that still holds tables is an error
- `drop table` of a table registered from files only unregisters it; the files stay as they are

## Changing tables

`reshape` (or SQL `alter table`) changes a table's columns, keeping its rows:

```wvlet
reshape accounts {
  add signup_date: date      -- NULL in existing rows
  rename status as state
  cast id as long            -- change a column's type
  exclude email              -- drop a column
  set state not null         -- existing rows must have a state
  set state = 'active'       -- default for rows appended without it
  drop state not null
  drop state default
}

rename table accounts to members
```

Tables registered from files can't be changed.

## Persistent tables

Give the connector a `warehouse` folder to keep tables across sessions, as a DuckDB database file does. Every table written by name (`create table`, `save to t`, `append to t`) goes there and is read back by the next session:

```jsonc title='~/.wvlet/profiles.json'
{
  "name": "wvlet",
  "type": "wvlet",
  "properties": {
    "warehouse": "warehouse"
  }
}
```

- Each table is an [Iceberg](#iceberg-tables) table at `<warehouse>/<schema>/<table>`: tables of the default schema `main` are under `warehouse/main/`, and `create schema s` makes the `warehouse/s/` folder. DuckDB, Spark, Trino, and pyiceberg read the tables too
- Every write is one atomic Iceberg commit: `save to t` and `truncate t` replace the rows in a new snapshot (`save to` may change the columns), `append to t` adds a snapshot, and `delete` and `append to t on k` rewrite only the data files holding the rows they change (copy-on-write). Column statistics in the manifests let reads, deletes, and keyed appends skip data files that can't hold a matching row
- `reshape` / `alter table` change the table's metadata only when Iceberg allows it (adding a column without a default, dropping or renaming a column, widening `int` to `long` or a decimal's precision, defaults, dropping `not null`); other changes rewrite the table in one snapshot
- `rename table t to u` moves the table's folder and rewrites its metadata for the new location, so other engines read it there. It keeps only the current snapshot, so time travel to older snapshots ends; a table with Iceberg branches or tags other than `main` can't be renamed
- Every commit adds an Iceberg snapshot, and old snapshots keep their data files. Set `keepSnapshots` to keep only the newest snapshots: after each commit, older ones are expired and the files only they reference are deleted. Unset, every snapshot is kept

  ```jsonc
  "properties": { "warehouse": "warehouse", "keepSnapshots": 10 }
  ```
- Declared defaults and `not null` / `primary key` / `unique` constraints are kept in the table's properties and checked by later sessions too
- `drop table` deletes the table's folder, and `drop schema s with cascade: true` the schema's
- A name that is both a warehouse table and a `dataDir` / `tables` entry is an error when the session starts. Tables registered from files stay read-only
- Without `warehouse`, tables are in memory only (like DuckDB's `:memory:`). The browser playground always keeps tables in memory

## Writing files

`save to '<path>'` writes a query result to a file, and `append to '<path>'` adds rows to it (creating the file when it doesn't exist). The extension selects the format:

| Extension | Format |
|-----------|--------|
| `.parquet` | Parquet |
| `.csv`, `.tsv` | CSV / TSV with a header row |
| `.json`, `.jsonl`, `.ndjson` | Newline-delimited JSON |

The same writers serve `save to '<path>'` on engines that can't write local files (Trino, Snowflake): the result streams from the engine page by page into the file, in any format above.

```wvlet
from 'data/orders.parquet'
where o_orderstatus = 'F'
save to 'out/finished_orders.parquet' with compression: 'zstd'

from 'data/orders_today.parquet'
where o_orderstatus = 'F'
append to 'out/finished_orders.parquet'
```

Options for `save to ... with`:

- `format`: `parquet`, `csv`, `tsv`, or `json`, overriding the extension
- `compression` (Parquet): `snappy`, `zstd`, `gzip`, `brotli`, `lz4`, or `uncompressed`
- `header` (CSV, default `true`) and `delimiter` (CSV)

Appended rows map to the file's columns by position. CSV, TSV, and JSON lines files get the new rows added at the end, leaving the existing text as is; Parquet files are rewritten with the new rows cast to the file's column types, through a temporary file so a failed append keeps the original. Files are written to local paths only; writing to `s3://` or other remote paths isn't supported yet.

## Iceberg tables

The engine reads and writes [Apache Iceberg](https://iceberg.apache.org/) tables in local folders, on every platform, with no Spark or DuckDB. A folder is an Iceberg table when it has a `metadata/` folder holding `.metadata.json` files.

```wvlet
-- Create a table (snapshot 1), partitioned by country
from 'data/events.parquet'
save to 'warehouse/events' with format: 'iceberg', partition_by: 'country'

-- Add a snapshot
from 'data/events_today.parquet'
append to 'warehouse/events'

-- Read the current snapshot, or the one a metadata file records
from 'warehouse/events'
from 'warehouse/events/metadata/v1.metadata.json'
```

- `save to '<dir>' with format: 'iceberg'` creates a table in a new or empty folder. Options: `partition_by` (comma-separated identity partition columns) and `compression`. On an existing Iceberg table, `save to` commits a snapshot that replaces every row: the schema follows the result, and the table keeps its partition spec unless `partition_by` is given or the result drops a partition column. Older snapshots stay readable from their `metadata/vN.metadata.json` files. A non-empty folder that isn't an Iceberg table is an error
- `append to '<dir>'` commits the rows as a new snapshot, mapped to the table's columns by position and cast to their types. A table made by `create table` checks the rows against its `not null`, `primary key`, and `unique` constraints, as an append by name does. It works on tables committed as `metadata/vN.metadata.json` (as the wvlet engine and Hadoop-catalog writers create them); a table that a catalog owns, such as one written by pyiceberg or a REST catalog, is read-only. `append to` a folder that isn't an Iceberg table is an error, since `append to` can't name the format
- Reads cover partitioned tables, format versions 1 to 3, and schema evolution (promoted, added, dropped, and renamed columns, matched by Iceberg field ID). Position deletes, deletion vectors, and equality deletes are applied, so rows deleted merge-on-read don't appear. Tables with ORC data files or encryption aren't supported and report an error
- The engine never deletes table files; a failed commit removes only the files it wrote
