---
description: "Run Wvlet queries on DuckDB with -t duckdb or a duckdb profile: query Parquet files directly by path or URL, open .duckdb files, and call DuckDB's own functions."
---

# DuckDB

Run Wvlet queries on an in-process DuckDB. Wvlet compiles each query to DuckDB SQL. The built-in [Wvlet engine](wvlet-engine.md) already queries Parquet, Iceberg, JSON, and CSV files, so choose DuckDB when you need something of its own:

- `sql"..."` and `execute` statements
- `.duckdb` database files
- DuckDB extensions, and table functions such as `read_csv(...)`
- `view` models of `wvlet build`

## Run a query on DuckDB {#usage-examples}

Add `-t duckdb` to `wvlet run`, `wvlet repl`, `wvlet build`, or `wvlet flow run`. Without it, or a DuckDB profile, they use the Wvlet engine. `wvlet compile` is the exception: it generates DuckDB SQL by default.

```bash
$ wvlet repl -t duckdb
wv> from 'https://shell.duckdb.org/data/tpch/0_01/parquet/customer.parquet'
  | group by c_mktsegment
  | agg _.count
  | limit 5;
┌──────────────┬──────────────┐
│ c_mktsegment │ count_star() │
│    string    │     long     │
├──────────────┼──────────────┤
│ MACHINERY    │          288 │
│ HOUSEHOLD    │          294 │
│ AUTOMOBILE   │          302 │
│ FURNITURE    │          279 │
│ BUILDING     │          337 │
├──────────────┴──────────────┤
│ 5 rows                      │
└─────────────────────────────┘
```

There is nothing to install first with the JVM `wvlet` (Homebrew and the release packages): it downloads the DuckDB JDBC driver the first time you use DuckDB; see [Adding DuckDB or Snowflake](../usage/install.md#adding-duckdb-or-snowflake). The npm `wvlet` uses DuckDB's shared library from your system (`brew install duckdb`, or `WVLET_LIBDUCKDB`); see [npm](../usage/install.md#npm).

## Use a profile

To use DuckDB without typing `-t duckdb`, or next to other engines, add it to `~/.wvlet/profiles.json`:

```jsonc title='~/.wvlet/profiles.json'
{
  "profiles": [
    {
      "name": "duck",
      "connectors": [
        { "name": "duckdb", "type": "duckdb" }
      ]
    }
  ]
}
```

```bash
wvlet repl -p duck
```

The session starts in DuckDB's in-memory database (catalog `memory`, schema `main`), so its tables are gone when the session ends. To keep tables, for example those of `wvlet build`, set the database file of the profile with `"properties": { "path": "/data/shop.duckdb" }`, or open a database file in a query.

### Connector properties

| Property | Meaning |
| --- | --- |
| `path` | The database file (default: none, in memory) |
| `prepareTPCH`, `prepareTPCDS` | `true` makes the TPC-H or TPC-DS tables in the database (default: `false`) |
| `tpchScaleFactor`, `tpcdsScaleFactor` | Their scale factor (default: 0.01) |

Those of [federated queries](../usage/federated-queries-reference.md#connector-properties) work too.

## Open a .duckdb file

`import database` attaches a database file under a name:

```wvlet
import database 'archive.duckdb' as archive

from archive.events
where year = 2025
```

See [Attach other databases](../syntax/table-management.md#attach-other-databases) for read-only access and other databases that DuckDB can attach, such as PostgreSQL.

## Call DuckDB's own functions

To call DuckDB functions that Wvlet has no operator for, use a raw SQL block. This one generates the TPC-H tables:

```bash
# Generate TPC-H dataset with scale factor 0.01
wv> from sql"call dbgen(sf=0.01)";
┌─────────┐
│ Success │
│ boolean │
├─────────┤
├─────────┤
│ 0 rows  │
└─────────┘
wv> show tables;
┌────────────┐
│ table_name │
│   string   │
├────────────┤
│ customer   │
│ lineitem   │
│ nation     │
│ orders     │
│ part       │
│ partsupp   │
│ region     │
│ supplier   │
├────────────┤
│ 8 rows     │
└────────────┘
wv> from orders limit 5;
┌────────────┬───────────┬───────────────┬───────────────┬─────────────┬──────────>
│ o_orderkey │ o_custkey │ o_orderstatus │ o_totalprice  │ o_orderdate │ o_orderpr>
│    long    │   long    │    string     │ decimal(15,2) │    date     │     strin>
├────────────┼───────────┼───────────────┼───────────────┼─────────────┼──────────>
│          1 │       370 │ O             │     172799.49 │ 1996-01-02  │ 5-LOW    >
│          2 │       781 │ O             │      38426.09 │ 1996-12-01  │ 1-URGENT >
│          3 │      1234 │ F             │     205654.30 │ 1993-10-14  │ 5-LOW    >
│          4 │      1369 │ O             │      56000.91 │ 1995-10-11  │ 5-LOW    >
│          5 │       445 │ F             │     105367.67 │ 1994-07-30  │ 5-LOW    >
├────────────┴───────────┴───────────────┴───────────────┴─────────────┴──────────>
│ 5 rows                                                                          >
└─────────────────────────────────────────────────────────────────────────────────>
```

## Next steps

- [Run Wvlet Anywhere](./index.md): run the same query on another engine.
- [Federated Queries](../usage/federated-queries.md): join DuckDB tables with tables of other connectors.
