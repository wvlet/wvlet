---
description: "Use wvlet compile to generate SQL for DuckDB, Trino, Snowflake, Hive, or BigQuery from Wvlet queries or .wv files, and run it with your own tools."
sidebar_label: SQL for Other Engines
---

# Generate SQL Queries

`wvlet compile` prints the SQL that a Wvlet query compiles to, without running it. Use it to read the SQL behind a query or to run the SQL with another tool. It is also how you use Wvlet with an engine that it has no connector for, such as BigQuery.

```bash
$ wvlet compile "from lineitem limit 10"
-- wvlet version=2024.9.10, src=01JC1T63TKWNRQ1BF57P3AW7Z2.wv:1
select *
from lineitem
limit 10
```

To check all `.wv` files of a folder instead, run `wvlet compile` [without a query](cli-reference.md#check-every-query-of-a-folder).

## Choose the SQL dialect

`wvlet compile` prints DuckDB SQL by default. Pass `-t` (`--target`) to choose another dialect:

| Engine | Option | Can `wvlet run` send the query itself? |
| --- | --- | --- |
| DuckDB | `-t duckdb` (default) | Yes, see [DuckDB](../engines/duckdb.md) |
| Trino | `-t trino` | Yes, see [Trino](../engines/trino.md) |
| Snowflake | `-t snowflake` | Yes, see [Snowflake](../engines/snowflake.md) |
| Hive | `-t hive` | Yes, see [Hive](../engines/hive.md) |
| BigQuery | `-t bigquery` | No, run the SQL with your BigQuery client |

```bash
$ wvlet compile -t trino "from orders group by region agg customer_id.count_approx_distinct as customers"
-- wvlet version=2026.12.0, src=01majpncepr6eap5ge9162wtr0.wv:1
select region, approx_distinct(customer_id) as customers
from orders
group by region
```

## Compile SQL from .wv file

It's also possible to compile a query from a file:

```wvlet title="query.wv"
execute sql"call dbgen(sf=0.01)"

from lineitem
group by l_returnflag
agg _.count as cnt
```

```bash
$ wvlet compile -f query.wv
-- wvlet version=2024.9.10, src=query.wv:1
call dbgen(sf=0.01)
;
-- wvlet version=2024.9.10, src=query.wv:3
select l_returnflag, count(*) as cnt
from lineitem
group by l_returnflag
;
```

If you use DuckDB, you can run the generated SQL through pipe:

```bash
$ wvlet compile -f query.wv | duckdb
┌─────────┐
│ Success │
│ boolean │
├─────────┤
│ 0 rows  │
└─────────┘
┌──────────────┬───────┐
│ l_returnflag │  cnt  │
│   varchar    │ int64 │
├──────────────┼───────┤
│ A            │ 14876 │
│ N            │ 30397 │
│ R            │ 14902 │
└──────────────┴───────┘
```

