---
description: "Run your existing SQL on the Wvlet engine, convert queries to flow style with wvlet to_wvlet, and map each SQL clause to its Wvlet operator."
sidebar_label: Coming from SQL
---

import MovedAnchors from '@site/src/components/MovedAnchors';

<MovedAnchors map={{
  'sql-to-wvlet': '/docs/book/thinking-in-flows#reading-sql-in-flow-order',
  'change-columns-without-listing-them-all': '/docs/book/thinking-in-flows#change-the-columns-you-need-and-keep-the-rest',
}} />


# Coming from SQL

Wvlet runs your SQL as it is, so you can keep your queries and move to flow style one query at a time. This page shows how to run `.sql` files, convert a query with `wvlet to_wvlet`, and read each SQL clause as a Wvlet operator.

## Run your SQL as it is

Save a query in a `.sql` file and run it with `wvlet run -f`. It runs on the Wvlet engine, like a `.wv` file:

```sql title="regions.sql"
select n_regionkey, count(*) as n
from tpch.tiny.nation
group by n_regionkey
having count(*) > 4
order by n_regionkey
```

```bash
wvlet run -f regions.sql
```

- Pass a `.sql` file with `-f`. A query given on the command line is read as Wvlet, so keep SQL in files.
- `wvlet compile -f regions.sql -t trino` prints the query for another engine, and `-t duckdb`, `-t trino`, or a profile runs it there; see [Generate SQL](../usage/cli.md) and [Connectors](../usage/connectors.md).
- JDBC tools such as DBeaver send SQL to the engine through the [JDBC driver](../bindings/jdbc.md).
- In the [playground](../usage/playground.md), switch the editor to **SQL** to run SQL and see each query's Wvlet translation.

## Convert a query to flow style

`wvlet to_wvlet` prints the Wvlet form of a SQL query. For the file above:

```bash
wvlet to_wvlet -f regions.sql
```

```wvlet
from tpch.tiny.nation
group by n_regionkey
where count(*) > 4
select n_regionkey, count(*) as n
order by n_regionkey
```

The output keeps SQL's functions and aliases, so it runs as is. Tidy it by hand afterwards, for example `count(*)` to `_.count`, or by dropping table aliases.

## Read SQL clauses in flow order

A SQL query starts with `SELECT`, but runs from `FROM`. A Wvlet query is written in the order it runs: start with `from`, then add one operator per line, and choose columns with `select` at the end, if at all. Each line works on the result of the line above.

This SQL query counts large orders per customer:

```sql
with big_orders as (
  select o_custkey, o_totalprice
  from orders
  where o_totalprice > 300000
)
select c.c_name, count(*) as orders
from big_orders b
join customer c on b.o_custkey = c.c_custkey
group by c.c_name
order by orders desc, c.c_name
limit 5
```

The same query in Wvlet:

```wvlet run
with big_orders as {
  from orders
  where o_totalprice > 300000
}
from big_orders
join customer on o_custkey = c_custkey
group by c_name
agg _.count as orders
order by orders desc, c_name
limit 5
```

- `with ... as { ... }` names a subquery, like a CTE.
- `group by c_name` keeps the grouping key, and `agg` adds aggregates to it, so you don't repeat the key in a `select`.
- `_.count` counts the rows of each group, the same as `count(*)`.

## Map each SQL clause to an operator

[Thinking in flows](../book/thinking-in-flows.md#reading-sql-in-flow-order) explains why Wvlet writes clauses in the order they run, and has a table that maps each SQL clause to its Wvlet operator. The playground's [Coming from SQL](pathname:///playground/#example=03_sql/01_sql_to_wvlet.sql) page shows more SQL queries next to their Wvlet form.
