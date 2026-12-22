---
description: "Wvlet statements and scripts: separate statements with semicolons, write comments, repeat statements with for loops, list catalogs with show, and inspect queries with describe, explain, and debug."
sidebar_label: Statements and Scripts
---

# Statements and scripts

A `.wv` file, or a line typed in the `wvlet` shell, holds statements. A query is one kind of statement. Others define names (`val`, `model`, `def`), write tables (`save to`, `append to`), list the catalog (`show tables`), or repeat other statements (`for`). This page covers how statements fit together in a script, and the statements that help you explore and debug.

```wvlet run
val region_id = 1;

from nation
where n_regionkey = region_id
select n_name;

from region
where r_regionkey = region_id
```

## Separate statements with semicolons

End a statement with `;` when another statement follows it. In the `wvlet` shell, `;` also runs what you typed. Statements run in order, and a statement sees the names defined before it, such as a `val` or a result named with `select as`.

A file can mix definitions, queries, and writes:

```wvlet
-- Definitions
val cutoff = '2024-01-01':date

model recent_orders = {
  from orders
  where o_orderdate >= cutoff
}

-- A write
from recent_orders
save to recent_orders_snapshot;

-- A query
from recent_orders_snapshot
count
```

[Managing Tables and Schemas](./table-management.md) covers the statements that write tables, and [Naming and Reusing Queries](./data-models.md) covers definitions.

## Write comments

`--` starts a comment that runs to the end of the line. Because a Wvlet query puts one operator on each line, a comment can explain each step:

```wvlet
-- This is a single-line comment
from customers
where age > 18  -- Filter for adults only
-- Another comment
select name, email
```

A comment between `---` lines is a documentation comment. It supports Markdown and documents the model that follows; see [Document a model](./data-models.md#document-a-model).

## Repeat statements with for {#for-loops}

A `for` loop repeats a block of statements once per value. Use it when the same steps apply to several tables, dates, or tenants, instead of copying the block:

```wvlet
for d in ['2026_09_01', '2026_09_02', '2026_09_03'] {
  from s`events_${d}`
  where status = 'ok'
  group by user_id
  agg _.count as cnt
  add d as dt
  append to daily_summary
}
```

The loop variable behaves like a `val` that is visible only inside the loop body. You can use it in expressions, in `s"..."` strings, and in backquote-interpolated table names, including `save to` and `append to` targets. An interpolated name can do integer arithmetic, so a pass can read the table that the previous pass saved: `` from s`pass_${i - 1}` ``.

The values can come from an array, a `val` holding an array, an array computed by a function such as `range(1, 4)` (integers from 1 up to, but not including, 4), or a parenthesized query. A computed array or a query is evaluated once before the loop starts. For a single-column query, the loop variable is bound to each value. For a query with several columns, it is bound to each row, and the body reads the columns as fields (`p.dt`):

```wvlet
val regions = ['us', 'eu', 'jp']

for r in regions {
  from sales
  where region = r
  save to s`sales_${r}`
}

-- Iterate over a range of integers: 1, 2, 3
for i in range(1, 4) {
  from s`shard_${i}`
  append to all_shards
}

-- Iterate over values discovered at run time
for t in (from tenants where active select tenant_id order by tenant_id) {
  from s`tenant_${t}`.orders
  agg _.count as orders
  add t as tenant_id
  append to order_counts
}

-- Iterate over rows: each column is a field of the loop variable
for p in (from partitions select dt, region) {
  from events
  where dt = p.dt and region = p.region
  save to s`events_${p.dt}_${p.region}`
}
```

To stop early, add `until (<query>)`. After each iteration the query runs, with the loop variable bound and the iteration's writes visible, and the loop ends once it returns a row. Reaching the last value without a stop is not an error. This repeats a step until it converges, up to a cap:

```wvlet
-- At most 20 passes; stop after the first pass that changed nothing
for i in range(1, 21) until (from passes where pass = i and changed = 0) {
  run flow merge_pass(pass = i)
}
```

`wvlet compile` can't check the condition without running the queries, so it generates every iteration of a loop over constant values and warns.

Iterations run one after another in order, and an error stops the loop. The body can contain any statements, including `test` assertions (checked on every iteration; expected values must be constants, not the loop variable) and nested `for` loops.

:::tip
A `for` loop repeats statements, not rows. To transform the rows of a table, use relational operators such as `select` and `add`.
:::

## List tables, schemas, and catalogs

A catalog holds schemas, and a schema holds tables, so a full table name is `catalog.schema.table`, as in `tpch.tiny.customer`. The `show` statements list each level. Like a query, each returns a relation, so `where` can filter it.

List the tables of the current schema:

```wvlet run
show tables
```

Add `in` to list the tables of another schema, and `where` to filter the table names. Every Wvlet engine session has the [sample data](../engines/wvlet-engine-sample-data.md) tables of TPC-H and TPC-DS:

```wvlet
show tables in tpch.tiny
where name like 'p%'

┌──────────┐
│   name   │
│  string  │
├──────────┤
│ part     │
│ partsupp │
├──────────┤
│ 2 rows   │
└──────────┘
```

List the schemas of a catalog:

```wvlet
show schemas in tpch

┌─────────┬────────┐
│ catalog │  name  │
│ string  │ string │
├─────────┼────────┤
│ tpch    │ tiny   │
│ tpch    │ sf1    │
│ tpch    │ sf10   │
│ tpch    │ sf100  │
│ tpch    │ sf1000 │
├─────────┴────────┤
│ 5 rows           │
└──────────────────┘
```

Without `in`, `show schemas` lists the schemas of the current catalog.

List the catalogs:

```wvlet
show catalogs

┌────────┐
│  name  │
│ string │
├────────┤
│ wvlet  │
│ tpch   │
│ tpcds  │
├────────┤
│ 3 rows │
└────────┘
```

On a database connector, these commands list the database's tables, schemas, and catalogs. `show models` lists the models that the working folder defines.

| Statement | Description | SQL equivalent |
| --- | --- | --- |
| `show tables` | List all tables in the current schema | `SHOW TABLES` |
| `show tables in schema` | List tables in a specific schema | `SHOW TABLES IN schema` |
| `show schemas` | List all schemas in the current catalog | `SHOW SCHEMAS` |
| `show schemas in catalog` | List schemas in a specific catalog | `SHOW SCHEMAS IN catalog` |
| `show catalogs` | List all available catalogs | `SHOW CATALOGS` |
| `show models` | List all available models | - |

## Inspect a query

These statements show what a query does without changing its result:

| Statement | Description | Use case |
| --- | --- | --- |
| `describe table`, `describe query`, `query describe` | Show the column names and types | Understanding output columns |
| `explain query` | Show the query plan | Query optimization |
| `explain analyze query` | Run the query and show each operator's rows and time | [Finding what is slow](#find-out-why-a-query-is-slow) |
| `explain sql"..."` | Explain raw SQL | SQL debugging |
| `debug { query }` | Run extra operators on the rows of a line, without changing the query's result | Debugging |

`describe` returns a relation, so `where` can filter it:

```wvlet run
from customer
describe
where column_name like '%name%'
```

`explain` prints the plan of a query instead of its result. On the Wvlet engine, it is the plan the engine would run, with the number of rows it expects from each operator. The engine still computes the scalar subqueries and shared CTEs that it needs to choose a plan. On other connectors, it is the logical plan, one operator per line, with the position of each in the source:

```wvlet
explain from nation where n_regionkey = 1
```

`debug { ... }` adds a side path at one line of a query. The operators inside the braces run on that line's rows, and their result is shown separately. The query then continues from the same rows, so its result doesn't change. In the [playground](../usage/playground.md), the **Debug** panel shows the rows of every `debug` block. A `test` inside a `debug` block checks that block's result; see [Test Syntax](./test-syntax.md).

```wvlet
from orders
debug {
  where o_totalprice > 400000
  count
}
group by o_orderstatus
agg _.count
```

### Find out why a query is slow

`explain analyze` runs a query on the Wvlet engine, drops its rows, and prints the plan with what each operator did:

```wvlet
explain analyze
from 'orders.parquet' as o
join 'customer.parquet' as c on o.o_custkey = c.c_custkey
where o.o_orderstatus = 'F'
group by c.c_mktsegment
agg _.count as n
```

```
Returned 5 rows in 871.2 ms: planning 688.8 ms, execution 182.4 ms
Operator time 237.9 ms on up to 18 thread(s), peak memory 9.6 MB
Operators run while planning (subqueries, statistics), not shown below: 1.0 ms (0.4%)

Scan[orders](columns=o_custkey,o_orderstatus filter=Compare(o_orderstatus,Eq,F) join_filter=o_custkey) -> [o_custkey:long, o_orderstatus:string]
    rows 1,500,000 (estimated 1,500,000), time 42.3 ms (17.8%), row groups 1 of 1 (7.2 MB)
↓ Filter((#1=lit(F:string)), keep=0) -> [o_custkey:long]
    rows 730,953 (estimated 730,953), time 25.5 ms (10.7%)
  Scan[customer](columns=c_custkey,c_mktsegment) -> [c_custkey:long, c_mktsegment:string]
      rows 150,000 (estimated 150,000), time 13.0 ms (5.4%), row groups 1 of 1 (0.7 MB)
  ↓ Morsel[parallelism=18] -> [c_custkey:long, c_mktsegment:string]
      rows 150,000 (estimated 150,000), time 1.1 ms (0.5%)
↙ HashJoin[Inner](#0 = #0) -> [o_custkey:long, c_custkey:long, c_mktsegment:string]
    rows 730,953 (estimated 730,953), time 119.5 ms (50.2%)
...
```

The data flows down: a line marked `↓` reads the line above it, and a line marked `↙` also reads the indented lines above it, such as the smaller side of a join. To read the numbers:

- **planning** includes reading the files' statistics and compiling on the first run. A later query on the same files in the same session plans faster.
- **rows** is what the operator returned, and `estimated` what the planner expected. A large difference early in the plan often explains a poor join order.
- **time** is the time the engine's threads spent in that operator alone, without its inputs. It adds up over threads, so the times sum to the operator time at the top, not to the elapsed time. Start with the largest percentage.
- **row groups** shows how much of a Parquet file a scan read. When a filter still reads every row group, sort the file by the filtered column when you write it, so that the engine can skip the others.

`explain analyze` works on queries over the Wvlet engine's own tables and files. It runs in the current process, even in a session that uses a cluster.

## Check results with test

A `test` statement checks the result of the query before it, such as its row count, columns, or values, and fails the run when the check fails. [Test Syntax](./test-syntax.md) covers the checks.
