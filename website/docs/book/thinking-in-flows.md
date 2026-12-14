---
description: "The mental model behind every Wvlet query: each line takes a table and returns a new one, a line sees only the columns of the line above, and the order of lines decides the result. Includes how SQL clauses map to Wvlet operators."
sidebar_label: 3. Thinking in flows
---

# Thinking in flows

The query in the [previous chapter](./first-analysis.md) followed a few rules without explaining them. This chapter states those rules. They are short, and once you know them, you can predict what any Wvlet query does by reading it from top to bottom.

## Each line turns a table into a table

A Wvlet query starts with `from`, which reads a table. Each following line is an operator. An operator takes the table that the line above it returns, and returns a new table. The last line's table is the query's result.

Wvlet calls this style a *flow*: the data flows down the query one line at a time, as text flows through the commands of a Unix pipe. Because every line returns a table, you can stop a query at any line and run it, as you did with `count` and `limit` in the previous chapter.

A line break between operators is not required. `from tpch.tiny.nation where n_regionkey = 1 limit 3` is the same query as this one:

```wvlet run
from tpch.tiny.nation
where n_regionkey = 1
limit 3
```

## A line sees the columns of the line above

Every table that a line returns has its own columns. Follow the columns through the query from the previous chapter:

| Line | Columns of the table it returns |
| --- | --- |
| `from tpch.tiny.orders` | the 9 columns of `orders`, such as `o_custkey` and `o_totalprice` |
| `where o_orderdate.year = 1995` | the same 9 columns, with fewer rows |
| `join tpch.tiny.customer on o_custkey = c_custkey` | the 9 columns of `orders` and the 8 columns of `customer` |
| `group by c_mktsegment` | `c_mktsegment`, plus the rows of each group |
| `agg _.count as orders, o_totalprice.sum as revenue` | `c_mktsegment`, `orders`, `revenue` |
| `add (revenue / orders).round(2) as avg_order` | `c_mktsegment`, `orders`, `revenue`, `avg_order` |

An expression on a line can use only the columns of the table above it. That rule is why `add` could use `revenue`: the `agg` line above created it. It is also why a column disappears for good once a line drops it. This query selects `n_name`, and then tries to filter on a column that `select` dropped:

```wvlet
from tpch.tiny.nation
select n_name
where n_regionkey = 1
```

The query fails, and the error lists the columns that the `where` line can use:

```
Column not found: n_regionkey (available: n_name)
```

To check the columns at any line, end the query there with `describe`, or press `ctrl-j ctrl-d` on that line in the shell.

## The order of lines decides the result

In SQL, each clause has a fixed place in a statement, and `WHERE` and `HAVING` are two different clauses. In Wvlet, `where` is one operator, and its place in the flow decides what it filters.

A `where` before `group by` filters rows. This query counts, in each segment, the customers whose account balance is over 5,000:

```wvlet run
from tpch.tiny.customer
where c_acctbal > 5000
group by c_mktsegment
agg _.count as customers
```

A `where` after `agg` filters groups, because the table at that line has one row per group. This query keeps the segments that have more than 300 customers:

```wvlet run
from tpch.tiny.customer
group by c_mktsegment
agg _.count as customers
where customers > 300
```

The second `where` can't use `c_acctbal`, because the table after `agg` has only `c_mktsegment` and `customers`. You can use both filters in one query, and you can repeat `where` as often as you need.

## Change the columns you need, and keep the rest

In SQL, `SELECT` lists every output column, so changing one column means listing all the others too. Wvlet has one operator for each kind of change, and the columns you don't mention pass through:

```wvlet run
from tpch.tiny.nation
exclude n_comment
rename n_name as nation
add nation.length as name_len
shift nation
```

- `exclude` drops columns.
- `rename` changes a column's name. The lines below it use the new name, `nation`.
- `add` appends a column computed from the others.
- `shift` moves columns to the left end. `shift to right` moves them to the right end.

`select` still exists. Use it when you want to name every output column, often as the last line of a query. A query doesn't need a `select` at all.

## A group holds rows

`group by` returns one row per distinct key. Each row has the key columns, and it also holds the rows of its group. `agg` turns those rows into values. Inside `agg`, `_` stands for the group's rows:

```wvlet run
from tpch.tiny.nation
group by n_regionkey
agg _.count as nations, n_name.max as last_name
```

- `_.count` counts the rows of the group.
- `n_name.max` takes the largest `n_name` among the group's rows. When you call an aggregate function such as `sum`, `avg`, or `max` on a column, it runs over the group's rows.

After `agg`, the table has the keys and the new columns, and the group's rows are gone. Lines below `agg` work on one row per group, as you saw with `where customers > 300`.

## Reading SQL in flow order

A SQL statement starts with `SELECT`, but a SQL engine runs its clauses in another order: `FROM` first, then `WHERE`, `GROUP BY`, `HAVING`, `SELECT`, `ORDER BY`, and `LIMIT`. A Wvlet query is written in the order it runs. To translate a SQL query, read its clauses in that run order, and write one Wvlet line for each.

| SQL | Wvlet |
| --- | --- |
| `SELECT * FROM t` | `from t` |
| `SELECT a, b FROM t WHERE c > 0` | `from t where c > 0 select a, b` |
| `SELECT x AS y FROM t` | `from t select x as y` (`as` is required) |
| `SELECT *, x * 2 AS y FROM t` | `from t add x * 2 as y` |
| `SELECT DISTINCT a FROM t` | `from t select distinct a` |
| `SELECT COUNT(*) FROM t` | `from t count` |
| `SELECT k, COUNT(*) AS n FROM t GROUP BY k` | `from t group by k agg _.count as n` |
| `... GROUP BY k HAVING SUM(v) > 10` | `group by k agg v.sum as s where s > 10` |
| `SELECT COUNT(DISTINCT u) FROM t` | `from t agg u.count_distinct as users` |
| `... ORDER BY n DESC LIMIT 10` | `order by n desc limit 10` |
| `FROM a JOIN b ON a.id = b.a_id` | `from a join b on a.id = b.a_id` |
| `FROM a LEFT JOIN b ON ...` | `from a left join b on ...` |
| `q1 UNION ALL q2` | `q1 concat { q2 }` |
| `WITH x AS (q) SELECT ... FROM x` | `with x as { q } from x ...` |
| `CAST(x AS INT)` | `x::int` |
| `CASE WHEN c THEN a ELSE b END` | `if c then a else b` |
| `VALUES (1, 'a'), (2, 'b')` | `val t(id, name) = [[1, 'a'], [2, 'b']]` then `from t` |

`group by k agg ...` keeps the key `k` in the result, so you don't repeat it as you do in SQL's `SELECT`. To run SQL files as they are, or to convert them with `wvlet to_wvlet`, see [Coming from SQL](../syntax/coming-from-sql.md).

## Summary

- A query is a flow. `from` reads a table, and each line below it returns a new table.
- A line can use only the columns of the table above it. `describe` shows them at any line.
- The position of an operator decides what it does. A `where` before `group by` filters rows, and a `where` after `agg` filters groups.
- `add`, `exclude`, `rename`, and `shift` change some columns and keep the rest. `select` is optional.
- After `group by`, each row holds its group's rows, and `agg` turns them into values. `_` stands for the group's rows.

[Query syntax](../syntax/query-syntax.md) lists every operator with its forms.
