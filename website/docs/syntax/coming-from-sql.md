---
description: "Run your existing SQL on the Wvlet engine, convert queries to flow style with wvlet to_wvlet, and map each SQL clause to its Wvlet operator."
sidebar_label: Coming from SQL
---

# Coming from SQL

Wvlet runs most SQL queries as they are, so you can keep them and move to flow style one query at a time. It reports what it doesn't support, such as `||` (write `concat(a, b)`). This page shows how to run `.sql` files, convert a query with `wvlet to_wvlet`, and read each SQL clause as a Wvlet operator.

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

[Grouping and aggregation](./aggregation.md) and [Combining tables](./joins.md) explain these operators in detail.

## SQL to Wvlet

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
| `... QUALIFY row_number() OVER (...) = 1` | `select ..., row_number() over (...) as rn`, then `where rn = 1` |
| `SELECT COUNT(DISTINCT u) FROM t` | `from t agg u.count_distinct as users` |
| `... ORDER BY n DESC LIMIT 10` | `order by n desc limit 10` |
| `FROM a JOIN b ON a.id = b.a_id` | `from a join b on a.id = b.a_id` |
| `FROM a LEFT JOIN b ON ...` | `from a left join b on ...` |
| `q1 UNION ALL q2` | `q1 concat { q2 }` |
| `WITH x AS (q) SELECT ... FROM x` | `with x as { q } from x ...` |
| `CAST(x AS INT)` | `x::int` |
| `x::INT[]` | `x::array[int]` |
| `CASE WHEN c THEN a ELSE b END` | `if c then a else b` |
| `VALUES (1, 'a'), (2, 'b')` | `val t(id, name) = [[1, 'a'], [2, 'b']]` then `from t` |

For casts, `CASE`, and other expressions, see [Expressions and types](./expressions.md).

## Change columns without listing them all

In SQL, changing one column means listing every column you keep. Wvlet has an operator for each change, and the other columns pass through:

```wvlet run
from nation
add n_name.length as name_len
exclude n_comment
rename n_regionkey as region
where region = 1
```

- `add` appends a column, `exclude` drops one, and `rename` renames one.
- A `where` after `rename` uses the new name, because each line sees only the columns of the line above. See [Rows and columns](./rows-and-columns.md).

See [Syntax](./index.md) for every operator, and the playground's [Coming from SQL](pathname:///playground/#example=03_sql/01_sql_to_wvlet.sql) page for more SQL queries next to their Wvlet form.
