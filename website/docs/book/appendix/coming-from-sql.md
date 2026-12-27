---
description: "Read a SQL query in the order of a Wvlet query, and find the Wvlet form of common SQL clauses."
sidebar_label: "C. Coming from SQL"
title: "Coming from SQL"
---

# Coming from SQL

A SQL query isn't written in the order in which its steps happen. This one starts with the columns of the result, although `from` and `where` come first when a database computes it:

```sql
select n_regionkey, count(*) as nations
from tpch.tiny.nation
where n_name like '%A'
group by n_regionkey
having count(*) > 1
order by nations desc
```

In Wvlet, you write the steps in the order in which they happen:

```wvlet run
from tpch.tiny.nation
where n_name like '%A'
group by n_regionkey
agg _.count as nations
where nations > 1
order by nations desc
```

To convert a query, start at its `from` and write one line for each step. `having` becomes a `where` below the `agg`. A subquery in the `from` becomes the first lines of the query, or a `with`.

| SQL | Wvlet |
| --- | --- |
| `select *` | Nothing, because the query returns all the columns |
| `select a, b + 1 as c` | `select a, b + 1 as c`, often as the last line |
| `select *, b + 1 as c` | `add b + 1 as c` |
| `where` and `having` | `where`, above or below the `agg` |
| `count(*)` | `_.count` |
| `sum(x)` | `x.sum` |
| `upper(name)` | `name.upper` |
| `cast(x as date)` | `x::date` |
| `coalesce(x, 0)` | `x.or_else(0)` |
| `case when ... then ... end` | `case when ... then ...`, without the `end` |
| `union all` | `concat` |
| `with t as (...)` | `with t as { ... }` |
| `create table t as select ...` | The query, and then `save to t` |

`x is null` works in both languages. In Wvlet, `x = null` means the same, but in SQL it never returns true.

[Coming from SQL](../../syntax/coming-from-sql.md) in the reference maps more clauses, and shows how to run your SQL as it is.
