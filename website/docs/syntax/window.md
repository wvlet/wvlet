---
description: "Window functions in Wvlet compute running totals, rankings, and values from neighboring rows while keeping every input row, with partition by, order by, and rows frames."
sidebar_label: Window Functions
---

# Window functions

A window function computes a value for each row from a group of related rows, such as a running total per customer or the rank of each order. Unlike `group by`, it keeps every input row: `group by` turns each group into one row, and a window function adds a column to each row of the group.

This query calculates the running total of each customer's orders:

```wvlet run
from orders
select o_custkey, o_orderdate, o_totalprice,
  sum(o_totalprice) over (partition by o_custkey order by o_orderdate) as running_total
order by o_custkey, o_orderdate
```

## The over clause defines the window

A function followed by `over (...)` is a window function. The `over` clause says which rows make up the window of each row:

- `partition by (key)` splits the rows into groups by the key. Each row's window holds only rows of its own group. Without `partition by`, the window is the whole input.
- `order by (key)` orders the rows within each group. Running totals and rankings follow this order.
- `rows [start, end]` sets the range of rows around the current row, called the frame.

Aggregate functions, such as `sum` and `avg`, become window functions with `over`. They also work with dot syntax: `o_totalprice.sum() over (...)`.

## Rank rows

Ranking functions number the rows of each group in the `order by` order:

```wvlet run
from nation
select n_regionkey, n_name,
  row_number() over (partition by n_regionkey order by n_name) as rn
order by n_regionkey, rn
```

A window column is an ordinary column for the lines after it. To keep the first two nations of each region, filter it with `where`:

```wvlet run
from nation
select n_regionkey, n_name,
  row_number() over (partition by n_regionkey order by n_name) as rn
where rn <= 2
order by n_regionkey, rn
```

SQL needs a subquery or a `QUALIFY` clause for this. In Wvlet, a `where` on the next line filters the result, as it does after any operator.

The [standard library](./stdlib.md#window) lists the window functions, such as `rank()`, `dense_rank()`, `ntile(n)`, `lag`, `lead`, and `first_value`.

## Choose the frame

The frame is the range of rows, relative to the current row, that the function reads. Write it as `rows [start, end]`, where negative numbers count rows before the current row, positive numbers count rows after it, and an empty side means no bound:

| Syntax | Window frame in SQL |
| --- | --- |
| `rows [,0]` | rows between unbounded preceding and current row |
| `rows [-1,1]` | rows between 1 preceding and 1 following |
| `rows [-1,0]` | rows between 1 preceding and current row |
| `rows [0,1]` | rows between current row and 1 following |
| `rows [0,]` | rows between current row and unbounded following |

Without `rows`, the frame depends on `order by`:

- With `order by`, the frame goes from the first row of the partition to the current row, and includes every row that has the same `order by` value as the current row. In SQL, this is `range between unbounded preceding and current row`.
- Without `order by`, the frame is the whole partition.

The two running totals differ only when rows have the same `order by` value. Here, `a` and `b` both have 5:

```wvlet run
val scores(name, score) = [['a', 5], ['b', 5], ['c', 3]]
from scores
add
  score.sum over (order by score desc) as default_total,
  score.sum over (order by score desc rows [,0]) as rows_total
order by name
-- Returns [['a', 5, 10, 5], ['b', 5, 10, 10], ['c', 3, 13, 13]]
```

With `rows`, the total of a tied row depends on which of the tied rows comes first, and `order by` doesn't decide that. To get the same totals in every run, add a column that breaks the ties, such as `order by score desc, name`.

To add one row at a time, write `rows [,0]`:

```wvlet run
from orders
select o_custkey, o_orderdate,
  o_totalprice.sum() over (
    partition by o_custkey
    order by o_orderdate, o_orderkey
    rows [,0]
  ) as cumulative_amount
order by o_custkey, o_orderdate
```

A frame such as `rows [-1,0]` reads the previous row and the current row, which gives a moving sum over two rows.
