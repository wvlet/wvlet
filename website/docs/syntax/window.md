# Window Function

A window function computes a value for each row from a group of related rows, such as a running total per customer. Unlike `group by`, it keeps every input row.

An `over (...)` clause defines the window:

- `partition by (key)` splits the rows into groups by the key.
- `order by (key)` orders the rows within each group.
- `rows [start:end]` sets the range of rows around the current row.

This query calculates the running total of each customer's orders:
```wvlet run
from orders
select o_custkey, o_orderdate, o_totalprice,
  sum(o_totalprice) over (partition by o_custkey order by o_orderdate) as running_total
order by o_custkey, o_orderdate
```

## Window Frame 

In Wvlet, you can specify range of rows in each window with the following syntax:

| Syntax | Window Frame in SQL |
| --- | --- |
| rows [,0] | rows between unbounded preceding and current row (default) |
| rows [-1,1] | rows between 1 preceding and 1 following |
| rows [-1,0] | rows between 1 preceding and current row |
| rows [0,1] | rows between current row and 1 following |
| rows [0,] | rows between current row and unbounded following |


`rows [,0]` is the default window frame if no frame is specified. This means the window frame includes all rows from the first row of the partition to the current row. To explicitly specify the window frame, you can use the `rows` keyword as follows:

```wvlet run
from orders
select o_custkey, o_orderdate,
  o_totalprice.sum() over (
    partition by o_custkey
    order by o_orderdate
    rows [,0]
  ) as cumulative_amount
order by o_custkey, o_orderdate
```
