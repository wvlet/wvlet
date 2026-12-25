---
description: "Find which market segment brought in the most revenue in 1995 by building a Wvlet query one line at a time and checking each result."
sidebar_label: "2. Project: Answering a First Question"
title: "Project: Answering a First Question"
---

# Project: Answering a First Question

How do you write a query that answers a question? In this project, you find out which market segment brought in the most revenue in 1995.

You write the query one line at a time. *Add a line, run the query, and check the result before you add the next line.* Every version of the query runs, so if a result looks wrong, check the line you added last.

This chapter uses several operators for the first time, and explains each one in a sentence or two. For the details, see [Rows and Columns](../syntax/rows-and-columns.md) for `where`, `select`, `add`, and `order by`, and [Combining Tables](../syntax/joins.md) for `join`. You can run every step in the shell or with the **Run** buttons.

## Look at the Data First

Revenue comes from orders, so start with the `orders` table. Look at three of its rows:

```wvlet run
from tpch.tiny.orders
limit 3
```

Each row is one order. `o_orderdate` is the date of the order, `o_totalprice` is its price, and `o_custkey` identifies the customer. The table has no column for the market segment, so you need another table for that.

This table is too wide to read as rows. To see its columns instead, replace `limit 3` with `describe`:

```wvlet run
from tpch.tiny.orders
describe
```

The result has one row for each column of `orders`. The type of `o_orderdate` is `date`, so you can get the year from it.

## Keep the Orders of 1995

The question is about 1995, so remove the orders of the other years:

```wvlet run
from tpch.tiny.orders
where o_orderdate.year = 1995
limit 3
```

The three orders are from 1995. `where` keeps the rows for which the condition is true. `o_orderdate.year` calls the function `year` on the date. In Wvlet, you call a function with a dot after the value.

To see how many orders are left, replace `limit 3` with `count`:

```wvlet run
from tpch.tiny.orders
where o_orderdate.year = 1995
count
```

The result is 2,312 orders. Remember this number, because you compare it with the row count after the `join`. `limit 3`, `describe`, and `count` only check the query, so remove them before you add the next line.

## Join Each Order to Its Customer

The market segment is in the `customer` table. Look at three of its rows:

```wvlet run
from tpch.tiny.customer
select c_custkey, c_name, c_mktsegment
limit 3
```

`select` keeps only the columns you name. `c_custkey` identifies a customer, and `o_custkey` in the `orders` table holds the same key. Use `join` to match them:

```wvlet run
from tpch.tiny.orders
where o_orderdate.year = 1995
join tpch.tiny.customer on o_custkey = c_custkey
select o_orderkey, o_totalprice, c_name, c_mktsegment
limit 3
```

`join` adds the columns of the matching customer to each order. The customer of order 1 is in the `BUILDING` segment.

A join can change the number of rows. If an order matches two customers, it appears twice, and its revenue is counted twice. If it matches no customer, the join drops it. Count the rows again:

```wvlet run
from tpch.tiny.orders
where o_orderdate.year = 1995
join tpch.tiny.customer on o_custkey = c_custkey
count
```

The result is 2,312 again, as expected when each order has exactly one customer. If the number had changed, the join would have repeated or dropped some orders.

## A Line Can't Use a Column Before the Join Adds It

Suppose you want the orders of only one segment. This query fails, because the segment condition is above the `join`:

```wvlet
from tpch.tiny.orders
where o_orderdate.year = 1995
where c_mktsegment = 'BUILDING'
join tpch.tiny.customer on o_custkey = c_custkey
```

Wvlet prints this error:

```bash
Column not found: c_mktsegment (available: o_orderkey, o_custkey, o_orderstatus, o_totalprice, o_orderdate, o_orderpriority, o_clerk, o_shippriority, o_comment)
```

Every column in the list starts with `o_`, because the second `where` works on the columns of `orders`. The `join` adds the customer columns one line later. Move the condition below the `join`:

```wvlet run
from tpch.tiny.orders
where o_orderdate.year = 1995
join tpch.tiny.customer on o_custkey = c_custkey
where c_mktsegment = 'BUILDING'
count
```

The query now returns 525, the number of orders in the `BUILDING` segment. [Chapter 3](./each-line-returns-a-table.md) explains which columns a line can use. The question is about all the segments, so remove the last two lines.

## Add Up the Revenue of Each Segment

Each order now has a price and a segment. Group the orders by segment and add up their prices. This step needs two lines, because `group by` and `agg` work together:

```wvlet run
from tpch.tiny.orders
where o_orderdate.year = 1995
join tpch.tiny.customer on o_custkey = c_custkey
group by c_mktsegment
agg _.count as orders, o_totalprice.sum as revenue
```

The result has five rows, one for each segment. The two new lines do this work:

- `group by c_mktsegment` puts the orders of each segment into one group.
- `agg` computes values from each group. `o_totalprice.sum` adds up the prices. `_.count` counts the rows, where `_` stands for the rows of the group.

`as` names each new column. [Grouping and Aggregation](../syntax/aggregation.md) explains groups in detail.

Check this step too. The numbers in the `orders` column add up to 2,312, so the groups contain every order.

## Sort the Segments by Revenue

Put the largest revenue first:

```wvlet run
from tpch.tiny.orders
where o_orderdate.year = 1995
join tpch.tiny.customer on o_custkey = c_custkey
group by c_mktsegment
agg _.count as orders, o_totalprice.sum as revenue
order by revenue desc
```

`order by` sorts the rows, and `desc` puts the largest value first. The answer is in the first row. `BUILDING` brought in the most revenue in 1995, about 73.7 million.

## Compare the Average Order of Each Segment

`BUILDING` could be first because it has more orders or because its orders are larger. To find out, divide the revenue by the number of orders. Put the new line above `order by`:

```wvlet run
from tpch.tiny.orders
where o_orderdate.year = 1995
join tpch.tiny.customer on o_custkey = c_custkey
group by c_mktsegment
agg _.count as orders, o_totalprice.sum as revenue
add (revenue / orders).round(2) as avg_order
order by revenue desc
```

`add` appends a column and keeps the others. The division is in parentheses so that `round(2)` rounds its result to two decimal places. `AUTOMOBILE` has the largest average order, 145,037.89. `BUILDING` has the most orders, 525, and that number puts it first in revenue.

You added one line to answer this question. The other lines didn't change.

## Check Any Line in the Shell

The shell can show the rows or the columns at any line, so you don't have to add and remove `limit` and `describe`. Type a query with several lines and move the cursor to one of them. Then press one of these key sequences:

- `ctrl-j ctrl-t` runs the query from the top to the cursor's line and shows its rows.
- `ctrl-j ctrl-d` shows the columns and types at the cursor's line.

The lines below the cursor don't run, and your query stays at the prompt, so you can continue to edit it.

## Save the Query in a File

Save the finished query so that you can run it again:

```wvlet title="segment_revenue.wv"
-- Revenue per market segment in 1995
from tpch.tiny.orders
where o_orderdate.year = 1995
join tpch.tiny.customer on o_custkey = c_custkey
group by c_mktsegment
agg _.count as orders, o_totalprice.sum as revenue
add (revenue / orders).round(2) as avg_order
order by revenue desc
```

Run the file:

```bash
wvlet run -f segment_revenue.wv
```

The command prints the five segments. To answer the question for 1996, change the year in the comment and in the `where` line. Then run the file again.

## Summary

You answered a question by building a query one line at a time:

- `limit`, `describe`, and `count` check the current step. Remove them before you add the next line.
- `where` keeps rows, `join` adds another table's columns, and `group by` with `agg` returns one row per group. `add` appends a column, and `order by` sorts the rows.
- Count the rows before and after a `join`. An unexpected change means that the join repeated or dropped rows.

`where` couldn't use `c_mktsegment` above the `join`. `add` could use `revenue`, although no table in the database has that column. [Chapter 3](./each-line-returns-a-table.md) explains both with one rule.
