---
description: "A hands-on Wvlet project: find which market segment brought in the most revenue in 1995 by growing a query one line at a time and checking each step."
sidebar_label: "2. Project: Answering a First Question"
title: "Project: Answering a First Question"
---

# Project: Answering a First Question

How do you get from a question to a query? In this project, you answer one question about the sample data: *which market segment brought in the most revenue in 1995?*

You won't write the query all at once. You add one line, run the query, look at the result, and then decide on the next line. That is the working model of this chapter: *you grow a query one line at a time and check each step*. Every version runs, so when something looks wrong, the cause is almost always the line you just added.

You will meet several operators here for the first time. Learn what each one does to the table in front of you, and leave the details for later chapters. If you want them now, [Rows and Columns](../syntax/rows-and-columns.md) covers `where`, `select`, `add`, and `order by`, and [Combining Tables](../syntax/joins.md) covers `join`. Follow along in the shell or with the **Run** buttons.

## Looking at the Data

Revenue comes from orders, so start with the `orders` table. Before you do anything with a table, look at a few of its rows:

```wvlet run
from tpch.tiny.orders
limit 3
```

Each row is one order. Three columns look useful: `o_orderdate` says when the order was placed, `o_totalprice` says how much it was worth, and `o_custkey` says which customer placed it. There is no column for the market segment, so we have to find that somewhere else.

A wide table is hard to read as rows. To see only its columns, replace `limit 3` with `describe`:

```wvlet run
from tpch.tiny.orders
describe
```

The result is a table too, with one row per column of `orders`. The type of `o_orderdate` is `date`. That's good news, because it means that we can ask it for its year.

## Keeping the Orders of 1995

The question is about 1995, so the first real step is to drop the other years:

```wvlet run
from tpch.tiny.orders
where o_orderdate.year = 1995
limit 3
```

`o_orderdate.year` calls the function `year` on the date. In Wvlet, you call a function by writing a dot after the value. The `where` line keeps the rows for which the condition is true.

All three dates are in 1995, which is what we wanted. How many orders are left? Replace `limit 3` with `count`:

```wvlet run
from tpch.tiny.orders
where o_orderdate.year = 1995
count
```

There are 2,312 orders. Remember this number, because we need it in the next step. `limit 3`, `describe`, and `count` were only there to check our work. Remove them before you add the next line.

## Finding the Market Segment

The orders don't have a market segment, but the customers do. Look at the `customer` table:

```wvlet run
from tpch.tiny.customer
select c_custkey, c_name, c_mktsegment
limit 3
```

`select` keeps only the columns you name. Each customer has a key, `c_custkey`, and each order has the key of its customer, `o_custkey`. We can match the two with `join`:

```wvlet run
from tpch.tiny.orders
where o_orderdate.year = 1995
join tpch.tiny.customer on o_custkey = c_custkey
select o_orderkey, o_totalprice, c_name, c_mktsegment
limit 3
```

`join` puts the columns of the matching customer next to each order. Order 1 belongs to a customer in the `BUILDING` segment.

A join is a good place to stop and check. If an order matched two customers, it would appear twice, and we would count its revenue twice. If it matched none, it would disappear. Count the rows again:

```wvlet run
from tpch.tiny.orders
where o_orderdate.year = 1995
join tpch.tiny.customer on o_custkey = c_custkey
count
```

The count is still 2,312. That is what we expect when each order has exactly one customer. A different number would have been a warning.

## Asking for a Column Too Early

What if you want the orders of one segment only? It's tempting to add the condition next to the other `where`, at the top. This query doesn't work:

```wvlet
from tpch.tiny.orders
where o_orderdate.year = 1995
where c_mktsegment = 'BUILDING'
join tpch.tiny.customer on o_custkey = c_custkey
```

Wvlet answers with an error:

```bash
Column not found: c_mktsegment (available: o_orderkey, o_custkey, o_orderstatus, o_totalprice, o_orderdate, o_orderpriority, o_clerk, o_shippriority, o_comment)
```

Every column in the list starts with `o_`. At the second `where`, the query has read only the orders, and the customers arrive one line later. Move the condition below the `join`, and it works:

```wvlet run
from tpch.tiny.orders
where o_orderdate.year = 1995
join tpch.tiny.customer on o_custkey = c_custkey
where c_mktsegment = 'BUILDING'
count
```

Now we know that `BUILDING` has 525 of the 2,312 orders. [Chapter 3](./tables-flow-down.md) turns this observation into a rule. For our question, we need all the segments, so take the last two lines out again.

## Adding Up the Revenue

Every order now has a price and a segment. To get one total per segment, group the orders by segment and add up their prices:

```wvlet run
from tpch.tiny.orders
where o_orderdate.year = 1995
join tpch.tiny.customer on o_custkey = c_custkey
group by c_mktsegment
agg _.count as orders, o_totalprice.sum as revenue
```

The table went from 2,312 rows to 5, one per segment. These two lines work as a pair:

- `group by c_mktsegment` puts the orders of each segment into one group.
- `agg` computes values from each group. `o_totalprice.sum` adds up the prices, and `_.count` counts the rows. The underscore stands for the rows of the group.

`as` gives each new column its name. Groups deserve a chapter of their own, and they will get one. Until then, [Grouping and Aggregation](../syntax/aggregation.md) has the details.

You can check this step too. The five numbers in the `orders` column add up to 2,312, so no order was lost on the way.

## Reading the Answer

Five rows are few enough to compare by eye, but let's put the largest revenue first:

```wvlet run
from tpch.tiny.orders
where o_orderdate.year = 1995
join tpch.tiny.customer on o_custkey = c_custkey
group by c_mktsegment
agg _.count as orders, o_totalprice.sum as revenue
order by revenue desc
```

`order by` sorts the rows, and `desc` means descending. The answer is in the first row: `BUILDING` brought in the most revenue in 1995, about 73.7 million.

## Asking the Next Question

An answer usually raises another question. Did `BUILDING` win because its customers placed more orders, or because their orders were larger? Our table has both numbers we need, so add one line that divides them:

```wvlet run
from tpch.tiny.orders
where o_orderdate.year = 1995
join tpch.tiny.customer on o_custkey = c_custkey
group by c_mktsegment
agg _.count as orders, o_totalprice.sum as revenue
add (revenue / orders).round(2) as avg_order
order by revenue desc
```

`add` appends a column and keeps the others. The parentheses make the division happen first, and `round(2)` rounds the result to two decimal places. The largest average order belongs to `AUTOMOBILE`, not `BUILDING`. So `BUILDING` leads because it has the most orders.

We didn't have to rewrite anything to ask the second question. We added a line where the numbers were ready, and everything above it stayed the same.

## Checking a Line in the Shell

You have been adding and removing `limit` and `describe` by hand. The shell can do that for you. Type a query with several lines, move the cursor to any of them, and press one of these key sequences:

- `ctrl-j ctrl-t` runs the query from the top to the cursor's line and shows its rows.
- `ctrl-j ctrl-d` shows the columns and types at the cursor's line.

The lines below the cursor don't run, and your query stays as it is.

## Saving the Query

The query is worth keeping, so save it in a file:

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

Then run it:

```bash
wvlet run -f segment_revenue.wv
```

To answer the same question for 1996, change the year in the comment and in the `where` line, and run the file again.

## Summary

You turned a question into a query by adding one line at a time:

- `limit`, `describe`, and `count` show you the table at the current step. Add them to check, and remove them before you go on.
- `where` keeps rows, `join` brings in another table's columns, `group by` with `agg` makes one row per group, `add` appends a column, and `order by` sorts.
- Count the rows before and after a `join`. If the number changes when you didn't expect it to, the join lost or repeated some rows.

One thing is still unexplained. `where` couldn't use `c_mktsegment` above the `join`, but `add` could use `revenue`, a column that isn't in any table of the database. [Chapter 3](./tables-flow-down.md) gives you the one model that explains both.
