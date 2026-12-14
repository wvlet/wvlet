---
description: "A hands-on Wvlet tutorial: answer which market segment brought in the most revenue in 1995 by growing a query one line at a time, checking the result after each line."
sidebar_label: 2. A first analysis
---

import MovedAnchors from '@site/src/components/MovedAnchors';

<MovedAnchors map={{
  'a-walk-through-example': '/docs/book/getting-started#run-a-query-in-the-shell',
  'one-liner-queries': '/docs/book/thinking-in-flows#each-line-turns-a-table-into-a-table',
  'adding-comments': '/docs/book/getting-started#run-a-query-from-a-file',
  'describing-table-schema': '/docs/book/first-analysis#look-at-the-data',
  'quick-schema-check': '/docs/book/first-analysis#check-any-line-in-the-shell',
  'test-run-to-peek-data': '/docs/book/first-analysis#check-any-line-in-the-shell',
  'reusing-queries': '/docs/book/first-analysis#name-a-result',
  'saving-queries-in-wv-files': '/docs/book/first-analysis#save-the-query',
}} />

# A first analysis

In this chapter, you answer one question about the TPC-H sample data: which market segment brought in the most revenue in 1995? You build the query one line at a time and run it after each line, so you always know what the query returns so far. Working this way is the habit that the rest of the book builds on.

Start the shell with `wvlet`, or follow along with the **Run** buttons on this page.

## Look at the data

Orders are in the `orders` table. Before you write a filter, look at a few rows:

```wvlet run
from tpch.tiny.orders
limit 3
```

Each order has a date (`o_orderdate`), a total price (`o_totalprice`), and the key of the customer who placed it (`o_custkey`).

To see the column names and types without the rows, end the query with `describe`:

```wvlet run
from tpch.tiny.orders
describe
```

`o_orderdate` is a `date`, and `o_totalprice` is a `decimal`. The types tell you which functions you can call on a column, as the next step shows.

## Keep the orders of 1995

Add a `where` line that keeps only the orders placed in 1995:

```wvlet run
from tpch.tiny.orders
where o_orderdate.year = 1995
count
```

`o_orderdate.year` calls the `year` function on the date. In Wvlet, you call a function on a value with a dot, as in `name.upper` or `price.round(2)`. The `count` line counts the rows that the lines above it return: 2,312 orders.

`count` is only a check. Remove it before you go on.

## Add the customer's segment

The segment is a column of the `customer` table, not of `orders`. Join each order to its customer:

```wvlet run
from tpch.tiny.orders
where o_orderdate.year = 1995
join tpch.tiny.customer on o_custkey = c_custkey
select o_orderkey, o_totalprice, c_name, c_mktsegment
limit 3
```

Each row now has the columns of both tables. The `select` and `limit` lines narrow the output so that you can check the join. Remove them before the next step.

## Sum the revenue per segment

Group the rows by segment, and compute two numbers for each group:

```wvlet run
from tpch.tiny.orders
where o_orderdate.year = 1995
join tpch.tiny.customer on o_custkey = c_custkey
group by c_mktsegment
agg _.count as orders, o_totalprice.sum as revenue
```

The result has one row per segment. `group by` collects the rows of each segment into a group, and `agg` adds a column computed from each group's rows:

- `_.count` counts the rows of the group. The `_` stands for the group's rows.
- `o_totalprice.sum` adds up the total prices of the group's orders.
- `as` names each new column.

## Sort the result

Add an `order by` line to put the largest revenue first:

```wvlet run
from tpch.tiny.orders
where o_orderdate.year = 1995
join tpch.tiny.customer on o_custkey = c_custkey
group by c_mktsegment
agg _.count as orders, o_totalprice.sum as revenue
order by revenue desc
```

`BUILDING` comes first, with 525 orders. That answers the question.

## Ask a follow-up question

A result often leads to the next question. Is `BUILDING` first because it has more orders, or because its orders are larger? Add the average order value as a new column:

```wvlet run
from tpch.tiny.orders
where o_orderdate.year = 1995
join tpch.tiny.customer on o_custkey = c_custkey
group by c_mktsegment
agg _.count as orders, o_totalprice.sum as revenue
add (revenue / orders).round(2) as avg_order
order by revenue desc
```

`add` appends a column and keeps the others. It can use `revenue` and `orders`, because the `agg` line above it created them. `AUTOMOBILE` has the largest average order, so `BUILDING` leads on the number of orders.

To see where the `BUILDING` revenue comes from, keep only that segment and group by nation instead:

```wvlet run
from tpch.tiny.orders
where o_orderdate.year = 1995
join tpch.tiny.customer on o_custkey = c_custkey
where c_mktsegment = 'BUILDING'
join tpch.tiny.nation on c_nationkey = n_nationkey
group by n_name
agg o_totalprice.sum as revenue
order by revenue desc
limit 5
```

The query has two `where` lines and two `join` lines. Each line works on the result of the line above it, so you can add a filter or a join wherever you need it.

## Check any line in the shell

In the shell, you don't have to delete lines to see an intermediate result. Move the cursor to a line of a multi-line query, then press:

- `ctrl-j ctrl-t` to run the query up to that line and show its rows.
- `ctrl-j ctrl-d` to show the columns and types at that line.

Both work on the lines from `from` to the cursor, and ignore the lines below it. [Interactive shell](../usage/repl.md) lists the other shortcut keys.

## Name a result

To use a result in later queries, give it a name with `select as`:

```wvlet run
from tpch.tiny.orders
where o_orderdate.year = 1995
join tpch.tiny.customer on o_custkey = c_custkey
group by c_mktsegment
agg o_totalprice.sum as revenue
select as segment_revenue;

from segment_revenue
where revenue > 65000000
```

The second query reads `segment_revenue` as if it were a table. The name lasts until the shell session ends. To keep a query for later sessions, save it in a file.

## Save the query

Save the query as `segment_revenue.wv`:

```wvlet title="segment_revenue.wv"
-- Revenue per market segment in 1995
from tpch.tiny.orders
where o_orderdate.year = 1995
join tpch.tiny.customer on o_custkey = c_custkey
group by c_mktsegment
agg _.count as orders, o_totalprice.sum as revenue
order by revenue desc
```

Run it from the command line:

```bash
wvlet run -f segment_revenue.wv
```

## Summary

- Start from a table, then add one line at a time and run the query after each line.
- `where` keeps rows, `join` adds the columns of another table, `group by` and `agg` summarize groups, `add` appends a column, and `order by` sorts.
- Temporary lines such as `count`, `limit`, and `describe` check a step, and you remove them afterward.

The query worked, but you used several ideas without examining them. Why can `add` use `revenue`? Why can a second `where` come after a `join`? The [next chapter](./thinking-in-flows.md) explains the model behind these rules.
