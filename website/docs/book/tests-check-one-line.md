---
description: "Test Wvlet queries: a test line checks the table at its place in the query, a failing test fails the run, and tests on a small val table check a model's logic."
sidebar_label: 12. A Test Checks the Table at One Line
title: A Test Checks the Table at One Line
---

# A Test Checks the Table at One Line

How do you know that a query is right? In [Chapter 7](./joins-pair-rows.md), a sum was too large, and Wvlet printed no error. You can find such a mistake only if you know what the result should be. A test lets you write that down. *A test is a line that states a fact about the table that the line above returns. If the fact is false, the run fails.*

Open a terminal and create an empty folder for the examples.

## `test` Checks the Table Above It

A test starts with `test`, and `_` stands for the table that the line above returns:

```wvlet title="first_test.wv"
from [
  ['east', 10],
  ['east', 30],
  ['west', 20],
] as t(shop, amount)
test _.size should be 3
group by shop
agg amount.sum as total
test _.size should be 2
test _.columns should be ['shop', 'total']
```

`_.size` is the number of rows, and `_.columns` is the list of the column names. The first test checks the table before the `group by`, and the other two check it after the `agg`. A test doesn't change the table, so the `group by` takes the same three rows as it would without the test.

Run the file:

```bash
wvlet run -f first_test.wv
```

Wvlet prints the table at each test, and the result of each test after it:

```bash
[ok]: 3 was equal to 3 (first_test.wv:6:13)
[ok]: 2 was equal to 2 (first_test.wv:9:13)
[ok]: [shop, total] was equal to [shop, total] (first_test.wv:10:16)
```

## A Failing Test Fails the Run

This is the sum from Chapter 7. The two customers have 150 points together, and the test says so:

```wvlet title="points.wv"
val customers(id, name, points) = [
  [1, 'Ann', 100],
  [2, 'Bob', 50],
]

val orders(order_id, customer_id) = [
  ['a', 1],
  ['b', 1],
  ['c', 2],
]

from customers
join orders on id = customer_id
agg points.sum as total_points
test _.rows should be [[150]]
```

`_.rows` is the list of rows, and each row is a list of values.

```bash
wvlet run -f points.wv
```

```bash
[TEST_FAILED] [[250]] was not equal to [[150]]
test _.rows should be [[150]] (points.wv:15:13)
```

The message has the value that Wvlet found, the value that the test expects, and the position of the test. The command also ends with an error, so a script that runs it can find out and stop.

To find the line that causes the mistake, test an earlier line. After the `join`, each customer should still appear once. In `points.wv`, keep the two `val` tables, replace the query below them with this one, and run the file again:

```wvlet
from customers
join orders on id = customer_id
test _.size should be 2
```

This test fails too, because the join returns three rows. The mistake is therefore in the `join` and not in the `agg`.

## Test the Logic on Rows You Can Add Up Yourself

You can't check the total of a million rows by hand, but you can check the total of three. To run the same lines on both, name them with a `def`, as in [Chapter 9](./names-stand-for-queries.md). This file defines the lines and nothing else:

```wvlet title="totals.wv"
def shop_totals = group by shop | agg amount.sum as total
```

In the body of a `def`, put `|` between two operators.

The test applies them to three rows:

```wvlet title="totals_test.wv"
from [
  ['east', 10],
  ['east', 30],
  ['west', 20],
] as t(shop, amount)
apply shop_totals
test _.rows should be {['west', 20], ['east', 40]}
```

```bash
wvlet run -f totals_test.wv
```

```bash
[ok]: The rows are the same (totals_test.wv:7:13)
```

The braces in the expected value mean that the rows can come in any order. A `group by` returns its rows in no fixed order, so a test with brackets could fail although the rows are right.

The query for the real data applies the same `def`. If someone changes the `def` later, run the test to check that it still returns the right totals for these rows.

Choose test rows that are likely to go wrong. Good candidates are a null, a group with one row, two rows with the same key, and a table without rows.

## Test the Data Before You Use It

A query can be right, and its data can still be wrong. For example, an ID that should be unique can appear twice. Write a query that returns the wrong rows, and test that it returns none:

```wvlet title="check_orders.wv"
val orders(order_id, amount) = [
  ['a', 10],
  ['b', 30],
  ['b', 30],
]

from orders
group by order_id
agg _.count as num_rows
where num_rows > 1
test _.size should be 0
```

```bash
wvlet run -f check_orders.wv
```

```bash
[TEST_FAILED] 1 was not equal to 0
test _.size should be 0 (check_orders.wv:11:13)
```

Wvlet also prints the table above the test, so you can see that the wrong ID is `b`.

## Summary

A test is a line that states a fact about the table above it, and a false fact fails the run:

- `_.size`, `_.columns`, and `_.rows` stand for the number of rows, the column names, and the rows.
- Tests between the lines of a query show which line causes a mistake.
- Braces around the expected rows ignore their order.
- To test the logic of a query, name its lines with a `def` and apply them to a few rows.
- To test the data, query the rows that shouldn't exist and expect none.

[Test Syntax](../syntax/test-syntax.md) lists the other checks, such as one for an expected error.

You can now name queries, save results, and test both. In [Chapter 13](./sales-report-project.md), you do all three in a project of several files.
