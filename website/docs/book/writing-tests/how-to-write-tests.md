---
description: "Check the size, columns, and rows of a table with test, and use a failing test to find the line with the mistake."
sidebar_label: "12.1 How to Write Tests"
title: "How to Write Tests"
---

# How to Write Tests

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

## Failing Tests

A failing test fails the run. This is the sum from Chapter 7. The two customers have 150 points together, and the test says so:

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
