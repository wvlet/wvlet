---
description: "Test the steps of a query on a few rows, and test the data before you use it."
sidebar_label: "12.2 Testing Logic and Data"
title: "Testing Logic and Data"
---

# Testing Logic and Data

A query can be wrong because of its steps or because of its data.

## Testing Logic

Test the logic on rows that you can add up yourself. You can't check the total of a million rows by hand, but you can check the total of three. To run the same lines on both, name them with a `def`, as in [Chapter 9](../naming-queries/functions.md). This file defines the lines and nothing else:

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

## Testing Data

Test the data before you use it. A query can be right, and its data can still be wrong. For example, an ID that should be unique can appear twice. Write a query that returns the wrong rows, and test that it returns none:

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

[Test Syntax](../../syntax/test-syntax.md) lists the other checks, such as one for an expected error.

You can now name queries, save results, and test both. In [Chapter 13](../sales-report/index.md), you do all three in a project of several files.
