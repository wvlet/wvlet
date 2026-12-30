---
description: "Filter rows with where and conditions such as and, or, in, between, and like, and sort them with order by and limit."
sidebar_label: "4.1 Filtering and Sorting Rows"
title: "Filtering and Sorting Rows"
---

# Filtering and Sorting Rows

`where` keeps the rows for which its condition is true. A condition can have several parts. This query keeps the items that cost from 3 to 5. Of those, it keeps the pens and the items with more than 10 in stock:

```wvlet run
val items(name, kind, price, qty) = [
  ['blue pen', 'pen', 2, 10],
  ['red pen', 'pen', 3, 0],
  ['ink', 'ink', 8, 3],
  ['pad', 'paper', 5, 4],
  ['card', 'paper', 5, 20],
]

from items
where price between 3 and 5
where kind = 'pen' or qty > 10
```

`between 3 and 5` includes both 3 and 5. The two `where` lines together keep the rows for which both conditions are true. The condition `a or b` is true if at least one of the two is true.

You can also write one condition with `and`. It needs parentheses here, because Wvlet evaluates `and` before `or`:

```wvlet skip
where price between 3 and 5 and (kind = 'pen' or qty > 10)
```

Two lines are easier to read, and you can remove one of them to check the other.

These conditions are common:

| Condition | True if |
| --- | --- |
| `kind = 'pen'`, `kind != 'pen'` | The values are equal, or different |
| `price > 3`, `price <= 3` | The value is larger than 3, or 3 at most |
| `price between 3 and 5` | The value is from 3 to 5 |
| `kind in ('pen', 'ink')` | The value is in the list |
| `name like '%pen'` | The text ends with `pen` |
| `not kind = 'pen'` | The condition after `not` is false |

In a `like` pattern, `%` stands for any text, including no text. `'%pen'` therefore matches `blue pen` and `pen`, and `'red%'` matches every text that starts with `red`.

## Sorting

`order by` sorts by one column or by several. With two columns, the second one decides the order of the rows that have the same value in the first:

```wvlet run
val items(name, kind, price, qty) = [
  ['blue pen', 'pen', 2, 10],
  ['red pen', 'pen', 3, 0],
  ['ink', 'ink', 8, 3],
  ['pad', 'paper', 5, 4],
  ['card', 'paper', 5, 20],
]

from items
order by price desc, name
limit 3
```

`pad` and `card` have the same price, so they are in the order of their names. `desc` belongs only to `price`, and `name` is sorted from A to Z.

`limit 3` keeps the first three rows of the sorted table. Always sort before a `limit` when you want particular rows.
