---
description: "Name a value with val, and name one step of a query with with."
sidebar_label: "9.1 val and with"
title: "val and with"
---

# `val` and `with`

You have used `val` in most chapters to write out a small table. It can also name a single value. This query names the smallest amount that it accepts:

```wvlet run
val sales(shop, item, amount) = [
  ['east', 'pen', 10],
  ['east', 'ink', 30],
  ['west', 'pen', 20],
  ['west', 'pad', 5],
  ['west', 'ink', 15],
]

val min_amount = 20

from sales
where amount >= min_amount
```

The name says what the number means, and you can change the number in one place. A `val` is visible in the rest of the file.

Wvlet computes a `val` once, and it keeps that value for the whole run. You can see it with `random`, a function that returns another number each time it runs:

```wvlet run
val number = random()

select number as first_use, number as second_use
```

Both columns have the same number. If you wrote `random()` twice in the `select`, they would differ. Run the query again, and you get a new number, because it is a new run.

## Named Steps

Some queries read two tables, and one of the two needs its own query. The next example compares the total of each shop with a target. The totals come from a `group by`, so they have to be ready before the `join`. `with` gives that query a name:

```wvlet run
val sales(shop, item, amount) = [
  ['east', 'pen', 10],
  ['east', 'ink', 30],
  ['west', 'pen', 20],
  ['west', 'pad', 5],
  ['west', 'ink', 15],
]

val targets(shop_name, target) = [
  ['east', 35],
  ['west', 50],
]

with totals as {
  from sales
  group by shop
  agg amount.sum as total
}
from targets
join totals on shop_name = shop
select shop, total, target
```

The query in the braces is an ordinary query. Below it, `totals` works like a table with the columns `shop` and `total`. You can read the steps in the order in which you think of them. First you compute the totals, and then you compare them.

The name `totals` exists only in the query that follows the `with`. A file can have several queries, and a `from` outside the braces starts the next one. This file has two queries after the `with`:

```wvlet
val sales(shop, item, amount) = [
  ['east', 'pen', 10],
  ['east', 'ink', 30],
  ['west', 'pen', 20],
  ['west', 'pad', 5],
  ['west', 'ink', 15],
]

with totals as {
  from sales
  group by shop
  agg amount.sum as total
}
from totals
where shop = 'east'

from totals
where shop = 'west'
```

The second `from totals` fails:

```bash
Table not found: totals
```
