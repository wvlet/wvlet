---
description: "Number the rows of each group with row_number and keep the top rows."
sidebar_label: "6.2 Ranking Rows"
title: "Ranking Rows"
---

# Ranking Rows

Which sale is the largest one in each shop? `row_number` numbers the rows of each shop in the order you give. It doesn't use the value of a column, so nothing comes before it, and its own parentheses are empty:

```wvlet run
val sales(shop, item, amount) = [
  ['east', 'pen', 10],
  ['east', 'ink', 30],
  ['west', 'pen', 20],
  ['west', 'pad', 5],
  ['west', 'ink', 15],
]

from sales
add row_number() over (
  partition by shop
  order by amount desc
) as position
```

The largest sale of each shop has the number 1. Two sales with the same amount would still get different numbers, in either order. To keep only the largest sale of each shop, add a `where` on the next line:

```wvlet run
val sales(shop, item, amount) = [
  ['east', 'pen', 10],
  ['east', 'ink', 30],
  ['west', 'pen', 20],
  ['west', 'pad', 5],
  ['west', 'ink', 15],
]

from sales
add row_number() over (
  partition by shop
  order by amount desc
) as position
where position = 1
```

To get the two largest sales of each shop, change the condition to `position <= 2`.

You can't call a window function in a `where`. This query on the daily sales from [Running Totals](./running-totals.md) fails:

```wvlet
val daily(day, amount) = [
  [1, 10],
  [2, 30],
  [3, 20],
  [4, 40],
]

from daily
where amount.sum over (order by day) > 30
```

```bash
Window functions are not supported here
```

Compute the window function in an `add` line, and filter on its column in the line below. The window then has all the rows of the table above the `add`, and the `where` removes rows afterward.
