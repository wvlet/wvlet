---
description: "Filter rows above a group by, and filter groups below the agg."
sidebar_label: "5.2 Filtering Groups"
title: "Filtering Groups"
---

# Filtering Groups

You can filter the rows before you group them, or filter the groups after `agg`. The table that `agg` returns has the key and the new columns. It doesn't have the rows of the group anymore. This query tries to filter the sales too late:

```wvlet
val sales(shop, item, amount) = [
  ['east', 'pen', 10],
  ['east', 'ink', 30],
  ['west', 'pen', 20],
  ['west', 'pad', 5],
  ['west', 'ink', 15],
]

from sales
group by shop
agg amount.sum as total
where amount >= 10
```

```bash
Column not found: amount (available: shop, total)
```

The error follows from the rule in [Chapter 3](../table-flow/available-columns.md). A line can use only the columns that the line above returns. A `where` therefore does a different job in each position:

- Above the `group by`, it filters the sales, and `agg` computes values from the sales that are left.
- Below the `agg`, it filters the groups by their new columns.

This query uses both. It ignores sales below 10, and then keeps the shops with a total above 35:

```wvlet run
val sales(shop, item, amount) = [
  ['east', 'pen', 10],
  ['east', 'ink', 30],
  ['west', 'pen', 20],
  ['west', 'pad', 5],
  ['west', 'ink', 15],
]

from sales
where amount >= 10
group by shop
agg amount.sum as total
where total > 35
```

With all five sales, each shop has a total of 40. The first `where` removes the `pad` sale, so the total of `west` is 35, and the second `where` removes `west`.
