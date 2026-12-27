---
description: "Turn the values of a column into columns with pivot, and turn columns back into rows with unpivot."
sidebar_label: "5.3 Pivot Tables"
title: "Pivot Tables"
---

# Pivot Tables

`pivot` turns the values of a column into columns. Use it for a report that has one row for each shop and one column for each item. With two keys, `group by` would return a row for each combination instead:

```wvlet run
val sales(shop, item, amount) = [
  ['east', 'pen', 10],
  ['east', 'ink', 30],
  ['west', 'pen', 20],
  ['west', 'pad', 5],
  ['west', 'ink', 15],
]

from sales
pivot on item in ('pen', 'ink')
group by shop
agg amount.sum
```

Read the three lines as one step. `pivot on item` names the column whose values become columns, `group by shop` names the key of the rows, and `agg` computes the value of each cell. The `east` shop sold pens for 10 and ink for 30.

The list after `in` chooses the columns and their order. `pad` isn't in the list, so the result leaves out its sale. You can also write `pivot on item` without a list. Wvlet then makes a column for each item in the data, and `pad` is null for `east`, which sold none. With a list, you know the columns before the query runs, so the lines below can use them:

```wvlet run
val sales(shop, item, amount) = [
  ['east', 'pen', 10],
  ['east', 'ink', 30],
  ['west', 'pen', 20],
  ['west', 'pad', 5],
  ['west', 'ink', 15],
]

from sales
pivot on item in ('pen', 'ink')
group by shop
agg amount.sum
add pen + ink as total
```

## Turning Columns into Rows

`unpivot` turns columns into rows. A spreadsheet often has a column for each item, but to group by the item you need a row for each. For each row, `unpivot` returns one row for each column that you list:

```wvlet run
val totals(shop, pen, ink) = [
  ['east', 10, 30],
  ['west', 20, 15],
]

from totals
unpivot amount for item in (pen, ink)
order by shop, item
```

`amount` is the name of the new column for the values, and `item` is the name of the new column for the old column names. `pen` and `ink` have no quotes here, because they are column names and not values.

## Summary

`group by` returns one row for each value of the key, and that row holds the rows of its group. `agg` computes values from those rows:

- `_` stands for the rows of a group, and `_.count` counts them.
- An aggregate function such as `sum` takes many values and returns one.
- After `agg`, only the keys and the new columns are left. Filter rows above the `group by`, and filter groups below the `agg`.
- Two keys make one group for each combination that is in the data.
- `sum`, `avg`, `max`, and `count` skip nulls.
- `pivot` turns the values of a key into columns, and `unpivot` turns columns into rows.

[Grouping and Aggregation](../../syntax/aggregation.md) covers more ways to use a group.

`agg` returns fewer rows than it takes. In [Chapter 6](../window-functions/index.md), you compute the same totals and keep every row.
