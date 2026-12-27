---
description: "Store a list in one value, turn its elements into rows with unnest, and collect rows into an array."
sidebar_label: "8.1 Arrays and unnest"
title: "Arrays and unnest"
---

# Arrays and `unnest`

An *array* is a list of values that have the same type. Square brackets make an array. In this table, the column `items` holds the items of each basket:

```wvlet run
val baskets(id, items) = [
  [1, ['pen', 'ink']],
  [2, ['pad']],
  [3, []],
]

from baskets
add
  items.length as num_items,
  items[1] as first_item,
  items.contains('ink') as has_ink
```

An array is a value like any other, so it has a type and functions. `length` returns the number of elements, and `contains` checks whether an element is in the array. `items[1]` returns the first element, because positions start at 1. Basket 3 is empty, so its first element is null.

The type of `items` is `array(string)`, and that isn't a `string`. This query fails:

```wvlet
val baskets(id, items) = [
  [1, ['pen', 'ink']],
  [2, ['pad']],
  [3, []],
]

from baskets
add items.upper as upper_items
```

```bash
array(string) has no method 'upper'
```

`upper` is a function of `string`, and only the elements are strings. To call a function on each element, use `transform`:

```wvlet run
val baskets(id, items) = [
  [1, ['pen', 'ink']],
  [2, ['pad']],
  [3, []],
]

from baskets
add items.transform(x -> x.upper) as upper_items
```

`x -> x.upper` is a *lambda*, which is a small function that you write in place. `transform` calls it once for each element. `x` is the element, and the part after `->` is the new value.

## Rows from an Array

Which item is in the most baskets? `group by` makes a group for each value of a column, so each item needs its own row. `unnest` makes those rows:

```wvlet run
val baskets(id, items) = [
  [1, ['pen', 'ink']],
  [2, ['pad']],
  [3, []],
]

from baskets
cross join unnest(items) as t(item)
select id, item
```

`unnest(items)` turns the array of a basket into a table with one row for each element. `as t(item)` names that table `t` and its column `item`. `cross join` is a join without a condition. It pairs each basket with every row of its own small table, so basket 1 has two rows.

Each item is now a value in its own row, so you can use every operator from the earlier chapters. In the next table, basket 2 has a pen too:

```wvlet run
val baskets(id, items) = [
  [1, ['pen', 'ink']],
  [2, ['pad', 'pen']],
  [3, []],
]

from baskets
cross join unnest(items) as t(item)
group by item
agg _.count as num_baskets
order by num_baskets desc
```

The pen is in two baskets, and the other items are in one each.

## Empty Arrays

An empty array returns no rows. Basket 3 isn't in the result of the first `unnest` query. Its array is empty, so there is no row to pair it with, and a join leaves out a row that has no pair, as you saw in [Chapter 7](../combining-tables/joins.md).

The solution is the same as in that chapter. A `left join` keeps the row and puts null in the new column. A `left join` needs a condition, and `true` accepts every pair:

```wvlet run
val baskets(id, items) = [
  [1, ['pen', 'ink']],
  [2, ['pad']],
  [3, []],
]

from baskets
left join unnest(items) as t(item) on true
select id, item
```

## Arrays from Rows

`unnest` turns an array into rows. The aggregate function `to_array` does the reverse, and turns the rows of a group into an array:

```wvlet run
val sales(id, item) = [
  [1, 'pen'],
  [1, 'ink'],
  [2, 'pad'],
]

from sales
group by id
agg item.to_array as items
```

You can therefore take an array apart, filter or join its elements as rows, and collect them again. The elements can come back in another order. If you filter out every element of an array, the result has no row for it.
