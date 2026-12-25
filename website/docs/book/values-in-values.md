---
description: "Arrays and structs in Wvlet: an array holds many values in one row, a struct holds named values, and unnest returns one row for each element of an array."
sidebar_label: 8. One Value Can Hold Many
title: One Value Can Hold Many
---

# One Value Can Hold Many

What do you do when one row has a list of things, such as the items in a basket? Data from applications often looks like this. You saw such a column in [Chapter 5](./groups-hold-rows.md), where one row held all the sales of a shop. *One value can hold many values. An array holds a list of them, and `unnest` returns one row for each element of the list.*

## An Array Holds a List of Values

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

## `unnest` Returns One Row for Each Element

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

## An Empty Array Returns No Rows

Basket 3 isn't in the result of the first `unnest` query. Its array is empty, so there is no row to pair it with, and a join leaves out a row that has no pair, as you saw in [Chapter 7](./joins-pair-rows.md).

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

## `to_array` Collects Rows into an Array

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

## A Struct Holds Named Values

The elements of an array have positions. A *struct* holds values that have names, and each one can have a different type. Braces make a struct, and a dot reads one of its values:

```wvlet run
val orders(id, buyer) = [
  [1, {name: 'Ann', city: 'Oslo'}],
  [2, {name: 'Bob', city: 'Rome'}],
]

from orders
where buyer.city = 'Oslo'
select id, buyer.name as buyer_name
```

The names inside a struct are called *fields*. If you use a field that doesn't exist, the error lists the ones that do. `buyer.town` fails with this message:

```bash
Could not find key "town" in struct. Candidate entries: "name", "city"
```

## An Array of Structs Is a Table Inside a Row

An array can hold structs. Each struct has the same fields, so the array has the shape of a table, with a row for each struct and a column for each field. An order with several lines often looks like this one:

```wvlet run
val orders(id, lines) = [
  [1, [{item: 'pen', qty: 2}, {item: 'ink', qty: 1}]],
  [2, [{item: 'pad', qty: 5}]],
]

from orders
cross join unnest(lines) as t(line)
select id, line.item, line.qty
```

`unnest` returns one row for each struct, and `line.item` reads a field of it. After the `select`, each column holds one value in each row.

The groups in Chapter 5 have the same form. In `select shop, _ as sales_of_shop`, the column holds an array with one struct for each sale. That is how one row can hold all the rows of a group.

## Summary

One value can hold many values. An array holds a list of them, and `unnest` returns one row for each element:

- `items[1]` returns the first element, and `items.length` returns the number of elements.
- `transform` calls a lambda on each element of an array.
- `cross join unnest(...)` leaves out rows with an empty array, and `left join unnest(...) on true` keeps them.
- `to_array` collects the rows of a group into an array.
- A struct holds named fields, and a dot reads one of them.

[Unnest](../syntax/unnest.md) shows other ways to use `unnest`. [Expressions and Types](../syntax/expressions.md#arrays-maps-and-structs) covers more functions of arrays, and *maps*, which hold values that you look up by a key.

You now know the main operators of Wvlet. The [Syntax](../syntax/index.md) page lists all of them. In [Chapter 9](./names-stand-for-queries.md), you give names to queries so that you can use them again. In [Chapter 9](./names-stand-for-queries.md), you give names to queries so that you can use them again. In [Chapter 9](./names-stand-for-queries.md), you give names to queries so that you can use them again.
