---
description: "Filter, change, and add up the elements of an array with lambdas, without turning the array into rows."
sidebar_label: "8.3 Lambdas"
title: "Lambdas"
---

# Lambdas

A lambda is a small function that you write in place. In [Arrays and `unnest`](./arrays-and-unnest.md), `transform` called one for each element of an array. Several other functions take a lambda too, so you can work on the elements without making a row for each:

```wvlet run
val baskets(id, prices) = [
  [1, [2, 8]],
  [2, [5]],
  [3, []],
]

from baskets
select
  id,
  prices.filter(p -> p > 4) as high_prices,
  prices.exists(p -> p > 4) as has_high_price
```

- `filter` keeps the elements for which the lambda returns true.
- `exists` returns true if the lambda returns true for at least one element.

The part before `->` names the element, and you can choose any name. It exists only in the lambda. The result still has one row for each basket, and basket 3 is there with an empty array.

## Computing One Value

`reduce` combines all the elements into one value. Its lambda has two parameters, so they are in parentheses:

```wvlet run
val baskets(id, prices) = [
  [1, [2, 8]],
  [2, [5]],
  [3, []],
]

from baskets
select id, prices.reduce(0, (sum, p) -> sum + p) as total
```

`reduce` starts with 0 and calls the lambda for each element. `sum` is the result so far, and `p` is the element. For basket 1, it computes 0 + 2, and then 2 + 8. An empty array returns the start value, so basket 3 has a total of 0.

## Lambdas or `unnest`

Use a lambda when the question is about one row, such as the total of a basket. Use `unnest` when it is about the elements of many rows, such as the item that is in the most baskets. For that question, each element needs its own row, so that `group by` can put equal elements together.

## Summary

One value can hold many values. An array holds a list of them, and `unnest` returns one row for each element:

- `items[1]` returns the first element, and `items.length` returns the number of elements.
- `transform`, `filter`, `exists`, and `reduce` call a lambda on the elements of an array.
- `cross join unnest(...)` leaves out rows with an empty array, and `left join unnest(...) on true` keeps them.
- `to_array` collects the rows of a group into an array.
- A struct holds named fields, and a dot reads one of them.

[Unnest](../../syntax/unnest.md) shows other ways to use `unnest`. [Expressions and Types](../../syntax/expressions.md#arrays-maps-and-structs) covers more functions of arrays, and *maps*, which hold values that you look up by a key.

You now know the main operators of Wvlet. The [Syntax](../../syntax/index.md) page lists all of them. In [Chapter 9](../naming-queries/index.md), you give names to queries so that you can use them again.
