---
description: "Choose a value for each row with if and case, and handle null before other conditions."
sidebar_label: "4.5 Conditions with if and case"
title: "Conditions with if and case"
---

# Conditions with `if` and `case`

You used `if` in [Null Values](./null-values.md) to choose one of two values for each row. To choose from more than two, add `else if`:

```wvlet run
val items(name, price) = [
  ['pen', 2],
  ['ink', 8],
  ['pad', 5],
]

from items
add
  if price > 6 then 'high'
  else if price > 3 then 'middle'
  else 'low'
  as level
```

Wvlet checks the conditions from top to bottom and takes the first one that is true. The price of `ink` is above 6 and above 3, and `ink` gets `'high'`, because that condition comes first.

An `if` is an expression, so it has a type like any other value. Use values of the same type after `then` and `else`. An `if` always needs an `else`.

A comparison such as `price > 6` isn't true if the price is null, so that row goes to the `else`. If your column can have nulls, test for them in the first `if`.

## Comparing One Value

When every condition compares the same value, use `case`:

```wvlet run
val items(name, price) = [
  ['pen', 2],
  ['ink', 8],
  ['pad', 5],
]

from items
add
  case name
    when 'pen' then 'writing'
    when 'ink' then 'writing'
    else 'paper'
  as kind
```

`case name` takes the value to compare, and each `when` has a value that it can be equal to. Without an `else`, a row that matches no `when` gets null.
