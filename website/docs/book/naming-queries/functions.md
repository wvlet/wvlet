---
description: "Name an expression or a few lines of a query with def, and choose the right kind of name."
sidebar_label: "9.3 Functions"
title: "Functions"
---

# Functions

A model names a whole query. When only a part repeats, use `def`. It names an expression, and the result is a function that you call in a query:

```wvlet run
def with_tax(price: int): double = price * 1.1

val sales(shop, item, amount) = [
  ['east', 'pen', 10],
  ['east', 'ink', 30],
  ['west', 'pen', 20],
  ['west', 'pad', 5],
  ['west', 'ink', 15],
]

from sales
select item, amount, with_tax(amount) as amount_with_tax
```

The parameter `price` is an `int`. The type after the parentheses is the type of the result. The functions in [Chapter 4](../common-concepts/data-types.md) belong to a type, so you call them with a dot after the value. This `def` belongs to no type, so you put the value in the parentheses.

A `def` can also name lines of a query, such as a `where`. The `apply` operator then uses those lines on the table above:

```wvlet run
def of_shop(name: string) = where shop = name

val sales(shop, item, amount) = [
  ['east', 'pen', 10],
  ['east', 'ink', 30],
  ['west', 'pen', 20],
  ['west', 'pad', 5],
  ['west', 'ink', 15],
]

from sales
apply of_shop('east')
```

`of_shop` works on any table that has a `shop` column. A model always starts from the same table, and a `def` like this one starts from the table that you apply it to.

Like models, the `def`s in a folder are visible in all its files.

## Choosing a Kind of Name

Choose a name by who needs it.

| To name | Use | Visible in |
| --- | --- | --- |
| A value or a few rows | `val` | The rest of the file |
| A step of one query | `with` | The query that follows |
| A query | `model` | Every file in the folder |
| An expression or a few lines | `def` | Every file in the folder |

Start with a `with`, because its name can't affect other queries. When a second query needs the same steps, move them into a model.

## Summary

A name stands for the text that you wrote, and reading a model runs its query:

- `val` names a value or a small table that you write out.
- `with` names a step for the query that follows it.
- `model` names a query for every file in the folder, and it can have parameters.
- A model holds no rows, so its result is always up to date, and each read does the work again.
- `def` names an expression, or lines that you use with `apply`.

[Naming and Reusing Queries](../../syntax/data-models.md) covers more forms, such as reading a `.wv` file with `from`.

The parameters in this chapter had types. In [Chapter 10](../types-and-traits/index.md), you give types to the columns of a table too.
