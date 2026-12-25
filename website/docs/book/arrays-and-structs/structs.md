---
description: "Store named values in one struct, and read an array of structs as a table."
sidebar_label: "8.2 Structs"
title: "Structs"
---

# Structs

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

## Arrays of Structs

An array can hold structs, and such an array is a table inside a row. Each struct has the same fields, so the array has the shape of a table, with a row for each struct and a column for each field. An order with several lines often looks like this one:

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
