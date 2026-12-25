---
description: "Change the columns of a table with add, rename, exclude, shift, and select, and know which columns stay."
sidebar_label: "4.2 Adding, Renaming, and Removing Columns"
title: "Adding, Renaming, and Removing Columns"
---

# Adding, Renaming, and Removing Columns

`add`, `rename`, `exclude`, and `shift` keep every column that you don't name:

```wvlet run
val items(name, price, qty) = [
  ['pen', 2, 10],
  ['ink', 8, 3],
  ['pad', 5, 4],
  ['cup', 9, 1],
]

from items
add price * qty as total
rename name as item
exclude qty
shift total
```

- `add` appends a column on the right.
- `rename` changes a column's name. The lines below can use only the new name.
- `exclude` removes columns.
- `shift` moves columns to the left end.

No line after `add` names `price`, and `price` is still in the result. You write only the change. If someone adds a column to the table later, that column stays in the result too.

`where`, `order by`, and `limit` also keep every column. They filter or sort the rows.

Other operators return a new set of columns, and the lines below can't use the old ones:

- `select` returns only the columns you list, in that order. Use it to choose the columns of the result, often on the last line. A query doesn't need a `select`.
- `group by` with `agg` returns the columns you group by and the columns that `agg` creates. Read the two lines as one step. `agg` can use the rows of each group, so it could add up `o_totalprice` in Chapter 2. The lines below `agg` can use only `c_mktsegment`, `orders`, and `revenue`.
- `count` returns the number of rows, and `describe` returns the names and types of the columns.
