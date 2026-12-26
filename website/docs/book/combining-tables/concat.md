---
description: "Put the rows of two tables into one table with concat."
sidebar_label: "7.3 Stacking Rows with concat"
title: "Stacking Rows with concat"
---

# Stacking Rows with `concat`

A join adds columns. When two tables have the same columns and different rows, such as the sales of two months, use `concat` to put all the rows into one table. The query in braces returns the rows to add:

```wvlet run
val january(item, amount) = [['pen', 10], ['ink', 30]]
val february(item, amount) = [['pen', 25]]

from january
add 'jan' as month
concat {
  from february
  add 'feb' as month
}
```

The result has two rows from January and one from February. `concat` doesn't compare the rows, so nothing is matched and nothing is lost. The `add` lines record which table each row came from. Without them, the result can't tell you.

`concat` matches the columns by position, and it ignores their names. If the second table has its columns in another order, the values end up in the wrong columns, and the query still runs:

```wvlet run
val january(item, amount) = [['pen', 10], ['ink', 30]]
val february(amount, item) = [[25, 'pen']]

from january
concat {
  from february
}
```

The row from February has `25` as its item and `pen` as its amount. To prevent this mistake, end the query in the braces with a `select` that lists the columns in the right order.

Wvlet does report a missing column. If one table has two columns and the other has one, you get an error before the query runs: `concat needs the same number of columns on both sides, but got 2 and 1`.

## Summary

`join` returns one row for each pair of rows that matches its condition. `concat` returns the rows of both tables:

- A row with two matches appears twice, and a row with no match is left out.
- Before you add up a column after a join, check what one row of the table stands for.
- `left join` also keeps the rows of the table above that have no match, with null in the other table's columns.
- If both tables have a column with the same name, write the table name before it.
- `concat` matches columns by position.

[Combining Tables](../../syntax/joins.md) covers the other joins, and `intersect` and `except`, which compare the rows of two tables.

In this chapter, each column held one value in each row. In [Chapter 8](../arrays-and-structs/index.md), one row holds a list of values in a column.
