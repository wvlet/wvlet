---
description: "Declare the columns and types of a table, and check a query without running it."
sidebar_label: "10.1 Declaring Tables"
title: "Declaring Tables"
---

# Declaring Tables

A `table` declaration has the name of a table, its columns, and their types. Create this file:

```wvlet title="tables.wv"
table orders = {
  order_id: int
  status: string
}
```

The declaration doesn't create a table. It describes one. The next query reads `orders`, and it misspells a column:

```wvlet title="wrong_column.wv"
from orders
select order_id, state
```

`wvlet compile` checks a query without running it. With `--strict`, it reports each mistake as an error:

```bash
wvlet compile --strict -f wrong_column.wv
```

```bash
[COLUMN_NOT_FOUND] Column not found: state (available: order_id, status)
select order_id, state (wrong_column.wv:2:18)
                 ^
```

The message has the file, the line, and the position of the mistake. No table `orders` exists yet, so Wvlet found the mistake with the declaration alone.

Without `--strict`, Wvlet prints a warning for this mistake and continues. The declaration can be out of date, so Wvlet looks for the column again in the real table when the query runs. Use `--strict` when you check files that others depend on.

## Creating a Declared Table

A new table gets the declared types. The declaration also says what to create. This file adds two rows to `orders` and reads them. The `append to` line adds the rows of the query above to a table, and creates the table if it doesn't exist. [Chapter 11](../storing-tables/index.md) explains it further:

```wvlet title="new_orders.wv"
from [[1, 'open'], [2, 'closed']] as t(order_id, status)
append to orders

from orders
where status = 'open'
```

`from` with rows in brackets reads those rows. It is another way to write a small table, and `t(order_id, status)` names the table and its columns.

```bash
wvlet run -f new_orders.wv
```

```bash
┌──────────┬────────┐
│ order_id │ status │
│   int    │ string │
├──────────┼────────┤
│        1 │ open   │
├──────────┴────────┤
│ 1 rows            │
└───────────────────┘
```

The table has the declared types, so it accepts only values of those types. This file adds an order with a word as its ID:

```wvlet title="wrong_value.wv"
from [['one', 'open']] as t(order_id, status)
append to orders
```

```bash
wvlet run -f wrong_value.wv
```

```bash
Could not convert 'one' to long
```

This check happens while the query runs, because Wvlet has to convert each value. The table doesn't get the wrong value. Wvlet also warns about a duplicate definition of `orders`, because two files in the folder now write to a table of that name. You can ignore the warning here. Without the declaration, this `append to` would create `order_id` as a `string` column, and the mistake would appear later, in a query that adds or compares the IDs.

## When to Declare a Table

Declare the tables that others read. A declaration takes a few lines, and you have to update it when the table changes. That work pays off when a table outlives the query that made it, or when several people read it. For a small `val` table in one file, Wvlet reads the columns from the table itself, so a declaration would add nothing.

If the tables are already in a database, you don't need to type the declarations. The command [`wvlet catalog import`](../../usage/catalog-import.md) writes them for you.
