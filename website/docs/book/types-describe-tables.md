---
description: "Declare types in Wvlet so that mistakes surface before a query runs: table declarations list the columns of a table, traits add functions to a type, and strict mode turns warnings into errors."
sidebar_label: 10. A Type Is Checked Before the Query Runs
title: A Type Is Checked Before the Query Runs
---

# A Type Is Checked Before the Query Runs

How do you find a mistake in a query before it runs for an hour? In [Chapter 1](./getting-started.md), a misspelled column failed at once, because Wvlet knew the columns of the sample data. In this chapter, you tell Wvlet about your own data. *A declared type says which columns and types you expect. Wvlet checks the names and types in a query before it reads any rows, and it checks the values when it writes them.*

The examples use files, so open a terminal and create an empty folder for them.

## A `table` Declaration Lists the Columns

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

## A New Table Gets the Declared Types

The declaration also says what to create. This file adds two rows to `orders` and reads them. The `append to` line adds the rows of the query above to a table, and creates the table if it doesn't exist. [Chapter 11](./where-tables-live.md) explains it further:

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

## Parameters Have Types Too

In [Chapter 9](./names-stand-for-queries.md), each parameter of a model or a `def` had a type. Wvlet compares the value you pass with that type:

```wvlet title="wrong_argument.wv"
model orders_after(first_id: int) = {
  from orders
  where order_id > first_id
}

from orders_after('ten')
```

```bash
wvlet compile --strict -f wrong_argument.wv
```

```bash
[TYPE_ERROR] Type mismatch: parameter 'first_id' of 'orders_after' is int, got string
from orders_after('ten') (wrong_argument.wv:6:19)
                  ^
```

The type of a parameter also tells the next reader what to pass.

## A `trait` Adds Functions to a Type

In [Chapter 4](./every-value-has-a-type.md), the type of a value decided which functions you can call. You can declare a type of your own that has more of them. An email address is a string with a structure, and its domain is the part after `@`:

```wvlet title="users.wv"
trait email extends string = {
  def domain: string = this.split_part('@', 2)
}

table users = {
  name: string
  address: email
}

from [
  ['Ann', 'ann@example.com'],
  ['Bob', 'bob@example.org'],
] as t(name, address)
append to users

from users
select name, address.domain as domain
```

`trait email extends string` declares the type `email`. An `email` has all the functions of a `string`, and also `domain`. In the body, `this` stands for the value on which you call the function. `this.split_part('@', 2)` splits the string at each `@` and returns the second part.

The table `users` declares its column `address` as an `email`, so you can call `domain` on it:

```bash
wvlet run -f users.wv
```

```bash
┌────────┬─────────────┐
│  name  │   domain    │
│ string │   string    │
├────────┼─────────────┤
│ Ann    │ example.com │
│ Bob    │ example.org │
├────────┴─────────────┤
│ 2 rows               │
└──────────────────────┘
```

The rule for finding the domain is now in one place. Every query that reads `users` can call `address.domain`, and none of them needs to repeat it.

## Declare the Tables That Others Read

A declaration takes a few lines, and you have to update it when the table changes. That work pays off when a table outlives the query that made it, or when several people read it. For a small `val` table in one file, Wvlet reads the columns from the table itself, so a declaration would add nothing.

If the tables are already in a database, you don't need to type the declarations. The command [`wvlet catalog import`](../usage/catalog-import.md) writes them for you.

## Summary

A declared type says what you expect. Wvlet checks names and types before a query reads any rows, and values when it writes them:

- A `table` declaration lists the columns of a table and their types. It doesn't create the table.
- `wvlet compile --strict` checks a file without running it, and reports a mistake with its position.
- A table that Wvlet creates from a declaration accepts only values of the declared types.
- A `trait` adds functions to a type.

[Declaring Types](../syntax/types.md) covers more, such as how one declaration can include the columns of another.

You added rows to tables in this chapter, but each table was gone when the run ended. In [Chapter 11](./where-tables-live.md), you learn how long a table exists and who can read it.
