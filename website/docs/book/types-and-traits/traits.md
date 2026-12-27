---
description: "Declare your own type with a trait and add functions to it."
sidebar_label: "10.3 Adding Functions with Traits"
title: "Adding Functions with Traits"
---

# Adding Functions with Traits

In [Chapter 4](../common-concepts/data-types.md), the type of a value decided which functions you can call. You can declare a type of your own that has more of them. An email address is a string with a structure, and its domain is the part after `@`:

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

## Summary

A declared type says what you expect. Wvlet checks names and types before a query reads any rows, and values when it writes them:

- A `table` declaration lists the columns of a table and their types. It doesn't create the table.
- `wvlet compile --strict` checks a file without running it, and reports a mistake with its position.
- A table that Wvlet creates from a declaration accepts only values of the declared types.
- A `trait` adds functions to a type.

[Declaring Types](../../syntax/types.md) covers more, such as how one declaration can include the columns of another.

You added rows to tables in this chapter, but each table was gone when the run ended. In [Chapter 11](../storing-tables/index.md), you learn how long a table exists and who can read it.
