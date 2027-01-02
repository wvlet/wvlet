---
description: "Declare types in Wvlet: table declarations give stored tables a static schema for type checking, traits attach methods to a type, type declares structural shapes and aliases, and extends composes them."
sidebar_label: Declaring Types
---

# Declaring types

Wvlet checks a query's column names and types when it compiles the query. For a file, it reads the types from the file. For a table in a database, it needs the table's columns. A declaration tells the compiler what those columns are, so the compiler reports a column that doesn't exist: as a warning, or with `--strict` as an error before anything runs.

```wvlet
table orders = {
  order_id: bigint
  status: string
}

-- Type-checks against the declaration above, and compiles to `select * from orders`
from orders
```

Three keywords declare types, and each makes a different promise:

- **`table`** declares a type stored in a database: a relation with columns, an optional location, and optional row methods.
- **`trait`** declares a method interface: methods that values of a type get. A trait never describes storage.
- **`type`** declares a type that makes neither promise: aliases, marker types, and structural shapes of rows or values.

## Declare the columns of a stored table {#declaring-table-schemas}

A `table` declaration describes a stored relation, its column names and types, so queries that read the table can be type-checked without connecting to the database. The declaration above is one example.

Declarations are contracts, not actions: nothing is created when a declaration is read. Writes materialize them. Appending to a declared table that does not exist yet creates it from the declared columns, and `create table <name>` reads its columns from the declaration (see [Managing Tables and Schemas](table-management.md#declare-a-tables-columns), which also covers column defaults, constraints, and `like`).

Instead of writing declarations by hand, you can generate them from a live database with [`wvlet catalog import`](../usage/catalog-import.md).

### Bind a declaration to a location

To describe a table that lives in a specific schema of your database, bind the declaration to its location with `in <catalog>.<schema>`:

```wvlet
table orders in mydb.sales = {
  order_id: bigint
  status: string
}

-- Both resolve through the bound declaration and compile to a scan of mydb.sales.orders
from sales.orders
from mydb.sales.orders
```

Writes that match a bound declaration land at the bound location, so a declared name never reads from one place and writes to another.

How bound declarations resolve:

- Catalog and schema names are matched case-insensitively, following SQL identifier semantics.
- A bare reference like `from orders` resolves through a bound declaration only when the binding matches the current catalog and schema of the compilation context, mirroring the search-path behavior of SQL engines.
- Connector names take precedence: a reference like `from myconnector.sales.orders` resolves through the connector configured in your profile, not through a bound declaration.
- Table declarations take precedence over the live database catalog, so committed declaration files act like a lockfile: the compile-time schema stays deterministic even when the database changes, while queries still execute against the real tables.

## Attach methods to a type with trait {#traits-method-interfaces}

A `trait` attaches reusable `def` members to a type, a method interface in the Scala or Rust sense. To declare a new kind of value, such as an IP address, extend a base type, then use it as a column type. The columns get the trait's methods:

```wvlet
trait ip_address extends string = {
  def country_name: string = sql"ip_to_country(${this})"
}

table access_logs = {
  time: timestamp
  client_ip: ip_address

  -- Row methods can call trait methods of the declared column types
  def client_country: string = client_ip.country_name
}

-- Both trait and row methods resolve directly on a scan of the declared table
from access_logs
select time, client_ip.country_name, _.client_country
```

A `def` inside a `table` is a row method: `_.client_country` calls it on each row. [Managing Tables and Schemas](table-management.md#row-methods) shows more.

A trait that re-opens an existing type with a *dialect scope* provides engine-specific implementations. The standard library defines its methods this way:

```wvlet
trait ip_address in duckdb extends string = {
  def country_name: string = sql"'N/A'"   -- DuckDB has no IP database
}
```

A trait with the name of a standard type adds its methods to those of the standard library. They come before the standard ones of the same name, for the engines and the numbers of arguments that they are defined for:

```wvlet
trait double = {
  def half: double = this / 2
}

from [[5.0::double]] as t(x)
select x.half, x.round(1)
```

Trait bodies carry `def` members only. Column fields are a compile-time error, because a trait never describes storage. Likewise, `in` on a trait always names an engine dialect; binding a trait to a `<catalog>.<schema>` location is an error (declare a `table` instead).

## Choose between table, trait, and type {#table-vs-trait-vs-type}

Everything these keywords declare is a type, as in Scala, where traits and classes all introduce types while the `type` keyword covers the general forms. `table` and `trait` are specialized kinds of type that add a promise; `type` is for declarations that make neither:

- **`table`**: a type committed to storage. A stored relation with columns, an optional `in <catalog>.<schema>` location, and optional row methods.
- **`trait`**: a type committed to being a method interface. New value domains (`trait ip_address extends string`) and engine-dialect method packages (`trait any in duckdb`). Never storage.
- **`type`**: the general form, making no commitment. Aliases and marker types (`type td_trino extends trino`), and structural row or value shapes used as column or parameter types (`type point = { x: long  y: long }` with `start: point`).

Only the `type` spellings that make a promise are deprecated, and each warns toward its specialized keyword. A `type` with columns that resolves a table reference is a storage claim and warns toward `table`. A `type` with only `def` members is a method interface and warns toward `trait`. Structural types, aliases, and markers are the permanent uses of `type` and never warn.

The `in` clause means one thing for each kind: on a `trait` or `def` it always names an engine dialect; on a `table` declaration, `create schema`, or `use` it always names a storage location.

## Compose declarations with extends {#composing-declarations-with-mixins}

Since `table` and `trait` are kinds of type, a declaration can combine others with a comma-separated `extends` list. Structural `type` shapes and `table` declarations contribute their columns, and `trait` parents contribute their `def` members, including dialect-scoped variants:

```wvlet
type timestamped = {
  created_at: timestamp
  updated_at: timestamp
}

trait auditable = { def is_recent: boolean = created_at > now() - '7 days':duration }

table events extends timestamped, auditable = {
  id: int
  label: string
}

from events
select created_at, id, _.is_recent
```

- The combined shape places mixed-in columns before the declaration's own columns, in parent-list order.
- A column reached through several parents with the same type appears once, so diamond mixins are fine. The same name with conflicting types is a compile-time error.
- Method precedence follows Scala 3: the declaration's own defs shadow mixed-in ones, and among parents the later one wins (`extends a, b` means b refines a).
- Because a trait never describes storage, a `trait` cannot extend a declaration that carries columns. That is a compile-time error pointing toward `table`.
- A `table` that extends a trait gains its methods. The single-parent forms (`trait ip_address extends string`, `type td_trino extends trino`) are the one-element case of the same list.
