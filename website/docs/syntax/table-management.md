---
description: "Write query results to tables with save to and append to, insert or update by key, delete and update rows, declare a table's columns and constraints, change columns with reshape, and manage schemas, views, and attached databases."
---

# Managing Tables and Schemas

A query reads tables. The statements on this page change them: write a query's result to a table, add or replace rows, declare the columns a table must have, change those columns later, and organize tables into schemas. Use them when a result should outlive the query, such as a cleaned table that later queries read or a daily job that adds new rows.

The same statements run on the [Wvlet engine](../engines/wvlet-engine.md) and compile to the SQL of each connector, so scripts don't need `execute sql"..."` for catalog work. For where tables and files live on the Wvlet engine, start with [Tables and Files](../engines/wvlet-engine-tables.md).

```wvlet
-- Create a table from a query, replacing any earlier table of that name
from [[1, 'alice', 'active'], [2, 'bob', 'active']] as t(id, name, status)
save to users;

-- Insert or update rows by key
from [[2, 'bob', 'dormant'], [3, 'carol', 'active']] as t(id, name, status)
append to users on id;

from users
order by id
```

Read it as three statements, separated by `;`:

1. `save to users` writes the two rows as a new table `users`.
2. `append to users on id` updates the row whose `id` already exists (bob) and inserts the other (carol).
3. `from users` reads the table back.

Running the script again gives the same three rows: `save to` replaces the table, and the keyed append updates rows instead of adding copies.

## Write query results to tables

A write is a query whose last line says where its rows go. Two statements cover most work:

- `save to t` replaces the table `t` with the query's rows and columns, creating it if it is missing. A column that the query doesn't have is gone from the table.
- `append to t` adds the query's rows to `t`, creating it if it is missing.

Because `save to` replaces, re-running a script gives the same table. Use `append to` when each run brings new rows, such as one day's events.

Both statements have two forms that compile to the same statement. The flow form ends a query, which suits interactive work: you look at the rows first, then add the last line.

```wvlet
from orders
where amount > 0
save to cleansed_orders
```

The block form names the target first, so a pipeline script shows what each statement writes before its query:

```wvlet
save to cleansed_orders {
  from orders
  where amount > 0
}

append to events(id, name) {
  from staged_events
}
```

`append to` matches the query's columns to the table's columns by name, in any order. Columns the query leaves out get their default value or NULL. A column selected as `t.id` is named `id`; give an expression a name, as in `total = price * n`. Rows whose column names are not table columns at all, such as unnamed rows, fill the columns by position. Some names matching and others not is an error. To fill columns whose names differ, list them, as in `append to events(id, name)`: the query's columns then fill them in order.

When the compiler can't know the query's columns, such as those of `sql"..."`, `wvlet run` asks the database for their names before it appends the rows. `wvlet compile` can't ask, so it reports an error: select the columns by name, or list the target columns.

### Write files and Iceberg tables

Give `save to` and `append to` a quoted path to write a file or an Iceberg table instead of a table: `save to 'out/orders.parquet'`. See [Save results](../engines/wvlet-engine-tables.md#save-results) for examples and [File formats and options](../engines/wvlet-engine-tables-reference.md#file-formats-and-options) for every option.

### Seed a table once {#seeding-a-table-once}

`save to` replaces the table by default. With `if not exists`, the statement does nothing when the table exists, so running the script again never overwrites or duplicates data:

```wvlet
save to calendar if not exists {
  from date_dimension_source
}
```

### Automatic table creation

Writing to a missing table creates it, so most pipelines need no `create table`. When a [`table` declaration](#declare-a-tables-columns) is in scope, the new table gets the declared column types, not the types of the first query:

```wvlet
table events = {
  id: long
  name: string
}

-- In an empty database: creates events with (id: long, name: string), then inserts the rows
append to events {
  from [[1, 'click'], [2, 'view']] as t(id, name)
}
```

[What each statement does](#what-each-statement-does) lists the result for a missing and an existing table.

## Insert or update rows by key {#keyed-append-insert-or-update}

`append to ... on <keys>` inserts or updates. A row whose key columns match an existing row replaces that row's other columns, and the other rows are inserted. A table column that the incoming rows don't have keeps its value, and gets its default in an inserted row. Plain `append to` only inserts.

Use it when a source can send the same row twice, such as a daily export that repeats yesterday's changes. Re-running the write leaves one row per key, as the example at the top of this page shows. Both forms work:

```wvlet
from staged_users
append to users on user_id

append to metrics on date, metric_name {
  from daily_metrics
}
```

`append to ... on` matches columns by name, not by position. A column that the table doesn't have is an error: leave it out with `exclude note`. With a column list, as in `append to users(user_id, name) on user_id`, the listed columns are filled in order. A row with a NULL key is always inserted. When several incoming rows have the key of one table row, the append fails, since the result would depend on their order. Connectors run it as `MERGE INTO`.

On the Wvlet engine, two commands that insert the same new key at the same time don't store it twice: one of them fails with `COMMIT_CONFLICT`. Run it again, and it updates the row that the other one inserted. This holds for [L-Store](../engines/wvlet-engine-lstore.md) and Iceberg tables, and for a merge with `when unmatched` too.

### Append rows made from the same table {#append-from-same-table}

A plain `append to` an L-Store or Iceberg table doesn't check whether the rows its query read are still there when it commits. This matters when the query reads the table it appends to and other commands write that table at the same time:

- **Loads of only the new rows**, such as those later than the table's `max(ts)`: two loads at the same time can both append the same rows. Append by key in every load, so that one of them fails with `COMMIT_CONFLICT`. Run it again, and its query reads the rows that the other one added:

  ```wvlet
  from staged_events
  where ts >= (from events select max(ts))
  append to events on event_id
  ```

  With the key, `>=` is safe, and it also loads late rows that have the latest `ts`. Run the first load without the filter, since `max(ts)` of an empty table is NULL and no row passes.

- **Copies of the table's own rows:** when another command deletes or replaces the rows during the append, the copies are still added. On L-Store, so are copies that `append to ... on` inserts under new keys. Don't run such an append at the same time as a command that deletes or replaces rows of the table, such as `delete`, `save to`, or a keyed append.

When another command drops the table during an append, the append fails with `COMMIT_CONFLICT` instead of making the table again. Run it again to create the table from the query's rows.

A [declared unique key](#column-constraints) protects plain appends too: of two that add the same key at the same time, one fails.

### Merge rows with when clauses {#merge-when-clauses}

Add `when` clauses to decide what happens to each row, for example to apply a feed of changes that marks deleted rows:

```wvlet
from user_changes
append to users on user_id
  when matched and new.op = 'delete' then delete
  when matched then update visits = users.visits + new.visits, name = new.name
  when unmatched then insert
```

- `when matched`: a table row whose key an incoming row has. It takes `update <column> = <expression>, ...` or `delete`.
- `when unmatched`: an incoming row whose key the table doesn't have. It takes `insert`, which fills the table's columns by name, or `insert <column> = <expression>, ...`.
- `when missing`: a table row whose key no incoming row has. It takes `update` or `delete`, so a full snapshot can remove the rows it no longer lists: `when missing then delete`.
- Add `and <condition>` to a clause to apply it to some rows only. Clauses are tried in order, and the first one whose condition holds applies. Rows that no clause applies to stay as they are, so without a `when unmatched` clause nothing is inserted.
- In the clauses, `new.<column>` is the incoming row and `<table>.<column>` is the table row. A bare column name works when only one of the two rows has that column.

The table must exist. A merge fails when several incoming rows match one table row. With access control, a keyed append needs `write` on the table, and a merge also needs `read`. Connectors run it as `MERGE INTO`, and SQL `MERGE INTO` statements run as the same merge. `when missing` runs on the Wvlet engine and DuckDB, but not on Trino or Snowflake, which have no `WHEN NOT MATCHED BY SOURCE`.

## Delete rows

Select the rows with `from` and `where`, then end with `delete`:

```wvlet
from users
where deleted_at < current_date() - '1 year':duration
delete
```

`delete` removes every row that the query above it selects. Because the query is an ordinary query, you can run it without `delete` first to check the rows.

## Update rows

`update` follows the same pattern as `delete`: select the rows with `where`, then set the new values. The input must be filters over one table.

```wvlet
from users
where last_login < current_date() - '1 year':duration
update status = 'dormant', updated_at = now()
```

On the Wvlet engine, `update` changes in-memory tables. For a table in an L-Store or Iceberg warehouse, use a [merge](#merge-when-clauses) with `when matched then update`.

## Declare a table's columns

A `table` declaration lists a table's columns with the same `name: type` notation as `type` definitions. A declaration changes nothing in the database. It gives the compiler the columns for type checking, and it tells writes which columns and types to create. Keep declarations in shared files that other scripts `import`:

```wvlet
table users = {
  id: int
  name: string
  created_at: timestamp
}
```

### Column defaults

`= expr` after a column's type gives it a default. An insert that omits the column gets the default:

```wvlet
table signups = {
  id: int primary key
  email: string not null
  status: string = 'active'
}

create or replace table signups;

-- status gets its default
append to signups (id, email) {
  from [[1, 'a@example.com'], [2, 'b@example.com']] as t(id, email)
};

from signups
```

The default becomes a `DEFAULT` clause in the `CREATE TABLE` of `create table` and of a table that `append to` creates. On the Wvlet engine, a default must be a literal. A SQL engine, such as DuckDB, also takes an expression:

```wvlet
table users = {
  id: int
  name: string
  active: boolean = true
  created_at: timestamp = now()
}

create table users

-- active and created_at get their defaults
append to users (id, name) {
  from new_signups select id, name
}
```

### Column constraints

`primary key`, `unique`, and `not null` after a column's type declare constraints, and the engine enforces them on every write. Declare them when a mistake upstream, such as a duplicate id, should stop the write instead of reaching later queries:

```wvlet
table users = {
  id: int primary key
  email: string unique not null
  name: string
  active: boolean not null = true
}
```

Constraints go into the `CREATE TABLE` the same way defaults do. A [keyed `append to ... on <keys>`](#keyed-append-insert-or-update) needs no declared constraints. Declare them when you want the engine to enforce the keys that your pipeline assumes.

### Reuse columns with `like`

`table <name> like <source>` declares a table with the same columns as another declaration, so you write the columns once. Type checking, `create table`, and creation on write all use the source's columns:

```wvlet
table users_backup like users

from users
append to users_backup   -- creates users_backup with the columns of users if it is missing
```

### Combine columns with `extends`

`extends a, b, c` builds a declaration from several parents. A `type` or `table` parent adds its columns, and a `trait` parent adds its methods. The declaration's own columns come after them:

```wvlet
type timestamped = {
  created_at: timestamp
  updated_at: timestamp
}

trait auditable = {
  def is_recent: boolean = created_at > now() - '7 days':duration
}

table events extends timestamped, auditable = {
  id: int
  label: string
}

-- events has columns (created_at, updated_at, id, label), and the methods of auditable
from events
where _.is_recent
```

The [Reference](#extends-and-like) lists how parents combine.

### Bind a declaration to a location

`in <catalog>.<schema>` binds a declaration to the table's location. References then type-check and compile to qualified scans without a connection to the catalog, and writes go to that location. See [Declaring Types](types.md#bind-a-declaration-to-a-location) for how names resolve:

```wvlet
table events in mydb.analytics = {
  id: int
  label: string
}

-- Reads and writes both resolve to mydb.analytics.events
from analytics.events
create table analytics.events if not exists
```

[`wvlet catalog import`](../usage/catalog-import.md) writes this form for every table of your database.

### Row methods

A declaration can hold `def` members: expressions over the table's columns that queries can call. Name a rule once, such as what counts as an active user, and every query uses the same rule. A method works on a scan of the table and on a model that has the table's type (`model all_users: users = { ... }`):

```wvlet
table users = {
  id: int
  name: string
  deleted_at: timestamp

  def is_active: boolean = deleted_at is null
}

from users
where _.is_active
```

## Create and drop tables

`create table` makes a declared table in the database, empty. It takes nothing after the table name, because the columns come from the `table` declaration. It follows SQL's rules:

```wvlet
create table users                  -- an error if the table exists
create table users if not exists    -- skips an existing table
create or replace table users       -- drops and recreates the table, empty

drop table users
drop table users if exists

truncate users                      -- deletes all rows and keeps the table
```

`create table` without a `table` declaration of that name is a compile-time error.

Most pipelines don't need `create table`: `save to` and `append to` create a declared table when it is missing (see [Automatic table creation](#automatic-table-creation)). Use `create table` for a table that only other systems write to.

:::caution
On the Wvlet engine, `drop table` of a warehouse table deletes its folder. See [Keep tables across sessions](../engines/wvlet-engine-tables.md#persistent-tables) for the operations that delete data.
:::

## Change a table's columns

`reshape` changes a table's columns and keeps its rows. It uses the column operators of queries (`add`, `rename ... as`, `exclude`, and `cast ... as`) in a block, so changing a table reads like changing a query's output. SQL's `alter table` works too.

```wvlet
reshape users {
  add email: string
  rename name as full_name
  exclude age
  cast user_id as long
}
```

The operations run in order, one `ALTER TABLE` statement each. Existing rows keep their values. An added column is NULL in them. `add` takes no default: set one for later rows with `set <column> = <value>`.

You can run a `reshape` again safely: `add` does nothing when the column exists with that type, `exclude` when the column is gone, and `cast` when the column has the target type. A migration script can keep its `reshape` blocks and run them on every deploy.

`set` and `drop` change a column's `not null` constraint and default, with the syntax of column declarations (`active: boolean not null = true`):

```wvlet
reshape users {
  set email not null      -- ALTER COLUMN email SET NOT NULL
  set active = true       -- ALTER COLUMN active SET DEFAULT true
  drop email not null     -- ALTER COLUMN email DROP NOT NULL
  drop active default     -- ALTER COLUMN active DROP DEFAULT
}
```

When a `table` declaration and the database differ, [`wvlet catalog diff`](../usage/catalog-import.md#detecting-schema-drift) writes the `reshape` block that makes them match.

## Rename tables and schemas

```wvlet
rename table users to customers
rename schema staging to archive
```

These are statements of their own, so they can't be inside of the `{ }` of a model, a subquery, or a flow.

On the Wvlet engine, `rename schema` works only in an [L-Store](../engines/wvlet-engine-lstore.md) database. DuckDB doesn't support it.

## Schemas

A schema is a namespace for tables, such as `staging` or `marts`. Create or drop one. Modifiers such as `if not exists` follow the name:

```wvlet
create schema staging
create schema staging if not exists

drop schema staging
drop schema staging if exists
```

`in '<uri>'` gives a schema a storage location, and `with key: value` options set engine properties. Engines without schema properties, such as DuckDB, reject them; see [Engine support](#engine-support):

```wvlet
create schema sales in 's3://bucket/sales/' if not exists
create schema sales in 's3://bucket/sales/' with owner: 'etl'
```

To drop a schema with the tables it holds, add `cascade: true`:

```wvlet
drop schema staging if exists with cascade: true
```

## Views

A view saves a query in the database, for other tools such as BI tools and SQL clients. Like `save to`, it has both forms, and it replaces a view of the same name:

```wvlet
-- Flow form: write the query, then save it
from users
where active = true
save as view active_users

-- Block form: name the view first
save as view active_users {
  from users
  where active = true
}

drop view active_users
drop view active_users if exists
```

On the Wvlet engine, a view lasts until the session ends, and it can't be saved in a stored database. To keep the result, save it as a table, or save the view on a connector such as DuckDB or Trino.

## Attach other databases

`import database '<path>' as <name>` opens another database under an alias, so its tables are addressable as `<name>.<table>`. Use it to read an archive or another team's database next to your own:

```wvlet
-- Attach a local DuckDB file
import database 'archive.duckdb' as archive

from archive.events
where year = 2025

-- Attach a PostgreSQL database (the scheme selects the engine)
import database 'postgres://host/mydb' as pg

-- Pass engine options with `with`
import database 'archive.duckdb' as archive with read_only: true
```

`import` names a database, and `use` switches to it: after the import, `use archive` makes `archive` the current database on the Wvlet engine. [Attaching databases](#attaching-databases) lists what the path can name on each engine.

## Reference

### What each statement does

| Statement | Table missing | Table exists |
|-----------|---------------|--------------|
| `save to t` | Created from the query | Replaced with the new query result |
| `save to t if not exists` | Created from the query | Nothing happens (seed once) |
| `append to t` | Created (with the declared columns, if any), then rows inserted | Rows are appended |
| `append to t on k` | Created, then rows inserted | Rows with a matching `k` are replaced, other rows are inserted |
| `append to t on k when ...` | Error | Each `when` clause updates, deletes, or inserts the rows it applies to |
| `create table t` | Created from the declaration | Error (as in SQL) |
| `create table t if not exists` | Created from the declaration | Nothing happens |
| `create or replace table t` | Created from the declaration | Dropped and recreated empty |

- `save to` always creates or replaces the table. `append to` creates a missing table before it inserts rows.
- `append to t` matches columns by name (by position when no name is a table column); `append to t (c1, c2)` fills the listed columns in order. `append to t on k` matches columns by name and fails for a column that the table doesn't have, or fills the listed ones in `append to t (k, c1) on k`. A row with a NULL key is always inserted. Connectors run a keyed append as `MERGE INTO`.
- `update` takes filters over one table as its input.

### Engine support

| Feature | Wvlet engine | Connectors |
| --- | --- | --- |
| Column defaults and constraints in `create table` | Yes, enforced on every write. A default must be a literal, not an expression such as `now()` | Engines whose `CREATE TABLE` has no `DEFAULT` clause or column constraints, such as Trino, reject the create at compile time instead of dropping them |
| `update` | In-memory tables; for stored tables, use a merge with `when matched then update` | Yes, such as DuckDB |
| `when missing` in a merge | Yes | DuckDB; not Trino or Snowflake |
| Views | In memory, until the session ends | Yes, such as DuckDB and Trino |

- `create schema ... in '<uri>'` and its `with` options become schema properties on engines that have them, such as Trino's `WITH (location = ...)`. Engines without them, such as DuckDB, reject the statement.
- On the Wvlet engine, `drop table` of a warehouse table deletes the table's folder.

### Declarations

- A declaration changes nothing in the database. `create table`, `save to`, and `append to` use it to create a missing table.
- A column reused through `like` or `extends` keeps its default and constraints.
- A method (`def`) works on a scan of the table and on a model that has the table's type.

### extends and like {#extends-and-like}

- Columns from parents come first, in the order of the parent list, then the declaration's own columns.
- A column that two parents give with the same type appears once. The same name with different types is a compile-time error.
- `create table` and creation on write make all the columns.
- One declaration can't use both `extends` and `like`.

### reshape

- The operations run in order, one `ALTER TABLE` statement each.
- `add` does nothing when the column exists with that type, `exclude` when the column is gone, and `cast` when the column has the target type.
- `set c not null` fails when an existing row has a NULL in `c`.
- On the Wvlet engine, a column in a key can't be excluded.
- An added column is NULL in existing rows, and `add` takes no default.

### Attaching databases

What the path of `import database` can name depends on the engine:

- On the Wvlet engine, the path is the folder of an [L-Store database](../engines/wvlet-engine-lstore.md#databases), local or on S3, GCS, or Azure. `':memory:'` makes an empty in-memory database, which lasts until the session ends.
- On DuckDB, the path is `':memory:'`, a database file, or a URI whose scheme selects the engine, such as `postgres://`. Options pass through to the engine (`read_only: true` becomes `READ_ONLY`), and `engine: '<name>'` overrides the engine that the path selects.

Naming:

- Without `as`, the alias is the last part of the path without its database file extension: `'archive.duckdb'` is `archive`. A URI or name that gives no plain name needs `as`.
- `import '<path>' as <name>` is the short form, and `use '<path>' as <name>` is the older spelling. The Wvlet formatter prints `import database`.
