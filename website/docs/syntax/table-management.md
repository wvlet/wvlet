# Managing Tables and Schemas

Create, write, change, and drop schemas, tables, and views with Wvlet statements. The same statements run on the [Wvlet engine](../engines/wvlet-engine.md) and compile to the SQL of each connector, so scripts don't need `execute sql"..."` for catalog work. For a walkthrough of files and tables on the Wvlet engine, start with [Tables and Files](../engines/wvlet-engine-tables.md).

## Schemas

Create or drop a schema (a namespace for tables). Modifiers such as `if not exists` follow the name:

```wvlet
create schema staging
create schema staging if not exists

drop schema staging
drop schema staging if exists
```

`in '<uri>'` gives a schema a storage location, and `with key: value` options set engine properties. Both become schema properties on engines that have them, such as Trino's `WITH (location = ...)`. Engines without them, such as DuckDB, reject the statement:

```wvlet
create schema sales in 's3://bucket/sales/' if not exists
create schema sales in 's3://bucket/sales/' with owner: 'etl'
```

To drop a schema with the tables it holds, add `cascade: true`:

```wvlet
drop schema staging if exists with cascade: true
```

## Declare a table's columns

A `table` declaration lists a table's columns with the same `name: type` notation as `type` definitions. A declaration changes nothing in the database. It only gives the compiler the columns for type checking, so you can keep declarations in shared files that other scripts `import`:

```wvlet
table users = {
  id: int
  name: string
  created_at: timestamp
}
```

### Column defaults

`= expr` after a column's type gives it a default. The default becomes a `DEFAULT` clause in the `CREATE TABLE` of `create table` and of a table that `append to` creates, so an insert that omits the column gets the default:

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

A column reused through `like` or `extends` keeps its default. Engines whose `CREATE TABLE` has no `DEFAULT` clause, such as Trino, reject a create with column defaults at compile time instead of dropping them.

### Column constraints

`primary key`, `unique`, and `not null` after a column's type declare constraints, and the engine enforces them on every write:

```wvlet
table users = {
  id: int primary key
  email: string unique not null
  name: string
  active: boolean not null = true
}
```

Constraints go into the `CREATE TABLE` the same way defaults do, and `like` and `extends` keep them. Engines without column constraints in `CREATE TABLE`, such as Trino, reject the create at compile time.

A [keyed `append to ... on <keys>`](#keyed-append-insert-or-update) needs no declared constraints. Declare them when you want the engine to enforce the keys that your pipeline assumes.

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

- Columns from parents come first, in the order of the parent list.
- A column that two parents give with the same type appears once. The same name with different types is a compile-time error.
- `create table` and creation on write make all the columns.
- One declaration can't use both `extends` and `like`.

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

A declaration can hold `def` members: expressions over the table's columns that queries can call. A method works on a scan of the table and on a model that has the table's type (`model all_users: users = { ... }`):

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

`create table` makes a declared table in the database. It takes nothing after the table name, because the columns come from the `table` declaration. It follows SQL's rules:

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

## Write query results to tables

`save to` and `append to` have two forms that compile to the same statement. The flow form ends a query, which suits interactive work:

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

Writing to a missing table creates it. `save to` always creates or replaces the table. `append to` creates a missing table before it inserts rows. When a `table` declaration is in scope, the new table gets the declared column types, not the types of the first query:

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

| Statement | Table missing | Table exists |
|-----------|---------------|--------------|
| `save to t` | Created from the query | Replaced with the new query result |
| `save to t if not exists` | Created from the query | Nothing happens (seed once) |
| `append to t` | Created (with the declared columns, if any), then rows inserted | Rows are appended |
| `create table t` | Created from the declaration | Error (as in SQL) |
| `create table t if not exists` | Created from the declaration | Nothing happens |
| `create or replace table t` | Created from the declaration | Dropped and recreated empty |

## Delete rows

Select the rows with `from` and `where`, then end with `delete`:

```wvlet
from users
where deleted_at < current_date() - '1 year':duration
delete
```

`delete` removes every row that the query above it selects. Run the query without `delete` first to check the rows.

## Update rows

`update` follows the same pattern as `delete`: select the rows with `where`, then set the new values. The input must be filters over one table.

```wvlet
from users
where last_login < current_date() - '1 year':duration
update status = 'dormant', updated_at = now()
```

The Wvlet engine doesn't run `update` yet. Use a keyed `append to`, or run the statement on a connector such as DuckDB.

## Keyed append (insert or update) {#keyed-append-insert-or-update}

`append to ... on <keys>` inserts or updates. A row whose key columns match an existing row replaces that row's other columns, and the other rows are inserted. Plain `append to` only inserts. Both the flow and block forms work, and connectors run it as `MERGE INTO`:

```wvlet
from staged_users
append to users on user_id

append to metrics on date, metric_name {
  from daily_metrics
}
```

`append to ... on` matches columns by name. A row with a NULL key is always inserted.

## Change a table's columns

`reshape` changes a table's columns with the column operators of queries (`add`, `rename ... as`, `exclude`, and `cast ... as`) in a block. SQL's `alter table` works too. The operations run in order, one `ALTER TABLE` statement each:

```wvlet
reshape users {
  add email: string
  rename name as full_name
  exclude age
  cast user_id as long
}
```

You can run a `reshape` again safely: `add` does nothing when the column exists with that type, `exclude` when the column is gone, and `cast` when the column has the target type.

`set` and `drop` change a column's `not null` constraint and default, with the syntax of column declarations (`active: boolean not null = true`):

```wvlet
reshape users {
  set email not null      -- ALTER COLUMN email SET NOT NULL
  set active = true       -- ALTER COLUMN active SET DEFAULT true
  drop email not null     -- ALTER COLUMN email DROP NOT NULL
  drop active default     -- ALTER COLUMN active DROP DEFAULT
}
```

- Existing rows keep their values. An added column is NULL in them, unless it has a default.
- `set c not null` fails when an existing row has a NULL in `c`.
- On the Wvlet engine, a column in a key can't be excluded.
- When a `table` declaration and the database differ, [`wvlet catalog diff`](../usage/catalog-import.md#detecting-schema-drift) writes the `reshape` block that makes them match.

## Rename tables and schemas

```wvlet
rename table users to customers
rename schema staging to archive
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

The Wvlet engine doesn't run views yet. Run them on a connector such as DuckDB or Trino.

## Attach other databases

`import database '<path>' as <name>` opens another database under an alias, so its tables are addressable as `<name>.<table>`. What the path can name depends on the engine:

- On the Wvlet engine, the path is the folder of an [L-Store database](../engines/wvlet-engine-lstore.md#databases), local or on S3, GCS, or Azure.
- On DuckDB, the path is a database file, or a URI whose scheme selects the engine, such as `postgres://`.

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

- Without `as`, the alias is the last part of the path without its database file extension: `'archive.duckdb'` is `archive`. A URI or name that gives no plain name needs `as`.
- `import '<path>' as <name>` is the short form, and `use '<path>' as <name>` is the older spelling. The Wvlet formatter prints `import database`.
- `import` names a database, and `use` switches to it: after the import, `use archive` makes `archive` the current database on the Wvlet engine.
- On DuckDB, options pass through to the engine (`read_only: true` becomes `READ_ONLY`), and `engine: '<name>'` overrides the engine that the path selects.
