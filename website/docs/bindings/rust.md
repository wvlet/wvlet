---
sidebar_label: Rust
description: "Run Wvlet queries in a Rust program with the wvlet crate: open a database, pass parameters, and read rows as your own types."
---

# Rust

*Not released yet: newer than 2026.12.3.*

The `wvlet` crate runs Wvlet queries in your Rust program on Wvlet's own [engine](../engines/wvlet-engine.md). No server is needed.

:::info Preview
The crate is new and may change. It isn't on crates.io yet.
:::

## Installation

1. Add the crate from GitHub. `serde` is needed only to read rows as your own types:

   ```toml
   [dependencies]
   wvlet = { git = "https://github.com/wvlet/wvlet" }
   serde = { version = "1", features = ["derive"] }
   ```

2. Install the native library `libwvlet`, which runs the queries. Download the package of your platform from a [GitHub release](https://github.com/wvlet/wvlet/releases) after 2026.12.3, and copy the files of its `lib/` folder to `~/.wvlet/lib/`:

   ```bash
   mkdir -p ~/.wvlet/lib
   tar xzf libwvlet-*-macos-arm64.tar.gz
   cp libwvlet-*/lib/* ~/.wvlet/lib/
   ```

The program loads the library when it opens the first connection, so building needs no library. It looks in this order:

1. The file that the environment variable `WVLET_LIBRARY_PATH` names.
2. The folder of the program, which suits a program that you ship with the library.
3. `~/.wvlet/lib/` (`$WVLET_HOME/lib/` if `WVLET_HOME` is set).

See [C and C++](c.md) for the platforms and what the library requires.

## Run queries

This program saves a table in a database folder and queries it:

```rust
use serde::Deserialize;
use wvlet::{params, Config, Connection};

#[derive(Debug, Deserialize)]
struct Fruit {
    id: i64,
    name: String,
}

fn main() -> wvlet::Result<()> {
    let db = Connection::open(Config::new().database("data/mydb"))?;
    db.query("from [[1, 'apple'], [2, 'banana']] as t(id, name) save to fruits", params![])?;

    let fruits: Vec<Fruit> = db.query("from fruits where name = ?", params!["banana"])?.rows_as()?;
    println!("{fruits:?}"); // [Fruit { id: 2, name: "banana" }]
    Ok(())
}
```

The table stays in the folder `data/mydb`, and another program that opens the same database reads it.

`Config` has these options:

- `database`: the [database](../usage/databases.md) that keeps the tables, as a folder or an `s3://`, `gs://`, or `az://` URI. It is created if it doesn't exist. Without it, tables live in memory and are gone when the connection closes.
- `base_dir`: the folder that relative paths resolve against (default: the current folder).
- `profile`: the name of a profile in `~/.wvlet/profiles.json`. Queries still run on the Wvlet engine, and `use <connector>` sends later ones to the profile's DuckDB or Trino.

Good to know:

- Manage data with Wvlet statements, not API calls. A query reads files directly (`from 'orders.parquet'`; see [File formats and options](../engines/wvlet-engine-tables-reference.md#file-formats-and-options) for the formats).
- A connection is one session. Models, tables, and the database chosen by `use` stay visible to later queries. It closes when it is dropped.
- Threads can share a connection; its queries run one at a time. Open one connection per thread to run queries in parallel.
- `query_sql()` runs SQL instead of Wvlet.
- `query()` reads the whole result into memory.

### Rows

`rows_as()` reads each row into a type that derives `Deserialize`, with a field per column. To read single values, use the rows:

```rust
let result = db.query("from fruits", params![])?;
for row in &result {
    println!("{}: {}", row.get::<i64>("id")?, row.get::<String>("name")?);
}
```

- Read a column that can be null as an `Option`.
- NaN and infinity inside a struct or a map are the strings `"NaN"`, `"Infinity"`, and `"-Infinity"`.
- When a result repeats a column name, read the values by position with `row.get_at(index)`.
- Decimals, dates, and timestamps are `String`s, so no digit is lost.

### Parameters

Write `?` in the query for each value, and pass the values with `params!`. A value is never read as query text, so it is safe to pass what a user typed:

```rust
use wvlet::{params, Param};

db.query("from orders where customer = ? and day > ?", params![name, Param::date("2026-01-31")])?;
```

- Strings, numbers, booleans, and `Option`s are passed as they are. In Wvlet, `= ?` with `None` finds the rows without a value.
- For other types, use `Param::decimal`, `date`, `time`, `timestamp`, or `timestamptz` with the value as text.

### Errors

A failed query returns `Error::Query`, with a `status_code` (such as `TABLE_NOT_FOUND`), a `message`, and the `location` of the mistake in the query, when it is known. `Error::Library` says that the native library is missing or too old, and `Error::Decode` that a value doesn't have the type you asked for.

### Stop a query

`db.cancel()` stops the query that another thread runs on the connection. That query fails with the status code `QUERY_CANCELLED`, and the connection stays usable.

### Query history

Queries are recorded in `~/.wvlet/history` on your computer, with their duration, status, and error, but without the values of parameters. [Query history](query-history.md) shows how to read, delete, and turn it off. To turn it off, pass `Config::new().history(false)`, or set the environment variable `WVLET_HISTORY=off`.
