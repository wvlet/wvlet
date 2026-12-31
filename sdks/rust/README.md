# Wvlet for Rust

Run [Wvlet](https://wvlet.org/) queries in your Rust program, with tables in memory or in a database folder. No server is needed.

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

The crate isn't on crates.io yet. See [the guide](https://wvlet.org/wvlet/docs/bindings/rust) for how to add it and install its native library.

## Development

`make -C wvc-lib rust-sdk` runs the tests against the library that `./sbt wvcLib/nativeLink` builds. To use another library, run `WVLET_HISTORY=off WVLET_LIBRARY_PATH=<file> cargo test`, which keeps test queries out of your query history.
