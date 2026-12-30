---
sidebar_label: Embedding
description: "Run the Wvlet engine inside your own application, the way apps embed DuckDB or SQLite: from Java and Scala, from Python, and from C, C++, Rust, and other languages through libwvlet's C API."
---

# Embedding the Wvlet Engine

An application can open the Wvlet engine in its own process, run Wvlet queries over files and tables, and read the rows, the way apps embed DuckDB or SQLite. No server, database, or SQL generation is involved.

| Language | API | Results |
| --- | --- | --- |
| [Java and Scala](../bindings/jvm.md) | `WvletEmbed` | JVM values or JSON |
| [Python](../bindings/python.md) (preview) | `wvlet.connect()` | Tuples or dicts of Python values |
| [Rust](../bindings/rust.md) (preview) | The `wvlet` crate over `libwvlet` | Your own types, or values by column |
| [Node.js](../bindings/typescript.md) (preview) | `open()` of `@wvlet/wvlet/engine` | Objects of JavaScript values |
| [C, C++, and other languages](../bindings/c.md) (preview) | `libwvlet`'s C API, through a C foreign function interface | JSON |

```python
import wvlet

with wvlet.connect(base_dir="data") as conn:
    r = conn.query("from 'orders.parquet' group by o_orderstatus agg _.count as n")
    print(r.to_dicts())
```

Every binding returns the same result: columns with names and Wvlet types, and rows by column position. A connection is one session, so models and tables that one query defines stay visible to the next.

TypeScript can't run queries in-process yet: its [SDK](../bindings/typescript.md) compiles Wvlet to SQL. To run queries from Node.js, use the [npm CLI](../usage/install.md#npm).
