---
sidebar_label: Your Application
description: "Use Wvlet from Python, Java, Scala, C, Rust, TypeScript, or any JDBC tool: run queries in your process on the Wvlet engine, or compile them to SQL."
---


# Language Bindings

Use Wvlet from your own code. Some bindings run queries in your process on the [Wvlet engine](../engines/wvlet-engine.md), and most of them compile Wvlet queries to SQL for another engine. See [Embedding](../engines/wvlet-engine-embedding.md) for what the in-process engine gives your application.

| Language | Run queries in-process | Compile to SQL |
| --- | --- | --- |
| [Java / Scala](jvm.md) | ✅ | ✅ |
| [JDBC](jdbc.md): DBeaver, DataGrip, Spark, Java apps | ✅ preview | |
| [Python](python.md) | ✅ preview | ✅ |
| [Rust](rust.md) | ✅ preview | ❌ *Not released yet: newer than 2026.12.3.* |
| [C / C++](c.md) (and other languages with a C FFI) | ✅ preview | ✅ |
| [TypeScript / JavaScript](typescript.md) | ✅ preview (Node.js) | ✅ *Not released yet: newer than 2026.12.3 (the in-process engine).* |

## Available SDKs

### [Python SDK](python.md)
[![PyPI version](https://badge.fury.io/py/wvlet.svg)](https://pypi.org/project/wvlet/)

`pip install wvlet` installs a wheel with the native library for your platform:

```bash
pip install wvlet
```

Run a query on the engine in your Python process:

```python
import wvlet

with wvlet.connect(base_dir="data") as conn:
    r = conn.query("from 'orders.parquet' group by o_orderstatus agg _.count as n")
    print(r.rows)
```

Or compile a query to SQL for another engine:

```python
from wvlet import compile

sql = compile("from users select name, age where age > 18")
print(sql)  # select name, age from users where age > 18
```

### [TypeScript/JavaScript SDK](typescript.md)
[![npm version](https://badge.fury.io/js/@wvlet%2Fwvlet.svg)](https://www.npmjs.com/package/@wvlet/wvlet)

*Not released yet: newer than 2026.12.3 (running queries).*

The TypeScript SDK runs queries in Node.js, and compiles them to SQL in Node.js and browsers:

```bash
npm install @wvlet/wvlet
```

```typescript
import { open } from '@wvlet/wvlet/engine';

const db = await open({ baseDir: 'data' });
const { rows } = await db.query("from 'orders.parquet' group by o_orderstatus agg _.count as n");
console.log(rows);
await db.close();
```

Or compile a query to SQL for another engine:

```typescript
import { compile } from '@wvlet/wvlet';

const sql = compile('from users select name, age where age > 18');
console.log(sql);  // select name, age from users where age > 18
```

It is pure JavaScript, compiled with Scala.js, so it needs no native library.

### [JDBC](jdbc.md)

Query files from DBeaver, DataGrip, Spark, or any JDBC application, with the engine running in-process (`jdbc:wvlet:/path/to/data`) or on a [Wvlet server](../usage/remote-server.md) (`jdbc:wvlet://host`). SQL and Wvlet both work.

### [Java / Scala (embedded engine)](jvm.md)

Run queries in-process on the JVM, with no server or database:

```scala
import wvlet.lang.embedded.WvletEmbed

val engine = WvletEmbed.open()
val result = engine.query("from 'data/orders.parquet' group by o_orderstatus agg _.count as n")
println(result.toJson)
engine.close()
```

It works from Scala and Java, reads Parquet, Iceberg, JSON, and CSV data, and returns rows as JVM values or JSON.

### [Rust](rust.md)

*Not released yet: newer than 2026.12.3.*

Run a query on the engine in your Rust program, with rows as your own types:

```rust
let db = Connection::open(Config::new().database("data/mydb"))?;
let fruits: Vec<Fruit> = db.query("from fruits where name = ?", params!["banana"])?.rows_as()?;
```

### [C / C++ (embedded engine)](c.md)

Run queries in-process from any language with a C foreign function interface, through `libwvlet`'s C API:

```c
int64_t engine = wvlet_engine_open("{\"baseDir\":\"data\"}");
char *json = wvlet_engine_query_json(engine, "from 'orders.parquet' group by o_orderstatus agg _.count as n");
// {"success":true,"result":{"columns":[...],"rows":[...]}}
wvlet_free_string(json);
wvlet_engine_close(engine);
```

## Planned SDKs

- **Go:** a Go module over the C API with cgo.
- **Ruby:** a gem with native extensions.

## Native Library

The Python SDK, the Rust crate, and the C API use the same native library (`libwvlet`), built with Scala Native. The Python wheels bundle it for each platform below. Its C API is declared in [`wvlet.h`](https://github.com/wvlet/wvlet/blob/main/wvc-lib/src/main/resources/scala-native/wvlet.h).

### Supported Platforms

| Platform | x86_64 | ARM64 |
|----------|--------|-------|
| Linux    | ✅     | ✅    |
| macOS    | ❌     | ✅    |
| Windows  | ✅     | ✅    |

✅ Supported | ❌ Not Supported

## Contributing

To add a binding for another language:

1. Read the [Python SDK](https://github.com/wvlet/wvlet/tree/main/sdks/python) as an example.
2. Call the C API declared in [wvlet.h](https://github.com/wvlet/wvlet/blob/main/wvc-lib/src/main/resources/scala-native/wvlet.h).
3. Package it the way the language's users expect.
4. Open a pull request.

Ask questions about language bindings in [GitHub Discussions](https://github.com/wvlet/wvlet/discussions).
