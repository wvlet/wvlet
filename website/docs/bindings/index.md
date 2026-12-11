
# Language Bindings

Wvlet provides SDKs for various programming languages. Some run queries in your application on Wvlet's embedded [engine](../engines/wvlet-engine.md); others compile Wvlet queries to SQL for another engine.

| Language | Run queries in-process | Compile to SQL |
| --- | --- | --- |
| [Java / Scala](jvm.md) | ✅ | ✅ |
| [C / C++ / Rust](c.md) (and other languages with a C FFI) | ✅ preview | ✅ |
| [Python](python.md) | planned | ✅ |
| [TypeScript / JavaScript](typescript.md) | planned | ✅ |

## Available SDKs

### [Python SDK](python.md) 
[![PyPI version](https://badge.fury.io/py/wvlet.svg)](https://pypi.org/project/wvlet/)

The Python SDK provides native performance with easy installation via pip:

```bash
pip install wvlet
```

```python
from wvlet import compile

sql = compile("from users select name, age where age > 18")
print(sql)  # SELECT name, age FROM users WHERE age > 18
```

**Features:**
- Native library for high-performance compilation
- Automatic CLI fallback
- Support for all Wvlet features
- Integration with pandas, DuckDB, SQLAlchemy

### [TypeScript/JavaScript SDK](typescript.md)
[![npm version](https://badge.fury.io/js/@wvlet%2Fwvlet.svg)](https://www.npmjs.com/package/@wvlet/wvlet)

The TypeScript SDK enables Wvlet compilation in Node.js and browsers:

```bash
npm install @wvlet/wvlet
```

```typescript
import { WvletCompiler } from '@wvlet/wvlet';

const compiler = new WvletCompiler();
const sql = compiler.compile('from users select name, age where age > 18');
console.log(sql);  // SELECT name, age FROM users WHERE age > 18
```

**Features:**
- Pure JavaScript via Scala.js compilation
- Works in browsers and Node.js
- Full TypeScript support
- No native dependencies

### [Java / Scala (embedded engine)](jvm.md)

Run queries in-process on the JVM, with no server or database:

```scala
import wvlet.lang.embedded.WvletEmbed

val engine = WvletEmbed.open()
engine.registerTable("orders", "data/orders.parquet")
val result = engine.query("from orders group by o_orderstatus agg _.count as n")
println(result.toJson)
engine.close()
```

**Features:**
- Wvlet's columnar engine in your process: Parquet, Iceberg, JSON, and CSV tables
- Works from Scala and Java (`AutoCloseable`, index-based result accessors)
- Rows as JVM values or JSON

### [C / C++ / Rust (embedded engine)](c.md)

Run queries in-process from any language with a C foreign function interface, through `libwvlet`'s C API:

```c
int64_t engine = wvlet_engine_open("{\"baseDir\":\"data\"}");
wvlet_free_string(wvlet_engine_register_table(engine, "orders", "orders.parquet"));
char *json = wvlet_engine_query_json(engine, "from orders group by o_orderstatus agg _.count as n");
// {"success":true,"result":{"columns":[...],"rows":[...]}}
wvlet_free_string(json);
wvlet_engine_close(engine);
```

## Planned SDKs

- **Python and TypeScript:** run queries in-process, on the same engine API.
- **Rust:** a Cargo crate with a safe wrapper over the C API.
- **Go:** a Go module over the C API with cgo.
- **Ruby:** a gem with native extensions.

## Native Library

The Python SDK and the C API use the same native library (`libwvlet`), built with Scala Native. Its C API is declared in [`wvlet.h`](https://github.com/wvlet/wvlet/blob/main/wvc-lib/src/main/resources/scala-native/wvlet.h).

### Supported Platforms

| Platform | x86_64 | ARM64 |
|----------|--------|-------|
| Linux    | ✅     | ✅    |
| macOS    | ❌     | ✅    |
| Windows  | ✅     | ✅    |

✅ Supported | ❌ Not Supported

## Contributing

We welcome contributions to add more language bindings! If you're interested in creating an SDK for your favorite language:

1. Check the [Python SDK implementation](https://github.com/wvlet/wvlet/tree/main/sdks/python) as a reference
2. Use the C API declared in [wvlet.h](https://github.com/wvlet/wvlet/blob/main/wvc-lib/src/main/resources/scala-native/wvlet.h)
3. Follow the language's best practices for packaging and distribution
4. Submit a pull request with your implementation

For questions or discussions about language bindings, please use [GitHub Discussions](https://github.com/wvlet/wvlet/discussions).
