# C / C++ / Rust (embedded engine)

:::info Preview
The C API is new. Release packages don't include `libwvlet` and `wvlet.h` yet, so build them from a Wvlet checkout.
:::

Run Wvlet queries inside a native application on Wvlet's own columnar [engine](../engines/wvlet-engine.md), through `libwvlet`'s C API. Any language with a C foreign function interface can call it: C, C++, Rust, Go (cgo), Zig, and others. The engine runs in-process: no server, no database, and no SQL generation.

## Build the library

```bash
git clone https://github.com/wvlet/wvlet.git
cd wvlet
./sbt wvcLib/nativeLink
```

The library is written to `target/out/native0.5/scala-<version>/wvc-lib/` as `libwvlet.dylib` (macOS), `libwvlet.so` (Linux), or `wvlet.dll` (Windows). The header is [`wvc-lib/src/main/resources/scala-native/wvlet.h`](https://github.com/wvlet/wvlet/blob/main/wvc-lib/src/main/resources/scala-native/wvlet.h).

## API

| Function | Returns |
| --- | --- |
| `wvlet_engine_open(config_json)` | An engine handle (> 0), or 0 for an invalid config. `config_json` is `{"baseDir":"data"}` or `NULL`. |
| `wvlet_engine_register_table(engine, name, path)` | A JSON response. Reads Parquet, Iceberg, JSON Lines, or CSV / TSV from a file or folder. |
| `wvlet_engine_query_json(engine, query)` | A JSON response with the rows of the last query. |
| `wvlet_engine_close(engine)` | 0, or -1 for an unknown or closed handle. |
| `wvlet_free_string(str)` | Releases a string that the library returned. |

- Strings are NUL-terminated UTF-8. Free every returned string with `wvlet_free_string`.
- Relative paths, in `register_table` and in queries (`from 'orders.parquet'`), resolve against `baseDir`.
- Statements run in order, so `save to` and `create table` results stay visible to later queries on the same engine.
- Any thread can call the API. Calls on one engine run one at a time; open one engine per thread to run queries in parallel.

A response is a JSON object with a `success` field:

```json
{"success":true,"result":{"columns":[{"name":"n","type":"long"}],"rows":[[5]]}}
{"success":false,"error":{"statusCode":"TABLE_NOT_FOUND","message":"Table not found: no_such_table","location":null}}
```

`location` gives the `line`, `column`, and `lineContent` of a compile error, and is `null` when the error has no source position. Rows are arrays by column position. Integers and doubles are JSON numbers; decimals, dates, and timestamps are strings, so no precision is lost; NULL is `null`. This is the same document as the [Java / Scala](jvm.md) result's `toJson`.

## C

```c
#include <stdio.h>
#include "wvlet.h"

int main(void) {
  int64_t engine = wvlet_engine_open("{\"baseDir\":\"data\"}");
  char *r = wvlet_engine_register_table(engine, "nation", "nation.parquet");
  wvlet_free_string(r);

  char *json = wvlet_engine_query_json(
      engine, "from nation where n_regionkey = 1 | agg _.count as n");
  printf("%s\n", json);
  wvlet_free_string(json);

  wvlet_engine_close(engine);
  return 0;
}
```

```bash
cc -I<dir of wvlet.h> -L<dir of libwvlet> app.c -lwvlet -o app
```

## C++

```cpp
#include <memory>
#include <string>
#include "wvlet.h"

std::string take(char *s) {
  std::unique_ptr<char, decltype(&wvlet_free_string)> owned(s, wvlet_free_string);
  return std::string(owned.get());
}

int main() {
  int64_t engine = wvlet_engine_open(R"({"baseDir":"data"})");
  take(wvlet_engine_register_table(engine, "nation", "nation.parquet"));
  std::string json = take(wvlet_engine_query_json(engine, "from nation | agg _.count as n"));
  wvlet_engine_close(engine);
  return 0;
}
```

## Rust

Declare the functions and link `wvlet` (for example with `println!("cargo:rustc-link-lib=wvlet")` in `build.rs`):

```rust
use std::ffi::{CStr, CString};
use std::os::raw::{c_char, c_int};

extern "C" {
    fn wvlet_engine_open(config_json: *const c_char) -> i64;
    fn wvlet_engine_register_table(engine: i64, name: *const c_char, path: *const c_char) -> *mut c_char;
    fn wvlet_engine_query_json(engine: i64, query: *const c_char) -> *mut c_char;
    fn wvlet_engine_close(engine: i64) -> c_int;
    fn wvlet_free_string(s: *mut c_char);
}

fn take(s: *mut c_char) -> String {
    let text = unsafe { CStr::from_ptr(s) }.to_string_lossy().into_owned();
    unsafe { wvlet_free_string(s) };
    text
}

fn main() {
    let config = CString::new(r#"{"baseDir":"data"}"#).unwrap();
    let engine = unsafe { wvlet_engine_open(config.as_ptr()) };
    let (name, path) = (CString::new("nation").unwrap(), CString::new("nation.parquet").unwrap());
    take(unsafe { wvlet_engine_register_table(engine, name.as_ptr(), path.as_ptr()) });
    let query = CString::new("from nation | agg _.count as n").unwrap();
    println!("{}", take(unsafe { wvlet_engine_query_json(engine, query.as_ptr()) }));
    unsafe { wvlet_engine_close(engine) };
}
```

Parse the response with any JSON library, such as `serde_json`.

## Compile to SQL

`libwvlet` also compiles Wvlet to SQL for other engines: `wvlet_compile_query_json` takes the [`wvc`](../usage/install.md) command-line arguments as a JSON array and returns `{"success":true,"sql":"..."}`. The [Python SDK](python.md) wraps it.
