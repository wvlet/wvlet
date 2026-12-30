---
sidebar_label: C, C++, and Rust
---

# C / C++ / Rust (embedded engine)

:::info Preview
The C API is new. Releases after v2026.12.0 include `libwvlet` packages; for an earlier version, build the library from a Wvlet checkout.
:::

Run Wvlet queries inside a native application on Wvlet's own columnar [engine](../engines/wvlet-engine.md), through `libwvlet`'s C API. Any language with a C foreign function interface can call it: C, C++, Rust, Go (cgo), Zig, and others. The engine runs in-process: no server, no database, and no SQL generation.

## Download the library

Each [GitHub release](https://github.com/wvlet/wvlet/releases) has a `libwvlet-<version>-<platform>` package. Download the one for your platform:

| Platform | Package | Requires |
| --- | --- | --- |
| macOS (Apple silicon) | `libwvlet-<version>-macos-arm64.tar.gz` | macOS 14 or later |
| Linux x86_64 | `libwvlet-<version>-linux-x64.tar.gz` | glibc 2.35 or later (Ubuntu 22.04, Debian 12), libcurl, zlib |
| Linux ARM64 | `libwvlet-<version>-linux-arm64.tar.gz` | glibc 2.35 or later, libcurl, zlib |
| Windows x64 | `libwvlet-<version>-windows-x64.zip` | Microsoft Visual C++ Redistributable |
| Windows ARM64 | `libwvlet-<version>-windows-arm64.zip` | Microsoft Visual C++ Redistributable |

A package has `include/wvlet.h`, `lib/` with the shared library, and `LICENSE`. On Windows, `lib/` also has the import library `wvlet.lib` and the curl and zlib DLLs that `wvlet.dll` loads. Check a download against `libwvlet-<version>-SHA256SUMS.txt` in the same release.

On Linux, install libcurl and zlib if they are missing, for example `apt-get install libcurl4 zlib1g`.

When running your program, put `lib/` on the library path: `LD_LIBRARY_PATH` (Linux), `DYLD_LIBRARY_PATH` (macOS), or `PATH` (Windows). On Linux and macOS you can instead link with `-Wl,-rpath,<path to lib>`. On Windows you can copy the DLLs next to your program.

## Build from source

```bash
git clone https://github.com/wvlet/wvlet.git
cd wvlet
./sbt wvcLib/nativeLink
```

The library is written to `target/out/native0.5/scala-<version>/wvc-lib/` as `libwvlet.dylib` (macOS), `libwvlet.so` (Linux), or `wvlet.dll` (Windows). The header is [`wvc-lib/src/main/resources/scala-native/wvlet.h`](https://github.com/wvlet/wvlet/blob/main/wvc-lib/src/main/resources/scala-native/wvlet.h).

## API

| Function | Returns |
| --- | --- |
| `wvlet_engine_open_json(config_json)` | Opens an engine with [options](#open-a-database), or `NULL`. Returns a JSON response with its handle, `{"success":true,"engine":1}`, or the error. |
| `wvlet_engine_open(config_json)` | The same, returning only the handle (> 0), or 0 when the engine can't open. |
| `wvlet_engine_query_json(engine, query)` | Runs Wvlet statements and returns a JSON response with the rows of the last query. |
| `wvlet_engine_query_arrow(engine, query, callback, user_data)` | Runs Wvlet statements and passes the rows of the last query to `callback` as [Arrow IPC streams](https://arrow.apache.org/docs/format/Columnar.html#ipc-streaming-format), one complete stream per call. Returns a JSON response without rows. |
| `wvlet_engine_query_json_with(engine, query, options_json)`, `wvlet_engine_query_arrow_with(engine, query, options_json, callback, user_data)` | The same with [options](#query-parameters), such as the values of parameters. |
| `wvlet_engine_cancel(engine)` | Stops the query that another thread is running, which then fails with `QUERY_CANCELLED`. The engine stays usable. Returns 0, or -1 for an unknown or closed handle. |
| `wvlet_engine_close(engine)` | 0, or -1 for an unknown or closed handle. |
| `wvlet_free_string(str)` | Releases a string that the library returned. |

- Strings are NUL-terminated UTF-8. Free every returned string with `wvlet_free_string`.
- Manage data with Wvlet statements, not API calls. A query reads files directly (`from 'orders.parquet'`; see [File formats and options](../engines/wvlet-engine-tables-reference.md#file-formats-and-options) for the formats). Relative paths resolve against `baseDir`.
- An engine is one session, like a REPL. Definitions such as `model nation = { from 'nation.parquet' }`, tables written by `save to` or `create table`, and the database chosen by `use` stay visible to later calls. A later definition of the same name replaces the earlier one, and a call that fails keeps none of its definitions. Open another engine for a separate session.
- Any thread can call the API. Calls on one engine run one at a time; open one engine per thread to run queries in parallel.

A response is a JSON object with a `success` field:

```json
{"success":true,"result":{"columns":[{"name":"n","type":"long"}],"rows":[[5]]}}
{"success":false,"error":{"statusCode":"TABLE_NOT_FOUND","message":"Table not found: no_such_table","location":null}}
```

`location` gives the `line`, `column`, and `lineContent` of a compile error, and is `null` when the error has no source position. Rows are arrays by column position. Integers and doubles are JSON numbers; decimals, dates, and timestamps are strings, so no precision is lost; NULL is `null`. This is the same document as the [Java / Scala](jvm.md) result's `toJson`.

## Open a database

```c
char *r = wvlet_engine_open_json("{\"baseDir\":\"data\",\"database\":\"mydb\"}");
```

- `database` is an [L-Store database](../engines/wvlet-engine-lstore.md): a folder, relative to `baseDir`, or an `s3://`, `gs://`, or `az://` URI. It is created if it is missing. Tables that `save to` writes are stored there, and other processes can read them. Without `database`, tables live in memory until the engine closes.
- `profile` is the name of a profile in `~/.wvlet/profiles.json`, whose connectors queries can reach.
- An unknown option is an error.

## Query parameters

Write `?` for each value, and pass the values in order:

```c
char *r = wvlet_engine_query_json_with(engine,
    "from items where name = ? and added >= ?",
    "{\"params\":[\"it's\",{\"type\":\"date\",\"value\":\"2026-01-31\"}]}");
```

- Values are bound as typed values, so quotes in a string need no escaping, and a value can't change the query.
- Strings, numbers, booleans, and `null` are plain JSON. Other types are an object with a `type` (`decimal`, `double`, `date`, `time`, `timestamp`, or `timestamptz`) and a `value` string.
- `"language":"sql"` runs SQL text, and `"language":"auto"` detects the language.

## C

```c
#include <stdio.h>
#include "wvlet.h"

int main(void) {
  int64_t engine = wvlet_engine_open("{\"baseDir\":\"data\"}");
  char *r = wvlet_engine_query_json(engine, "model nation = { from 'nation.parquet' }");
  wvlet_free_string(r);

  char *json = wvlet_engine_query_json(
      engine, "from nation where n_regionkey = 1 | agg _.count as n");
  printf("%s\n", json);
  wvlet_free_string(json);

  wvlet_engine_close(engine);
  return 0;
}
```

With a downloaded package in `libwvlet/`:

```bash
cc -I libwvlet/include app.c -L libwvlet/lib -lwvlet -o app
LD_LIBRARY_PATH=libwvlet/lib ./app    # DYLD_LIBRARY_PATH on macOS
```

## User-defined functions

`wvlet_engine_create_function` registers a function that your code computes, declared by a JSON spec. The engine calls the callback once per batch of rows, possibly from several of its threads at once, with one JSON array of values per parameter; the callback answers with `wvlet_function_set_result` or fails the query with `wvlet_function_set_error`:

```c
// {"size":2,"columns":[[1,2]]} -> [2,3]
static void plus_one(void *user_data, const char *batch, wvlet_function_call *call) {
  char out[256];
  // ... parse batch, compute one value per row ...
  wvlet_function_set_result(call, out);
}

char *r = wvlet_engine_create_function(engine,
    "{\"name\":\"plus_one\",\"params\":[{\"name\":\"x\",\"type\":\"long\"}],\"returns\":\"long\"}",
    plus_one, NULL);
wvlet_free_string(r);
```

- A table function declares `"columns"` instead of `"returns"` and answers `{"inputRows":[0,0,2],"columns":[[...],...]}`, where output row `i` belongs to input row `inputRows[i]`. Queries call it with `apply f(args)`.
- Values are encoded as in query results; NaN and infinities are the strings `"NaN"`, `"Infinity"`, and `"-Infinity"`.
- The callback and `user_data` must stay valid until `wvlet_engine_drop_function` or `wvlet_engine_close`, and a callback must not use the engine that calls it (other engines are fine). `wvlet.h` has the details.

For vectorized code, `wvlet_engine_create_arrow_function` takes the same spec and a callback over the [Arrow C Data Interface](https://arrow.apache.org/docs/format/CDataInterface.html) instead of JSON:

- The batch is a struct array with one child per parameter: `boolean` is format `b`, `int` `i`, `long` `l`, `double` `g`, `string` `u`, `date` `tdD`, and `timestamp` `tsu:`.
- The callback moves its answer into the output structs: one array of the return type for a scalar function, or for a table function a struct array whose first child holds the input row of each output row (int32 or int64, ascending), then one child per column. An answer of another format fails the query with `UDF_ERROR`.
- The callback may keep the batch (move it into its own arrays, as Arrow libraries' import does); the engine releases what it leaves, and releases the answer after reading it.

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
  std::string json = take(wvlet_engine_query_json(engine, "from 'nation.parquet' | agg _.count as n"));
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
    let query = CString::new("from 'nation.parquet' | agg _.count as n").unwrap();
    println!("{}", take(unsafe { wvlet_engine_query_json(engine, query.as_ptr()) }));
    unsafe { wvlet_engine_close(engine) };
}
```

Parse the response with any JSON library, such as `serde_json`.

## Compile to SQL

`libwvlet` also compiles Wvlet to SQL for other engines: `wvlet_compile_query_json` takes the [`wvc`](../usage/install.md) command-line arguments as a JSON array and returns `{"success":true,"sql":"..."}`. The [Python SDK](python.md) wraps it.
