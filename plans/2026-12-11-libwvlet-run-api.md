# Run Wvlet queries from any language through libwvlet

## Goals

- Let C, C++, Rust, Go, Python, and TypeScript apps run Wvlet queries in-process on the Wvlet engine, not only compile them to SQL.
- Finish the binding series in [`2026-11-26-embedded-engine.md`](2026-11-26-embedded-engine.md): only its step 1 (Java / Scala `WvletEmbed`, #2512) has landed.
- Make the bindings page match reality: today it says Python and TypeScript only compile, and lists Rust and C/C++ as "planned" although libwvlet already has a C ABI.

## Background

- `WvletEmbed` (`wvlet-runner` shared code) is the single run API; it builds for JVM, Scala.js, and Scala Native. Its `toJson` result is the contract every binding returns ([`design/embedding.md`](../design/embedding.md)).
- libwvlet (`wvc-lib`, Scala Native shared library) exports only `wvlet_compile_main`, `wvlet_compile_query`, and `wvlet_compile_query_json`. It already links `wvlet-runner` through `cliCore`, so the engine is in the library, just not exported.
- The C shim `wvlet_lib.c` starts the Scala Native runtime on the first call (#2413); new entry points must go through it too.
- `WvcLib.toCString` truncates each UTF-16 char to a byte, so non-ASCII output (SQL, error messages) breaks; input already decodes as UTF-8. Returned strings have no documented free function.
- libwvlet ships only inside the Python wheels; `native.yml` uploads it as expiring CI artifacts, not as release assets.
- No public header exists; the C, C++, and Rust tests declare the functions by hand.
- The Python SDK loads libwvlet with ctypes from wheels that bundle it per platform; the TypeScript SDK links only `lang.js` (compiler), not the runner.

## Design

Lane: Standard — a new public C API that every native binding will build on.

### User flow (C / C++ / Rust / Go, then Python)

- Build `libwvlet` with `./sbt wvcLib/nativeLink` (or take it from a Python wheel), include `wvlet.h`, and link it. Release assets are a follow-up (see the question below).
- `wvlet_engine_open(config_json)` returns an engine handle; the config carries an optional base folder.
- `wvlet_engine_register_table(h, name, path)` registers Parquet, JSON, CSV, or Iceberg tables by name; queries may also read files directly.
- `wvlet_engine_query_json(h, query)` runs the statements and returns the `WvletEmbedResult` JSON, wrapped as `{"success": true, "result": {columns, rows}}`, or `{"success": false, "error": {...}}` with the `CompileError` shape (`statusCode`, message, location) that `compile_query_json` already returns. Every libwvlet call uses this `success` discriminator.
- The caller frees every returned string with `wvlet_free_string`, and closes the engine with `wvlet_engine_close`.

### Decisions

- Handles are opaque integer ids into a registry on the Scala side, so GC never moves or frees an engine the host still holds; a closed or unknown id returns an error, not a crash.
- Every call returns JSON (UTF-8); no C structs cross the boundary, so one decoder per language suffices and the ABI stays stable when results grow (Arrow comes later as a separate entry point).
- Returned strings are real UTF-8, allocated with `malloc`; this fixes the compile functions' output too. Tests cover non-ASCII in both directions.
- Threads: any host thread may call; calls on one handle are serialized (as `WvletEmbed` already does), and different handles may run at once. `make test` includes a call from a second host thread.
- A public `wvlet.h` ships next to the library and the existing C, C++, and Rust tests use it; each test also runs a query on `spec/tpch/data` and checks the rows.
- Contract pages: `design/embedding.md` gains the C ABI (handles, free, threading, error shape, header) and its gate; `design/platforms.md`'s exported-symbol list is updated.
- Docs: a "C / C++ / Rust" bindings page, marked preview until release assets exist, with short examples per language; the index moves C/C++ and Rust from "planned" to available via the C API, and states plainly which SDKs run queries vs only compile.

### Series after this PR

- Python: `wvlet.connect()` → engine with `register_table`, `query` → rows, `.to_pandas()`, on these entry points.
- TypeScript: `WvletEngine` in `@wvlet/wvlet` as a separate entry point on a runner Scala.js bundle (Node files, browser in-memory tables).
- Later: a Rust crate with a safe wrapper, Go via cgo, Arrow C Data output.

### Open question

- Ship `libwvlet` + `wvlet.h` per platform as `vX.Y.Z` release assets (packaging, always-gate) in this PR, or as a follow-up PR?

### Gates

- `wvcLib/nativeLink`, `make test` in `wvc-lib` (C, C++, Rust; includes a non-ASCII query), and `gh workflow run native.yml` on all platforms.

## Alternatives and Why Not?

- **Python first, C API later:** Python would need these same entry points anyway; the C API is the one surface every native language shares.
- **Return C structs or Arrow now:** a larger ABI to keep stable; JSON matches the existing compile API and the JVM `toJson` contract, and Arrow can be added beside it.
- **One PR for C, Python, and TypeScript:** three packaging paths and two slow CI matrices in one review; the plan already splits them.
