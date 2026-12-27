# UDFs phase 5: Java functional interfaces, JDBC registration, Arrow C Data Interface

## Goals

- Phase 5 of [the UDF plan](2026-12-12-user-defined-functions.md): make Java and JDBC hosts register functions without Scala types, and replace the JSON batch of C and Python vectorized functions with the Arrow C Data Interface, measured against the JSON path.
- Close phase 4's follow-ups: Python `kind="arrow"` crosses the boundary as Arrow, and Python table functions get an Arrow form.

## Background

- Java today calls `UserFunction.scalarRows(name, String[] names, String[] types, returnType, deterministic, Function<Object[], Object>)`: untyped arguments, parallel arrays, and dates/timestamps as engine ints/longs (days, micros).
- JDBC users can't register at all: `WvletConnection` holds a `WvletEmbed`, but exposes no function API (it already implements `unwrap`).
- C and Python hosts get a columnar JSON batch (`JsonUserFunction`); `kind="arrow"` builds `pyarrow` arrays from that JSON, so it pays JSON encode/decode both ways plus array building.
- Engine vectors map directly onto Arrow layouts: boolean, int32, int64, float64, utf8, date32 (days), timestamp[us] (micros), with a validity bitmap.
- The quick Python CI job (python-test.yml) runs the SDK against main's released library, so the SDK must keep working with a library that lacks the new C entry point.

## Design

Lane: **Standard**, already approved as phase 5 of the UDF plan (merge-authorized for this PR chain).

### User flow

- Java: `UserFunction.define("plus_one").param("x", "long").deterministic().scalar("long", (Long x) -> x + 1)` then `engine.registerFunction(f)`; table functions use `.table("token: string, pos: int", fn)` and return an `Iterable<Object[]>` per row.
- JDBC: `conn.unwrap(WvletConnection.class).registerFunction(f)`, then plain SQL or Wvlet statements on that connection call it.
- Python: `create_function(..., kind="arrow")` is unchanged for users but now gets Arrow arrays through the C Data Interface; `create_table_function(..., kind="arrow")` takes a function of arrays returning a table with an `_input` column plus the declared columns.
- C: `wvlet_engine_create_arrow_function` with a callback receiving an `ArrowArray`/`ArrowSchema` struct batch and moving its answer into output structs; errors via `wvlet_function_set_error`, as today.

### Decisions

- Java builder: arity-typed functional interfaces (`Function0`…`Function4`-like `UdfFunctionN`), so `(Long x, String s) -> ...` type-checks; the builder rejects a lambda whose arity differs from the declared parameters. Dates and timestamps cross as `java.time.LocalDate` / `LocalDateTime` (results accept those or the engine's ints/longs). A `vectors((Vec[] args, int rows) -> Vec)` form keeps the batch path for Java.
- JDBC: `WvletConnection.registerFunction` / `unregisterFunction` / `functionNames` delegate to its engine; no SQL `CREATE FUNCTION`.
- Arrow wire format: the input batch is a struct array with one child per parameter, in the declared Arrow type; a scalar answer is one array of the return type, a table answer a struct whose first child is the input row index (int32 or int64, ascending) and the rest the declared columns. The engine checks formats strictly and fails with `UDF_ERROR` naming the expected type; bindings cast before exporting.
- Memory: the engine mallocs the input and frees it in a C release callback (so a host may keep arrays after the call, e.g. pyarrow's import); it releases the host's answer after copying it. Callback and release calls go through `@blocking` C trampolines, as phase 4's JSON callback does, so the GC never waits for Python's GIL.
- The Python SDK uses the Arrow entry point when the library has it and falls back to the JSON batch otherwise (old libraries).
- Benchmark: a script in `sdks/python/benchmarks/` timing the same function over ~1M rows as `kind="row"`, `kind="arrow"` over JSON (forced), and `kind="arrow"` over the C Data Interface; results go in the PR description.
- Gates: JVM tests for the Java builder and JDBC registration; the C test and Python tests (run by native.yml) cover the Arrow path; design/udf.md and the bindings docs (jvm, jdbc, c, python) describe the new forms.

## Alternatives and Why Not?

- Arrow IPC bytes instead of the C Data Interface: a serialize/parse round trip on both sides; the C Data Interface is zero-parse and what pyarrow, DuckDB, and polars all accept.
- Shared (JVM-testable) Arrow encoder over byte arrays, then copied to native memory: an extra copy per column for little test value; the native path is tested by the C and Python suites in CI.
- Lenient format conversion in the engine (any int width, string views, dictionaries): more engine code; one `cast` in the binding does it.
