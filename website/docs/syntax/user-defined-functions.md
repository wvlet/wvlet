---
description: "Call your own Python, Java, Scala, C, or script code from a Wvlet query: register host functions through a language binding, or declare script functions as def f(...): T = native 'path', as scalar functions or table functions used with apply."
---

# User-Defined Functions

User-defined functions (UDFs) run your own code inside a query: a sentiment score written in Python, a parser from your Java codebase, or a shell script you already have. A **scalar function** returns one value per row and is called like a built-in function; a **table function** returns any number of rows per input row and is used with `apply`. They run on the [Wvlet engine](../engines/wvlet-engine.md), in the CLI and in applications that embed it.

Use a `def` with a Wvlet expression or a `sql"..."` template when the built-in [functions](stdlib.md) can do the work: those compile for every engine, while a UDF runs only on the Wvlet engine.

## Choose a kind

| Kind | Where the code lives | Declared by | Runs in |
| --- | --- | --- | --- |
| Host function | Your application (Python, Java/Scala, JDBC, C) | The registration call | Your process, on the engine's threads |
| Script function | An executable file next to your `.wv` files | `def f(...): T = native '<path>'` | A separate process started by the CLI |

## Host functions

Register a function on a connection or engine, and later queries on it call the function by name; no `.wv` declaration is needed. In Python:

```python
import wvlet

def score(text: str) -> float:
    return len(text) / 10

with wvlet.connect() as conn:
    conn.create_function("score", score)
    conn.query("from [['good'], ['very good']] as t(text) select text, score(text) as score")
```

Each binding page shows its registration API:

- [Python](../bindings/python.md#user-defined-functions): `create_function`, `create_table_function`, and the `@wvlet.udf` / `@wvlet.udtf` decorators.
- [JVM (Scala and Java)](../bindings/jvm.md#user-defined-functions): `WvletEmbed.registerFunction` with `UserFunction.scalarRows` / `tableRows`, or `UserFunction.define` from Java.
- [JDBC](../bindings/jdbc.md): `conn.unwrap(WvletConnection.class).registerFunction(...)`.
- [C API](../bindings/c.md#user-defined-functions): `wvlet_engine_create_function` (JSON batches) and `wvlet_engine_create_arrow_function` (Arrow arrays).

A function belongs to the connection or engine that registered it, and disappears when it closes.

## Script functions

A script function is an executable file (with a shebang line) that the JVM or native `wvlet` CLI runs as a function. Declare it with the script's path, relative to the `.wv` file's folder:

```wvlet
def score(text: string): double = native 'udf/score.py'

from reviews
select text, score(text) as score
```

The script reads one JSON object per input row on stdin, keyed by parameter name, and writes one line per input line on stdout, in order:

```python title='udf/score.py'
#!/usr/bin/env python3
import json, sys

for line in sys.stdin:
    row = json.loads(line)
    text = row["text"] or ""
    print(json.dumps(len(text) / 10), flush=True)
```

Make it executable (`chmod +x udf/score.py`), and allow its folder when you run the query:

```bash
wvlet run -f reviews.wv --allow-udf-dir udf
```

Without `--allow-udf-dir`, the query fails at compile time with `PERMISSION_DENIED`, naming the option. `wvlet repl` and `wvlet build` take the same options; [UDF security](udf-security.md) lists all of them.

- Values: NULL is `null`; NaN and infinities are the strings `"NaN"`, `"Infinity"`, and `"-Infinity"`; dates and timestamps are strings such as `"2026-12-12"`.
- A script keeps running across the batches of a statement, so read stdin line by line and flush after each answer. It is stopped when the statement ends.
- A query without a `.wv` file resolves the path against the working folder (`-w`).
- Scripts see only `PATH` (`/usr/local/bin:/usr/bin:/bin`) and `LANG`. If the interpreter is elsewhere, such as Homebrew's `/opt/homebrew/bin` or a virtual environment, write its absolute path in the shebang line.

## Table functions

A function whose return type is a row type is a table function. Use it with `apply`: each output row keeps the columns of its input row and adds the function's columns, so an input row that gets no rows back drops out, as with an inner join.

```wvlet
def tokens(text: string): (token: string, pos: int) = native 'udf/tokens.py'

from docs
apply tokens(text)
select id, token, pos
```

A table script answers each input line with a JSON array of row objects, `[]` for none:

```python title='udf/tokens.py'
#!/usr/bin/env python3
import json, sys

for line in sys.stdin:
    words = (json.loads(line)["text"] or "").split()
    print(json.dumps([{"token": w, "pos": i} for i, w in enumerate(words)]), flush=True)
```

Host table functions work the same way: a Python class with `eval` that yields rows, or `UserFunction.tableRows` on the JVM. See the binding pages above.

## Types

Parameters and results take the types `boolean`, `int`, `long`, `double`, `string`, `date`, and `timestamp`. A function can't take the name of a built-in function.

## Fast path: Arrow batches

The engine calls every UDF once per batch of rows, not once per row. Row-at-a-time functions are the easy form; for speed, take the whole batch as columns:

- Python: `kind="arrow"` passes a `pyarrow` array per argument, through the Arrow C Data Interface, so `pyarrow.compute` kernels run without building a Python object per value. Install `pyarrow` first. See [Python](../bindings/python.md#user-defined-functions).
- C: `wvlet_engine_create_arrow_function` exchanges Arrow arrays instead of JSON text. See [C API](../bindings/c.md#user-defined-functions).
- JVM: `UserFunction.scalar` / `table` (or `scalarBatch` / `tableBatch` from Java) receive the engine's column vectors directly.

Script functions always exchange JSON lines; per row, they are the slowest kind.

## How queries run UDFs

- **Wvlet engine only.** `wvlet compile -t duckdb` (or Trino, Snowflake) of a query calling a UDF fails. When another connector is active, a statement calling a UDF still runs on the Wvlet engine, and in a [federated query](../usage/federated-queries.md) the call stays on the engine's side.
- **No reordering.** The engine never evaluates a call ahead of time, even with constant arguments, and keeps a filter over a call where you wrote it. Declare a function deterministic (`deterministic=True` in Python, `deterministic = true` on the JVM) when the same arguments always give the same result, so identical calls in one query may run once.
- **Thread safety.** The engine may call a host function from several threads at once, so it must be thread-safe. Python functions run one batch at a time under the GIL.
- **Errors.** A function that throws, exits, or answers with the wrong type or number of values fails the query with `UDF_ERROR`, naming the function and the error (a script's last stderr line).

## Where UDFs are available

| Runs on | Host functions | Script functions |
| --- | --- | --- |
| Python SDK, C API | Yes | No |
| JVM, JDBC | Yes | Off unless the application allows folders ([UDF security](udf-security.md#defaults)) |
| `wvlet` CLI (JVM and native) | No | Yes, with `--allow-udf-dir` |
| `wvlet server` | No | Off unless started with `--allow-udf-dir` ([UDF security](udf-security.md#script-functions-in-wvlet-server)) |
| npm CLI, TypeScript SDK, Playground | No | No |

See [UDF security](udf-security.md) for what user code can reach and how to restrict it.
