# User-defined functions (UDF/UDTF) in host languages and scripts

## Goals

- Let users run their own code inside a query: a scalar function (UDF, one value per row) or a table function (UDTF, rows in, rows out) written in Python, Java/Scala, or any executable script, not only `sql"..."` templates.
- Run them on the Wvlet engine on every platform that can host the code: through the language bindings (Python SDK, JVM, JDBC, C API) and through scripts started by the CLI or server.
- Make running user code an explicit, auditable choice: off where the query author is not the machine owner (the server), with knobs to turn each kind off and to limit what a script can see (environment variables, files, time, output size).

## Background

- Today a Wvlet `def` is a macro: its body (a Wvlet expression or a `sql"..."` template) is inlined into the query, so it can only call functions the engine or target database already has. The engine's functions are a static registry (`ScalarFunctions`, `Aggregates`), and the compiler rejects other names with `FUNCTION_NOT_FOUND` when the target is the Wvlet engine.
- Two existing forms are the natural homes for UDFs, though both need parser and typer work:
  - `def f(...): T = native` means "the body is not Wvlet text": the compiler evaluates a few itself (`ulid_string`), and any other bare `native` def is a target-database function passed through as SQL (`wvlet catalog import` generates these, `NativeFunction.isImplemented`). So bare `native` cannot also mean UDF. The parser takes no argument after `native`, and a def's return type cannot be a row type yet. The commented-out `def env(key) = native` in `native.wv` shows reading environment variables was held back for safety.
  - `apply name(args)` is the flow-style place for an operator over the rows so far. Today it resolves query-fragment defs (`apply in_segment(...)`) and a few built-ins special-cased by name (`connected_components`, `reachable` in `FunctionInliner`), not row-typed functions.
- The server already has a precedent for capability policy: `--allow-remote <prefix>` sets a process-wide `RemoteAccess` policy at startup, and queries read nothing remote without it.
- Bindings: Python SDK and C API run the engine through `libwvlet` (Scala Native), JVM/JDBC through `WvletEmbed`; the TypeScript SDK only compiles. Results already cross the C boundary as JSON (`WvletEmbedResult.toJson`).
- Main code starts processes only for fixed, built-in commands (`ProcessUtil`, distributed `WorkerLauncher`, the GPU plugin); none runs a program a query names. Script UDFs reuse that code but add a new capability.

### How other tools do it

| Tool | Scalar UDF | Table UDF | Data passing | Trust model |
| --- | --- | --- | --- | --- |
| Spark (Scala/Java) | `udf(f)`, `spark.udf.register` | `UserDefinedAggregateFunction`, generators | JVM objects in process | Same as the job; opaque to Catalyst (no pushdown, non-deterministic flag) |
| PySpark | `@udf`, `@pandas_udf`, `@arrow_udf` (4.1) | `@udtf` class with `eval` yielding rows (3.5), `@arrow_udtf` (4.1), `mapInPandas`/`applyInPandas` | Python worker processes, Arrow batches | Workers are not a sandbox |
| pandas / Polars | `Series.map`, `apply`, `pipe`; `map_batches` | `DataFrame.pipe`, `groupby().apply` | In-process objects | The script is the program |
| DuckDB | Python `create_function(type="native"/"arrow")`, C API scalar functions, extensions | C API table functions, table macros; no Python table registration | ~2048-row vectors / Arrow arrays | In-process trusted; `enable_external_access=false`, `allowed_directories`, `lock_configuration` limit SQL, not UDF code |
| dbt | Jinja macros (inlined SQL), warehouse UDFs | Python models (Snowpark/PySpark/DataFrame in the warehouse) | Warehouse-side | Delegates to the warehouse |
| Hive / Spark SQL | — | `SELECT TRANSFORM(cols) USING 'script' AS (...)`, RDD `pipe()` | Text rows on stdin/stdout | Runs as the cluster user |
| ClickHouse | SQL lambdas; executable UDFs in server config (`command`, `format`) | `executable()` table function | TSV/JSONEachRow/Native over pipes, pooled processes | Scripts only from an admin-owned `user_scripts` dir; optional filesystem isolation |
| Snowflake / BigQuery | Python/Java/JS UDFs; remote functions | Python UDTFs (`process`/`end_partition`) | Batches | Sandboxed; no network unless an External Access Integration allows it |
| PostgreSQL | PL languages | Set-returning functions | In-process | Trusted vs untrusted languages (`plpython3u` needs superuser) |
| Trino | Function plugins (SPI), SQL routines | Table function SPI | JVM pages | Admin installs plugins |

- Common patterns worth copying: vectorized batches over row-at-a-time calls (Arrow/pandas UDFs are 10–100x faster than row UDFs in PySpark); UDFs are opaque to the optimizer (never pushed down, deterministic only when declared); table functions are a class with `eval` per row/batch plus an optional `end` per partition; declared argument and result types.
- Common security patterns: user code from the host app is trusted by definition; code run by a shared server comes only from admin-controlled places (ClickHouse `user_scripts`, Trino plugins, Postgres untrusted languages); network and secrets are denied by default (Snowflake), and process isolation is the deployment's job, not the database's (ClickHouse best-effort isolation).

## Design

Lane: **Standard** — adds a new code-execution capability and its security knobs (always-gate: security boundary). This PR is the goal plan only; each phase below is its own PR.

### User flow

- A data scientist in Python registers a function on a connection and calls it in a query:
  - `conn.create_function("sentiment", score, args=["string"], returns="double")`, then `from reviews select text, sentiment(text)`.
  - A table function is a class with `eval` (Spark's `@udtf` shape): `conn.create_table_function("tokens", Tokens, returns="token: string, pos: int")`, then `from docs | apply tokens(text)`.
  - A wrong type or a raised exception fails the query with `UDF_ERROR` (new status code), naming the function and the Python traceback's last line.
- A CLI user writes a script UDF in a `.wv` file, next to the script:
  - `def sentiment(text: string): double = native 'udf/sentiment.py'` and `def tokens(text: string): (token: string, pos: int) = native 'udf/tokens.sh'`.
  - The first run fails with a message naming the knob: scripts are off until `wvlet run --allow-udf-dir udf/` (or the profile's `udf.allowedDirs`).
- An operator of `wvlet server` keeps all script UDFs off by default; to allow them, they pass `--allow-udf-dir /opt/wvlet/udf` pointing at a directory they own, and queries can only name scripts in it.
- To back out, remove the knob: queries that call a script UDF fail at compile time with the same message; host-registered functions disappear with the connection.

### Decisions

- **Declaration**: every UDF has a Wvlet signature, so the compiler types it offline and federation/SQL generation can refuse it.
  - Host-registered functions are declared by the registration call: the binding adds a definition marked as a host UDF to the session, so `.wv` files need no declaration. Bare `= native` keeps its current meaning (compiler or target-database function).
  - Script functions are `def … = native '<path>'`, path relative to the `.wv` file; the path is what marks a script UDF.
  - A return type that is a row type (`(a: T, b: U)`) makes a table function, applied with `apply f(args)`; it runs per input batch and may emit any number of rows, each carrying the input row's columns (lateral join semantics, like Spark UDTF over a table).
- **Execution**: UDFs run only on the Wvlet engine. A query that calls one on DuckDB/Trino fails at compile time; federation keeps the call on the local side (a `FederationSplit` labeling change, so the `WvletFormal/Federation` model is updated first). The optimizer treats calls as opaque: no constant folding, no pushdown into scans or below joins, deterministic only when declared (`deterministic` flag on registration), so a filter on a UDF result stays above it.
- **Batches, not rows**: the engine calls a UDF once per batch of column vectors. Bindings offer a row-wise convenience (Python: plain function) and a vectorized form (Python: `kind="arrow"` with `pyarrow` arrays, optional dependency).
- **Wire format**:
  - JVM/Scala hosts get the engine's vectors directly (a small `UserFunction` SPI over `Vec`).
  - C/Python cross the boundary first as a columnar JSON batch (reusing the result shape), then Arrow C Data Interface as the fast path once the format is measured.
  - Scripts are long-lived processes, one per query and worker thread, speaking JSON Lines on stdin/stdout (one row per line; table functions add an `_input` row index), so any language works; Arrow IPC is a later opt-in format.
- **Security knobs** (one `UdfPolicy`, process-wide like `RemoteAccess`, overridable only toward stricter per session):
  - `udf.enabled` (default true in bindings and CLI, false in server): master switch for all user code, including host-registered functions.
  - `udf.allowedDirs` (default empty everywhere; relative paths resolve against the current directory when the knob is set): scripts must resolve (after symlinks) under one of these; query text never names a command or interpreter, so there is no shell string to inject into. Scripts run with `execve` of the file itself (shebang), never through `sh -c`.
  - A query must not be able to plant a script: queries cannot write under an allowed directory (`save to`, `copy`, and connector writes to those paths fail), and in the server a script must not be writable by the server's user.
  - `udf.env` (default: an empty environment plus a fixed `PATH` and `LANG`): an allowlist of variable names passed to scripts, so credentials such as `AWS_SECRET_ACCESS_KEY` or a profile's `${TOKEN}` never reach user code by default. The held-back `env(key)` function follows the same allowlist and is never available in the server.
  - Limits: per-call timeout, max output bytes per batch, max processes per query; cancel and timeout kill the process group. Working directory is a per-query temp folder deleted at the end.
  - `udf.launcher` (default none): an argv prefix to run scripts under an OS sandbox (bubblewrap, nsjail, `sandbox-exec`, a container), because Wvlet cannot by itself stop a script from reading files or opening sockets as the server user. There is no separate network knob for that reason: network and file isolation come from the launcher, and docs say this plainly.
  - The server sets the policy at startup before any service is built, and nothing undoes it (as with `RemoteAccess`); a session or query can only make it stricter.
  - Every script start is logged with the query id, script path, and its SHA-256, so an operator can audit what ran.
- **Platforms**: host UDFs on JVM, Native (C API/Python), and later Scala.js (Node hosts); script UDFs on JVM and Native only (`ProcessCompat`); the browser playground has neither.

### Phases (one PR each)

1. This plan.
2. Engine SPI and policy: `UserFunction` scalar and table SPI over engine vectors, session function registry visible to the compiler, row return types in def signatures and `apply` of row-typed functions (parser, typer, `FunctionInliner`), the Lean federation model update, opaque-call rules in the planner (with an `Optimization` toggle where plans change), `UdfPolicy` and `UDF_ERROR`, Scala/Java registration on `WvletEmbed`; `design/udf.md` with the contracts and gates.
3. Script UDFs: `def … = native '<path>'` (parser and `NativeExpression` carry the path), JSON Lines process protocol, `--allow-udf-dir` / `udf.*` profile keys for CLI and server, env scrubbing, limits, audit log, `ProcessCompat` on JVM and Native.
4. C API callbacks and Python SDK: `wvlet_engine_create_function`, row-wise and Arrow functions, `@udtf`-style classes, GIL-safe calls from engine threads.
5. JDBC/Java convenience (functional interfaces) and the Arrow C Data Interface fast path, with a benchmark against the JSON batch path.
6. Docs: `website/docs` UDF guide with a security page, `for-ai-agents.md`, and the bundled skill.

## Alternatives and Why Not?

- New keywords (`udf`, `external function`) instead of `= native '<path>'`: `native` already means "the body is not Wvlet text", and the path tells a script apart from a database function without a new keyword.
- Hive-style `transform using 'cmd'` with a command string in the query: lets query text choose the program and its arguments; a declared script under an allowed directory does not.
- WebAssembly UDFs as the only sandboxed form: the strongest isolation and portable to Scala.js, but users can't bring Python/pandas or shell tools; a good later addition behind the same `def` and policy.
- Pushing UDFs to DuckDB's Python `create_function`: works only for Python on DuckDB, and keeps two engines' semantics; the Wvlet engine is where all bindings meet.
- Row-at-a-time JSON calls only: simplest, but PySpark's history shows vectorized batches are required for usable speed.
