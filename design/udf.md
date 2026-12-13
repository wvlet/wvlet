# User-defined functions

This page owns user code inside a query: functions a host application registers on an engine session (phase 2 of [the plan](../plans/2026-12-12-user-defined-functions.md)), script functions the CLI runs (`= native '<path>'`, phase 3), and the policy that allows them. The C API and Python bindings are later phases.

## Declaration and compile time

- Every UDF has a Wvlet declaration, so the compiler types its calls offline. A host function is declared by its registration: `WvletEmbed.registerFunction` compiles `UserFunction.declaration` (`def f(x: T): R = native`, or a row type `(a: T, ...)` for a table function) as a unit of its own, `CompilationUnit.ofHostFunctions`. Only in such a unit does the parser mark `NativeExpression.hostFunction`; a bare `= native` in a `.wv` file keeps its meaning (a compiler function such as `ulid_string`, or a target-database function).
- `FunctionInliner` turns a call of a host function into `UserFunctionCall` (arguments in parameter order) and `apply f(args)` of one returning a row type into `UserTableFunctionApply` (the input columns, then the function's). Applying a row-typed def that isn't a host function is an error.
- A script function is `def f(...): T = native '<path>'`: the parser keeps the path in `NativeExpression.script`, relative to the declaring file's folder; `FunctionInliner.scriptOf` checks the policy and the types and resolves it against the working folder into `UdfScript` (path and parameters), which `UserFunctionCall` / `UserTableFunctionApply` carry. A script function needs no registration: the call says what runs.
- A UDF runs only on the Wvlet engine. A call compiles for any dialect, so the runner can place its statement; `SqlGenerator` refuses UDF calls for every SQL target, so `wvlet compile -t duckdb` fails.
- Types are the primitive names in `UserFunction.typeNames`. Registration rejects other types, names that aren't plain identifiers, and names of built-in engine functions (`WvletEngineFunctionNames`).

## Engine

- `UserFunction` (`wvlet.lang.engine.udf`, shared code) is the SPI: `UserScalarFunction.eval(args, rows): Vec` and `UserTableFunction.eval(args, rows): Rows`, where `Rows.inputRows` names the input row of each output row, in ascending order. The engine calls a function once per batch, from any of its threads, so implementations must be thread-safe. `scalarRows` and `tableRows` adapt row-at-a-time functions, with Java overloads.
- Functions live in the session's `EngineCatalog` (`registerFunction`, `findFunction`); `Planner.userFunction` checks the policy and finds them when a query binds, or, for a call carrying a script, gets a function from `EngineCatalog.scriptFunctions`.
- Calls are opaque to the optimizer: `UserFunctionExpr.isConstant` is false (no plan-time evaluation), `PushDownFilters.isDeterministic` is false (nothing moves, shares, or derives from it), and `RuntimeBinder.filterInPlace` keeps conjuncts calling a UDF in a filter above an inner join instead of handing them to the join tree. A function declared `deterministic` only lets identical calls of one node be computed once (`ExprId` has a value, and `CommonSubexpressions` shares it).
- A table function is `RuntimePlan.TableFunction`, lowered to `UserTableFunctionOp`. It is a barrier for filters, runs all in one stage when distributed, and can't be written into a plan fragment for a remote worker.
- A function that throws, or returns another type, size, or row order, fails the query with `UDF_ERROR` naming the function (`UserFunctionCalls`). `WvletLangException`s and interrupts pass through unchanged.

## Script processes

- `ScriptFunctions` (engine, shared) builds a script function's `UserFunction`; `ScriptProcessPool` and `ScriptProcess` (`.jvm-native`) run it, and Scala.js fails with NOT_IMPLEMENTED.
- Protocol (JSON Lines, `ScriptRows`): one JSON object per input row keyed by parameter name; the script answers one line per input line, in order: a JSON value (scalar) or a JSON array of row objects (table). NaN and infinities are strings; dates and timestamps are the engine's text form. A writer thread feeds stdin while the caller reads stdout, so a batch can't deadlock on full pipes.
- Before a start: the real path (after symlinks) must be under an `allowedDirs` folder and be an executable file. The process is `execve` of the script (after `launcher`, if set), never a shell, in a fresh temp folder, with an empty environment plus a fixed `PATH`, `LANG`, and the `env` names. Each start is logged with the real path and SHA-256.
- Processes are reused across the batches of a statement, at most `maxProcesses` per session at once (a caller over it stops an idle process of another script, or waits). A batch past `timeoutMillis` or `maxOutputBytes`, an exit, a bad line, or a cancel kills the process (descendants too on the JVM; Scala Native kills the script only) and fails with `UDF_ERROR`, naming the script's last stderr line.
- The runner stops a session's processes when a statement calling a UDF ends (`QueryExecutor.executeQuery`, `WvletEngineSession.stopScriptFunctions`), and a shutdown hook stops any left.

## Policy

- `UdfPolicy` (wvlet-lang) is process-wide, like `RemoteAccess`: `udf.enabled` is on by default (CLI and bindings) and `WvletServer.design` restricts it to off before any service starts. `restrictProcess` only makes it stricter, and after it `configureProcess` fails; nothing loosens it.
- Script knobs: `allowedDirs` (default none: no script runs), `env`, `launcher`, `timeoutMillis` (60 s per batch), `maxOutputBytes` (64 MiB per batch), `maxProcesses` (8). The CLI sets them once at startup from `--allow-udf-dir`, `--udf-env`, `--udf-launcher` (`WvletUdfOption`, on `run`, `repl`, `build`, and `wv`).
- It is checked when a function is registered, when a call compiles (`checkScriptsAllowed` names `--allow-udf-dir`), when a query binds it, and before a script starts, all with `PERMISSION_DENIED`.
- Not yet: script functions in the server (with the rule that queries can't write under an allowed folder), `udf.*` profile keys, and the `env(key)` function.

## Federation

- A condition or expression calling a UDF runs on no SQL connector, however portable (`FederationSplit.Sites.engineOnly`, `runsCond`), as `formal/WvletFormal/Federation/Cut.lean` states (`engineOnly_filter`, `engineOnly_join`). `QueryExecutor.placementOf` adds the engine's site to a statement calling one, so it is federated rather than sent whole to a connector.
- With DuckDB, Trino, or Snowflake active, a statement calling a UDF still compiles for that dialect, and `placementOf` places it on the engine, also when it reads only files or values (then compiled again for the Wvlet dialect).

## Gates

- `./sbt "runnerJVM/testOnly *WvletEmbedUdfTest"`: scalar and table functions, batching, opacity (a filter stays above a join; constant arguments aren't folded), `UDF_ERROR`, registration checks, the policy, and the Java usage (`WvletEmbedJavaUdfUsage`, mirrored in `website/docs/bindings/jvm.md`).
- `./sbt "langJVM/testOnly *HostFunctionCompileTest"`: row return types, the host marker, script paths, and the SQL generation error on DuckDB and Trino.
- `./sbt "runnerJVM/testOnly *ScriptUdfTest"`: scalar and table scripts, placement with DuckDB active, the environment, allowed folders with a symlink, and `UDF_ERROR` on a bad line, an exit, and a timeout.
- A change to which nodes may run in a remote part updates `Cut.lean` first: `cd formal && lake build --wfail`, `lake exe federation-pushdown-traces`, then `./sbt "runnerJVM/testOnly *FederationPushdownConformanceTest"`.
- A new `VExpr` or `RuntimePlan` case for UDFs also needs `VExprs.mapChildren` and every exhaustive match over plan nodes (E029 fails the build), and `engineJS`/`engineNative` compile.
