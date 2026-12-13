# User-defined functions

This page owns user code inside a query: functions a host application registers on an engine session (phase 2 of [the plan](../plans/2026-12-12-user-defined-functions.md)), and the policy that allows them. Script UDFs (`= native '<path>'`) and the C API and Python bindings are later phases.

## Declaration and compile time

- Every UDF has a Wvlet declaration, so the compiler types its calls offline. A host function is declared by its registration: `WvletEmbed.registerFunction` compiles `UserFunction.declaration` (`def f(x: T): R = native`, or a row type `(a: T, ...)` for a table function) as a unit of its own, `CompilationUnit.ofHostFunctions`. Only in such a unit does the parser mark `NativeExpression.hostFunction`; a bare `= native` in a `.wv` file keeps its meaning (a compiler function such as `ulid_string`, or a target-database function).
- `FunctionInliner` turns a call of a host function into `UserFunctionCall` (arguments in parameter order) and `apply f(args)` of one returning a row type into `UserTableFunctionApply` (the input columns, then the function's). Applying a row-typed def that isn't a host function is an error.
- A UDF runs only on the Wvlet engine: compiling a call for another target fails (`FunctionInliner.checkHostFunction`, and `SqlGenerator` again for any path around it).
- Types are the primitive names in `UserFunction.typeNames`. Registration rejects other types, names that aren't plain identifiers, and names of built-in engine functions (`WvletEngineFunctionNames`).

## Engine

- `UserFunction` (`wvlet.lang.engine.udf`, shared code) is the SPI: `UserScalarFunction.eval(args, rows): Vec` and `UserTableFunction.eval(args, rows): Rows`, where `Rows.inputRows` names the input row of each output row, in ascending order. The engine calls a function once per batch, from any of its threads, so implementations must be thread-safe. `scalarRows` and `tableRows` adapt row-at-a-time functions, with Java overloads.
- Functions live in the session's `EngineCatalog` (`registerFunction`, `findFunction`); `Planner.userFunction` checks the policy and finds them when a query binds.
- Calls are opaque to the optimizer: `UserFunctionExpr.isConstant` is false (no plan-time evaluation), `PushDownFilters.isDeterministic` is false (nothing moves, shares, or derives from it), and `RuntimeBinder.filterInPlace` keeps conjuncts calling a UDF in a filter above an inner join instead of handing them to the join tree. A function declared `deterministic` only lets identical calls of one node be computed once (`ExprId` has a value, and `CommonSubexpressions` shares it).
- A table function is `RuntimePlan.TableFunction`, lowered to `UserTableFunctionOp`. It is a barrier for filters, runs all in one stage when distributed, and can't be written into a plan fragment for a remote worker.
- A function that throws, or returns another type, size, or row order, fails the query with `UDF_ERROR` naming the function (`UserFunctionCalls`). `WvletLangException`s and interrupts pass through unchanged.

## Policy

- `UdfPolicy` (wvlet-lang) is process-wide, like `RemoteAccess`: `udf.enabled` is on by default (CLI and bindings) and `WvletServer.design` restricts it to off before any service starts. `restrictProcess` only makes it stricter; nothing loosens it.
- It is checked when a function is registered, when a call compiles, and when a query binds it, all with `PERMISSION_DENIED` naming `udf.enabled`.

## Federation

- A condition or expression calling a UDF runs on no SQL connector, however portable (`FederationSplit.Sites.engineOnly`, `runsCond`), as `formal/WvletFormal/Federation/Cut.lean` states (`engineOnly_filter`, `engineOnly_join`). `QueryExecutor.placementOf` adds the engine's site to a statement calling one, so it is federated rather than sent whole to a connector.
- Limitation: a statement is first compiled for the active connector's dialect, which rejects UDF calls, so with DuckDB, Trino, or Snowflake active a UDF query fails at compile time. Phase 3 (script UDFs in the CLI) has to place such statements on the engine before that check.

## Gates

- `./sbt "runnerJVM/testOnly *WvletEmbedUdfTest"`: scalar and table functions, batching, opacity (a filter stays above a join; constant arguments aren't folded), `UDF_ERROR`, registration checks, the policy, and the Java usage (`WvletEmbedJavaUdfUsage`, mirrored in `website/docs/bindings/jvm.md`).
- `./sbt "langJVM/testOnly *HostFunctionCompileTest"`: row return types, the host marker, and the compile error on DuckDB and Trino.
- A change to which nodes may run in a remote part updates `Cut.lean` first: `cd formal && lake build --wfail`, `lake exe federation-pushdown-traces`, then `./sbt "runnerJVM/testOnly *FederationPushdownConformanceTest"`.
- A new `VExpr` or `RuntimePlan` case for UDFs also needs `VExprs.mapChildren` and every exhaustive match over plan nodes (E029 fails the build), and `engineJS`/`engineNative` compile.
