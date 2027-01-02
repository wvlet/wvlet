# Wvlet architecture

Wvlet is a flow-style query language. The compiler turns `.wv` files (and SQL) into typed logical plans, then either generates SQL for an external engine (DuckDB, Trino, Snowflake, Hive) or executes the plans directly on the in-process columnar engine. This page is the system map; area contracts live in [`design/`](design/README.md), and the reasons for individual decisions live in [`adr/`](adr/README.md).

## Read this first

- **New to the code:** read the module map and the three pipelines below, then the design page for your task.
- **Changing behavior:** update the owning design page in the same PR. Change this overview only when module boundaries, pipelines, or the reading map change.
- **Making a non-obvious decision:** put the reason in the PR description, or write an ADR when it passes the test in [`adr/README.md`](adr/README.md). Plans in `plans/` describe proposed work, not the current system.

## System overview

```mermaid
flowchart LR
  Src[".wv / .sql files<br/>wvlet-stdlib"] --> Lang["wvlet-lang<br/>parser, typer, rewrites"]
  Lang -- "typed LogicalPlan" --> Plan["ExecutionPlanner"]
  Plan --> Runner["wvlet-runner<br/>PlanExecutor, flows, activities"]
  Runner -- "generated SQL" --> Conn["wvlet-connector<br/>DuckDB, Trino, Snowflake, Hive"]
  Runner -- "typed relations" --> Engine["wvlet-engine<br/>columnar engine"]
  Engine --> Data["Parquet, CSV, JSON,<br/>Iceberg warehouse"]
  CLI["wvlet CLI and REPL<br/>wvlet-server, UI, SDKs"] --> Runner
```

## Module map

| Module | Platforms | Responsibility |
| --- | --- | --- |
| `wvlet-api` | JVM, JS, Native | Shared API types, `WvletLangException`, `StatusCode`; the core of full-text search ([design](design/full-text-search.md)) |
| `wvlet-lstore` | JVM, JS, Native | L-Store, the log-oriented store under the log-structured catalog: log storage (memory, local folder, object store), the batch codec, roots and branches, and index segments; depends only on `wvlet-api` and uni ([plan](plans/2026-12-01-log-structured-catalog.md)) |
| `wvlet-oltp` | JVM, Native | OLTP engine: a log-as-database key-value store with replicas, and its batch mirror into L-Store (`wvlet.lang.oltp.mirror`); depends on `wvlet-api`, `wvlet-engine`, and on the JVM `wvlet-connector`, never the reverse ([design](design/oltp.md)) |
| `wvlet-lang` | JVM, JS, Native | Compiler: parsers, typer, rewrites, SQL generation, LSP; native DuckDB loader |
| `wvlet-engine` | JVM, JS, Native | In-process columnar engine over uni's Parquet/Iceberg readers ([design](design/engine.md)) |
| `wvlet-connector` | JVM | Connector interface and registry, Trino/Slack, and the DuckDB, Snowflake, and Hive connectors, whose JDBC drivers are opt-in ([design](design/connectors.md)) |
| `wvlet-runner` | JVM, JS, Native | Executes compiled plans and `test` assertions; flows and activity items; the in-process `WvletEmbed` API ([embedding](design/embedding.md)) |
| `wvlet-cli`, `wvlet-cli-core` | JVM (+JS, Native core) | The `wvlet` command: shared commands, options, and the REPL (`WvletREPL`) in `wvlet-cli-core`, JVM-only commands in `WvletMain`; the JVM REPL runs on `WvletScriptRunner` and npm/Native on `PlanScriptRunner`; `wv` (`WvletREPLMain` on the JVM) is the shell, as `wvlet repl` opens it |
| `wvc`, `wvc-lib` | Native | Standalone native compiler and the C library for C/C++/Rust bindings |
| `wvlet-server`, `wvlet-http-server`, `wvlet-client` | JVM (+JS, Native client) | HTTP API server and client |
| `wvlet-ui`, `wvlet-ui-main`, `wvlet-ui-playground`, `wvlet-ui-docs-runner` | JS | Scala.js + uni-dom/uni-ui: the server web UI's screens and the shared Wvlet syntax for uni's code editor, the Vite app `wvlet server start` serves, the playground, and what runs the examples of the docs site |
| `wvlet-jdbc` | JVM | JDBC driver over `WvletEmbed` or a server ([design](design/embedding.md)) |
| `wvlet-engine-gpu` | JVM | GPU plugin of the engine ([design](design/engine.md)) |
| `wvlet-kafka` | JVM | Kafka sink of `wvlet store changes` |
| `sdks/` | Node, Python, TS, Rust | npm CLI (`@wvlet/cli`), Python, TypeScript, and Rust SDKs |
| `vscode-wvlet`, `prismjs-wvlet`, `highlightjs-wvlet`, `website` | JS | Editor extension (language server and query runner), syntax highlighters, docs site |
| `wvlet-stdlib` | `.wv` | Standard function library ([design](design/stdlib.md)) |
| `spec/`, `wvlet-spec` | — | Spec-driven test cases; most of their runners are tests of `wvlet-runner` ([design](design/testing.md)) |
| `wvlet-bench` | JVM | Benchmark commands: `cdp-bench` (the data generator and the benchmark driver over `spec/cdp-bench`, [README](spec/cdp-bench/README.md)) and `engine-bench` (the engine against DuckDB on TPC-H and TPC-DS, [guide](website/docs/development/benchmark.md)) |
| `wvlet-test-util` | JVM | Helpers that the tests of several modules share: Lean fixtures, code blocks of the docs, damaged JSON |
| `wvlet-labs` | JVM | Parser experiments and `ParserBench`; not published |
| `formal/` | Lean 4, Quint | Machine-checked models replayed by conformance tests, and specs of what happens sooner or later ([design](design/formal-verification.md)) |

Build logic is in `build.sbt` (`projectJVM`, `projectJS`, `projectNative` aggregate each platform); sbt plugins are in `project/`.

## Compiler pipeline

`Compiler.allPhases` in `wvlet-lang` runs three groups over each compilation unit:

1. **Analysis:** `ParserPhase` (Wvlet or SQL → untyped `LogicalPlan`), `ResolveVariables` (`var.<name>` to the value in `wvlet.json`), `PreprocessLocalExpr`, `SymbolLabeler` (symbols for named entities), `RemoveUnusedQueries`, `Typer` (bottom-up typing with `TyperRules` and `TypeInference`), `QualifyTableNames`, `AccessCheck` (grants, only when an [access policy](design/access-control.md) is set), `EngineFunctionValidator`, `SQLValidator`.
2. **Transform:** `RewriteExpr`, `FoldReachableSeeds`, and engine-specific rewrites (`TrinoRewritePivot`, `HiveRewriteFunctions`, `HiveRewriteUnnest`).
3. **Code generation:** `ExecutionPlanner` produces the execution plan; `SqlGenerator` folds plan nodes into SELECT blocks per `DBType` dialect.

Name lookup, coercion, operator typing, SELECT folding, and rewrites have Lean models; see [formal verification](design/formal-verification.md).

## Engine pipeline

`wvlet-engine` executes typed relations, not SQL. `RuntimeBinder` binds a relation into the runtime IR (`RuntimePlan`, with column ids), `Optimizer` runs named logical passes over it, and `Lowering` builds physical operators (`exec`) that run morsel-parallel over columnar batches (`vector`). Stdlib `sql"..."` templates are parsed back into engine expressions. DuckDB is the conformance oracle. See [the engine page](design/engine.md).

## Runner

`wvlet-runner` drives a compiled plan: it evaluates each statement through a connector (generated SQL) or a `WvletEngineSession` (the default when no target is given), prints results, and checks `test` assertions. It also builds `wvlet build` models: as flows on the JVM, and one at a time with the shared `ModelBuilder` on npm and Native. Flows run on `FlowExecutor` on the JVM, and one stage at a time with the shared `SequentialFlowRunner` on npm and Native. It runs the activity item state machine (`ItemStore`, `TaskQueue`, `BatchExecutor`).

## Reading map

| Working on | Read |
| --- | --- |
| Lean models, conformance fixtures | [Formal verification](design/formal-verification.md) |
| Engine planner, operators, optimizer toggles, golden plans, benchmarks | [Engine](design/engine.md) |
| Stdlib functions and per-engine catalogs | [Stdlib](design/stdlib.md) |
| Spec files, CI ratchets, test pitfalls | [Testing](design/testing.md) |
| Scala.js / Scala Native code, native builds, libduckdb | [Platforms](design/platforms.md) |
| Database connectors | [Connectors](design/connectors.md) |
| Versioning, tags, VS Code extension publishing | [Releasing](design/releasing.md) |
| Syntax or CLI changes that agents must learn | [Agent docs](design/agent-docs.md) |
| Typer and compiler internals for contributors | [Compiler internals](website/docs/development/compiler-internals.md) |
