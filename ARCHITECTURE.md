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
  Runner -- "generated SQL" --> Conn["wvlet-connector<br/>DuckDB, Trino, Snowflake"]
  Runner -- "typed relations" --> Engine["wvlet-engine<br/>columnar engine"]
  Engine --> Data["Parquet, CSV, JSON,<br/>Iceberg warehouse"]
  CLI["wvlet CLI and REPL<br/>wvlet-server, UI, SDKs"] --> Runner
```

## Module map

| Module | Platforms | Responsibility |
| --- | --- | --- |
| `wvlet-api` | JVM, JS, Native | Shared API types, `WvletLangException`, `StatusCode` |
| `wvlet-lstore` | JVM, JS, Native | L-Store, the log-oriented store under the log-structured catalog: log storage (memory, local folder) and the batch codec; depends only on `wvlet-api` and uni ([plan](plans/2026-12-01-log-structured-catalog.md)) |
| `wvlet-oltp` | JVM, Native | OLTP engine prototype: a log-as-database key-value store with a group-commit sequencer, SI/SSI key-range resolvers, a segment log or a log replicated on 3 nodes (over uni HTTP) with epoch fencing and an object-store archive, an LSM keyed by (key, version), secondary indexes in the same write set, and client replicas; file access through uni; depends only on `wvlet-api` and uni ([plan](plans/2026-12-12-oltp-engine.md)) |
| `wvlet-oltp-mirror` | JVM, Native | The batch subscription of OLTP tables into L-Store: `MirrorSubscriber` applies whole OLTP transactions up to a cut version as one L-Store commit (keyed copy-on-write rewrites under the `oltp_mirror` commit rule) and pins the OLTP log at the mirror's version; depends on `wvlet-oltp` and `wvlet-engine` ([plan](plans/2026-12-13-oltp-m3-lstore-mirror.md)) |
| `wvlet-oltp-pg` | JVM, Native | The PostgreSQL wire front end of the OLTP engine: `PgServer` serves tables declared in `CREATE TABLE` DDL (`PgSchema`) to Postgres drivers and psql over the simple and extended query protocols, `PgServerMain` runs it on a store folder or in memory, mapping sessions onto OLTP transactions (commit conflicts become SQLSTATE 40001) and a small SQL subset (point and index lookups, writes by key) parsed with `SqlParser`; depends on `wvlet-oltp` and `wvlet-lang` ([plan](plans/2026-12-13-oltp-m7-pgwire.md)) |
| `wvlet-lang` | JVM, JS, Native | Compiler: parsers, typer, rewrites, SQL generation, LSP; native DuckDB loader |
| `wvlet-engine` | JVM, JS, Native | In-process columnar engine over uni's Parquet/Iceberg readers ([design](design/engine.md)) |
| `wvlet-connector` | JVM | Connector interface and registry, Trino/Slack, and the DuckDB and Snowflake connectors, whose JDBC drivers are opt-in ([design](design/connectors.md)) |
| `wvlet-runner` | JVM, JS, Native | Executes compiled plans and `test` assertions; flows and activity items; the in-process `WvletEmbed` API ([embedding](design/embedding.md)) |
| `wvlet-cli`, `wvlet-cli-core` | JVM (+JS, Native core) | The `wvlet` command: shared commands, options, and the REPL (`WvletREPL`) in `wvlet-cli-core`, JVM-only commands in `WvletMain`; the JVM REPL runs on `WvletScriptRunner` and npm/Native on `PlanScriptRunner`; `wv` (`WvletREPLMain`) is an alias of `wvlet repl` |
| `wvc`, `wvc-lib` | Native | Standalone native compiler and the C library for C/C++/Rust bindings |
| `wvlet-server`, `wvlet-http-server`, `wvlet-client` | JVM (+JS, Native client) | HTTP API server and client |
| `wvlet-ui`, `wvlet-ui-main`, `wvlet-ui-playground` | JS | Scala.js + uni-dom/uni-ui: the server web UI's screens and the shared Wvlet syntax for uni's code editor, the Vite app `wvlet server` serves, and the playground |
| `sdks/` | Node, Python, TS | npm CLI (`@wvlet/cli`), Python and TypeScript SDKs |
| `vscode-wvlet`, `prismjs-wvlet`, `highlightjs-wvlet`, `website` | JS | Editor extension (language server and query runner), syntax highlighters, docs site |
| `wvlet-stdlib` | `.wv` | Standard function library ([design](design/stdlib.md)) |
| `spec/`, `wvlet-spec` | — | Spec-driven test cases and their runners ([design](design/testing.md)) |
| `wvlet-bench` | JVM | cdp-bench: the data generator, the benchmark driver over `spec/cdp-bench`, and the `cdp-bench` command ([README](spec/cdp-bench/README.md)) |
| `formal/` | Lean 4 | Machine-checked models replayed by conformance tests ([design](design/formal-verification.md)) |

Build logic is in `build.sbt` (`projectJVM`, `projectJS`, `projectNative` aggregate each platform); sbt plugins are in `project/`.

## Compiler pipeline

`Compiler.allPhases` in `wvlet-lang` runs three groups over each compilation unit:

1. **Analysis:** `ParserPhase` (Wvlet or SQL → untyped `LogicalPlan`), `PreprocessLocalExpr`, `SymbolLabeler` (symbols for named entities), `RemoveUnusedQueries`, `Typer` (bottom-up typing with `TyperRules` and `TypeInference`), `AccessCheck` (grants, only when an [access policy](design/access-control.md) is set), `SQLValidator`, `ModelDependencyAnalyzer`.
2. **Transform:** `RewriteExpr` and engine-specific rewrites (`TrinoRewritePivot`, `HiveRewriteFunctions`, `HiveRewriteUnnest`).
3. **Code generation:** `ExecutionPlanner` produces the execution plan; `SqlGenerator` folds plan nodes into SELECT blocks per `DBType` dialect.

Name lookup, coercion, operator typing, SELECT folding, and rewrites have Lean models; see [formal verification](design/formal-verification.md).

## Engine pipeline

`wvlet-engine` executes typed relations, not SQL. `RuntimeBinder` binds a relation into the runtime IR (`RuntimePlan`, with column ids), `Optimizer` runs named logical passes over it, and `Lowering` builds physical operators (`exec`) that run morsel-parallel over columnar batches (`vector`). Stdlib `sql"..."` templates are parsed back into engine expressions. DuckDB is the conformance oracle. See [the engine page](design/engine.md).

## Runner

`wvlet-runner` drives a compiled plan: it evaluates each statement through a connector (generated SQL) or a `WvletEngineSession` (the default when no target is given), prints results, and checks `test` assertions. It also builds `wvlet build` models: as flows on the JVM, and one at a time with the shared `ModelBuilder` on npm and Native. It runs the activity item state machine (`ItemStore`, `TaskQueue`, `BatchExecutor`).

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
