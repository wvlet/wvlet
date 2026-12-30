---
id: compiler-internals
title: "Wvlet Architecture: Compiler Internals"
sidebar_label: Compiler Internals
sidebar_position: 1
---

This document is a single‑page, high‑level walkthrough of Wvlet’s compiler and internal representation. It is intentionally practical and links to concrete code locations so new contributors can orient quickly. Wvlet is still evolving; details here may change as phases are added or rearranged.

**Audience:** contributors building or debugging the language, compiler phases, and codegen.

**What this is not:** a user tutorial or syntax reference (see the main docs for those).

## Architecture

The Wvlet compiler parses `.wv` and `.sql` files, resolves names and types against the catalog and the [standard library](../syntax/stdlib.md), and produces a logical plan. The plan then either runs on the Wvlet engine or becomes SQL for a SQL engine. You can specify the directory to scan for .wv files with the `-w (workdir)` option.

```mermaid
flowchart LR
  subgraph wvlet[" "]
    query("Flow-style query<br/><small>.wv · .sql files</small>")
    compiler("Compiler<br/><small>parse · type check</small>")
    stdlib("Standard library")
    engine("Wvlet engine<br/><small>JVM · Node.js · browser · native</small>")
    sqlgen("SQL generator")
  end
  sql("DuckDB<br/>Trino<br/>Snowflake<br/>Hive")

  query ==>|Query| compiler
  stdlib -.- compiler
  compiler ==>|Logical plan| engine
  compiler ==>|Logical plan| sqlgen
  sqlgen ==>|SQL| sql

  classDef stage font-weight:600
  classDef lib font-weight:600
  classDef target font-weight:600
  class query,compiler,engine,sqlgen stage
  class stdlib lib
  class sql target
  linkStyle default stroke:#e6ad1f,stroke-width:4px
  linkStyle 1 stroke:#7f9aa0,stroke-width:2px,stroke-dasharray:4 4
```

- __Logical Plan__: Represents relational operators (e.g., scan, filter, projection) in a tree structure.
- __Wvlet Engine__: Optimizes the logical plan and executes it on columnar data in the same process.
- __SQL Generator__: Turns the logical plan into SQL statements in the target engine's dialect.
- [__Standard Library__](../syntax/stdlib.md): Provides common data type definitions with convenient operators while handling differences between SQL dialects.

## Quick Map

At a glance, a compilation unit flows through these stages:

1) Parse source → LogicalPlan + Expressions
2) Label symbols (unique IDs) for definitions and queries
3) Resolve types (DataType and RelationType) and rewrite unresolved nodes
4) Optimize/normalize via tree rewrites (ongoing)
5) Plan execution (tests/debug/save/query tasks)
6) Generate text: SQL for the target engine, or formatted Wvlet

![Architecture](../img/wvlet-architecture.svg)

Key packages and files (links go to GitHub, labels show file names only):
- **Parsing**: [WvletParser.scala](https://github.com/wvlet/wvlet/blob/main/wvlet-lang/src/main/scala/wvlet/lang/compiler/parser/WvletParser.scala), [SqlParser.scala](https://github.com/wvlet/wvlet/blob/main/wvlet-lang/src/main/scala/wvlet/lang/compiler/parser/SqlParser.scala)
  - **Tokens**: [WvletToken.scala](https://github.com/wvlet/wvlet/blob/main/wvlet-lang/src/main/scala/wvlet/lang/compiler/parser/WvletToken.scala), [SqlToken.scala](https://github.com/wvlet/wvlet/blob/main/wvlet-lang/src/main/scala/wvlet/lang/compiler/parser/SqlToken.scala)
  - **Scanners**: [WvletScanner.scala](https://github.com/wvlet/wvlet/blob/main/wvlet-lang/src/main/scala/wvlet/lang/compiler/parser/WvletScanner.scala), [SqlScanner.scala](https://github.com/wvlet/wvlet/blob/main/wvlet-lang/src/main/scala/wvlet/lang/compiler/parser/SqlScanner.scala), [Scanner.scala](https://github.com/wvlet/wvlet/blob/main/wvlet-lang/src/main/scala/wvlet/lang/compiler/parser/Scanner.scala)
- **Trees (expr)**: [Expression.scala](https://github.com/wvlet/wvlet/blob/main/wvlet-lang/src/main/scala/wvlet/lang/model/expr/Expression.scala), [exprs.scala](https://github.com/wvlet/wvlet/blob/main/wvlet-lang/src/main/scala/wvlet/lang/model/expr/exprs.scala), [Attribute.scala](https://github.com/wvlet/wvlet/blob/main/wvlet-lang/src/main/scala/wvlet/lang/model/expr/Attribute.scala)
- **Trees (plan)**: [LogicalPlan.scala](https://github.com/wvlet/wvlet/blob/main/wvlet-lang/src/main/scala/wvlet/lang/model/plan/LogicalPlan.scala), [relation.scala](https://github.com/wvlet/wvlet/blob/main/wvlet-lang/src/main/scala/wvlet/lang/model/plan/relation.scala), [plan.scala](https://github.com/wvlet/wvlet/blob/main/wvlet-lang/src/main/scala/wvlet/lang/model/plan/plan.scala), [ddl.scala](https://github.com/wvlet/wvlet/blob/main/wvlet-lang/src/main/scala/wvlet/lang/model/plan/ddl.scala), [sqlPlan.scala](https://github.com/wvlet/wvlet/blob/main/wvlet-lang/src/main/scala/wvlet/lang/model/plan/sqlPlan.scala), [execution.scala](https://github.com/wvlet/wvlet/blob/main/wvlet-lang/src/main/scala/wvlet/lang/model/plan/execution.scala)
- **Types**: [DataType.scala](https://github.com/wvlet/wvlet/blob/main/wvlet-lang/src/main/scala/wvlet/lang/model/DataType.scala), [TreeNode.scala](https://github.com/wvlet/wvlet/blob/main/wvlet-lang/src/main/scala/wvlet/lang/model/TreeNode.scala)
- **Symbols**: [Symbol.scala](https://github.com/wvlet/wvlet/blob/main/wvlet-lang/src/main/scala/wvlet/lang/compiler/Symbol.scala), [SymbolInfo.scala](https://github.com/wvlet/wvlet/blob/main/wvlet-lang/src/main/scala/wvlet/lang/compiler/Symbolnfo.scala), [SymbolLabeler.scala](https://github.com/wvlet/wvlet/blob/main/wvlet-lang/src/main/scala/wvlet/lang/compiler/analyzer/SymbolLabeler.scala)
- **Type resolution**: [Typer.scala](https://github.com/wvlet/wvlet/blob/main/wvlet-lang/src/main/scala/wvlet/lang/compiler/typer/Typer.scala), [TyperRules.scala](https://github.com/wvlet/wvlet/blob/main/wvlet-lang/src/main/scala/wvlet/lang/compiler/typer/TyperRules.scala), with shared resolvers [FunctionInliner.scala](https://github.com/wvlet/wvlet/blob/main/wvlet-lang/src/main/scala/wvlet/lang/compiler/analyzer/FunctionInliner.scala), [RelationRefResolver.scala](https://github.com/wvlet/wvlet/blob/main/wvlet-lang/src/main/scala/wvlet/lang/compiler/analyzer/RelationRefResolver.scala), [AggregationResolver.scala](https://github.com/wvlet/wvlet/blob/main/wvlet-lang/src/main/scala/wvlet/lang/compiler/analyzer/AggregationResolver.scala)
- **Rewriting infra**: [RewriteRule.scala](https://github.com/wvlet/wvlet/blob/main/wvlet-lang/src/main/scala/wvlet/lang/compiler/RewriteRule.scala)
- **Execution planning**: [ExecutionPlanner.scala](https://github.com/wvlet/wvlet/blob/main/wvlet-lang/src/main/scala/wvlet/lang/compiler/planner/ExecutionPlanner.scala)
- **Pretty printing**: [WvletGenerator.scala](https://github.com/wvlet/wvlet/blob/main/wvlet-lang/src/main/scala/wvlet/lang/compiler/codegen/WvletGenerator.scala), [LogicalPlanPrinter.scala](https://github.com/wvlet/wvlet/blob/main/wvlet-lang/src/main/scala/wvlet/lang/compiler/codegen/LogicalPlanPrinter.scala)

Useful commands:
- **Compile**: `./sbt compile`
- **Tests**: `./sbt test` (or per‑module, e.g., `./sbt langJVM/test`)
- **Format**: `./sbt scalafmtAll`

## CompilationUnit

The compiler processes one source file per CompilationUnit and records all intermediate artifacts for that file.

- **Type**: [CompilationUnit.scala](https://github.com/wvlet/wvlet/blob/main/wvlet-lang/src/main/scala/wvlet/lang/compiler/CompilationUnit.scala)
- **Holds**:
  - `unresolvedPlan`: parsed tree before symbol/type resolution.
  - `resolvedPlan`: fully typed `LogicalPlan` after resolver passes.
  - `executionPlan`: tasks produced by `ExecutionPlanner`.
  - `modelDependencies`: DAG of model‑to‑model references.
  - `knownSymbols`: symbols discovered/entered during analysis.
  - `lastError`, `finishedPhases`, `lastCompiledAt` (book‑keeping for incremental builds).
- **Source**: `sourceFile` (tracks file path, content, timestamps) and helpers like `text(span)` and `toSourceLocation` for diagnostics.
- **Lifecycle**:
  - Created from files or strings via `CompilationUnit.fromPath|fromFile|fromWvletString|fromSqlString`.
  - Standard library and presets load as units with `isPreset = true`.
  - `reload()` clears phase markers and errors when the file changes; `needsRecompile` compares timestamps.
- **Context integration**: Every [`Context`](https://github.com/wvlet/wvlet/blob/main/wvlet-lang/src/main/scala/wvlet/lang/compiler/Context.scala) carries a `compilationUnit`; phases log and look up symbols using it (e.g., `ctx.compilationUnit.enter(sym)`, error locations via `sourceLocationAt(span)`).

## Trees: LogicalPlan and Expressions

The compiler uses two primary node families:
- **Expression** (values, names, operators): see [Expression.scala](https://github.com/wvlet/wvlet/blob/main/wvlet-lang/src/main/scala/wvlet/lang/model/expr/Expression.scala). Each expression exposes `def dataType: DataType`, often computed structurally from its children.
- **LogicalPlan** (relations/statements): see [LogicalPlan.scala](https://github.com/wvlet/wvlet/blob/main/wvlet-lang/src/main/scala/wvlet/lang/model/plan/LogicalPlan.scala). Every plan exposes `def relationType: RelationType` (a subtype of `DataType`) describing its output schema.

Common patterns:
- **Immutability**: Trees are immutable products; transformation utilities (`transform`, `transformUp`, `transformExpressions`, etc.) rebuild nodes when children change.
- **Metadata preservation**: `SyntaxTreeNode.copyInstance` preserves metadata (e.g., attached symbol) on rewritten copies.
- **Schema computation**: Plan nodes compute `relationType` functionally from inputs. Leaf/source nodes may carry a `schema: RelationType` (e.g., scans/files/values) used to compute `relationType`.

Terminology:
- [DataType.scala](https://github.com/wvlet/wvlet/blob/main/wvlet-lang/src/main/scala/wvlet/lang/model/DataType.scala) defines scalar/compound types (e.g., int, varchar(10), array[t]).
- RelationType extends `DataType` to represent table‑like schemas. Variants include `SchemaType`, `ProjectedType`, `AggregationType`, `ConcatType`, `RelationTypeList`, `UnresolvedRelationType`, `EmptyRelationType` (all in [DataType.scala](https://github.com/wvlet/wvlet/blob/main/wvlet-lang/src/main/scala/wvlet/lang/model/DataType.scala)).
- `NamedType(name, dataType)` pairs a field name with a `DataType` and is used to enumerate columns (see [DataType.scala](https://github.com/wvlet/wvlet/blob/main/wvlet-lang/src/main/scala/wvlet/lang/model/DataType.scala)).

## Symbols and SymbolInfo

Symbols provide stable identifiers for definitions and queries across phases.

- **Symbol**: unique ID + eagerly known `name` + back‑pointer to the defining tree (set during labeling and automatically re‑pointed when the defining node is copied during rewriting). See [Symbol.scala](https://github.com/wvlet/wvlet/blob/main/wvlet-lang/src/main/scala/wvlet/lang/compiler/Symbol.scala).
- **SymbolInfo**: an immutable description of the resolved symbol (see [SymbolInfo.scala](https://github.com/wvlet/wvlet/blob/main/wvlet-lang/src/main/scala/wvlet/lang/compiler/Symbolnfo.scala)); re-resolving a symbol (e.g., re-defining a model in REPL) assigns a new SymbolInfo:
  - `symbolType`: `Package | Import | ModelDef | TypeDef | MethodDef | ValDef | PartialQueryDef | FlowDef | Relation | Query | Expression`
  - `tpe` / `dataType`: the resolved `Type` (`DataType` for most symbols)
  - scope/owner and `compilationUnit`: used for name resolution and locating the defining source
- **SymbolCompleter**: computes a SymbolInfo on the first access (the lazy-completion design of the Scala 3 compiler's Namer). Model definitions without an explicit schema are completed on demand by typing the model body in its defining context (`ModelDefCompleter`), so cross‑unit references resolve independently of unit compilation order. `Symbol.symbolInfo` never returns null; cyclic completions raise `CYCLIC_SYMBOL_REFERENCE`, and resolution code can consult `Symbol.isCompleting` to defer recursive references (reported later as `RECURSIVE_MODEL_REFERENCE` with the full path).

**Where symbols appear today**
- Definitions: [PackageDef](https://github.com/wvlet/wvlet/blob/main/wvlet-lang/src/main/scala/wvlet/lang/model/plan/plan.scala), [Import](https://github.com/wvlet/wvlet/blob/main/wvlet-lang/src/main/scala/wvlet/lang/model/plan/plan.scala), [TypeDef](https://github.com/wvlet/wvlet/blob/main/wvlet-lang/src/main/scala/wvlet/lang/model/plan/plan.scala), [TopLevelFunctionDef](https://github.com/wvlet/wvlet/blob/main/wvlet-lang/src/main/scala/wvlet/lang/model/plan/plan.scala), [ModelDef](https://github.com/wvlet/wvlet/blob/main/wvlet-lang/src/main/scala/wvlet/lang/model/plan/plan.scala), [ValDef](https://github.com/wvlet/wvlet/blob/main/wvlet-lang/src/main/scala/wvlet/lang/model/plan/plan.scala), and the top‑level [Query](https://github.com/wvlet/wvlet/blob/main/wvlet-lang/src/main/scala/wvlet/lang/model/plan/relation.scala) get symbols in [SymbolLabeler.scala](https://github.com/wvlet/wvlet/blob/main/wvlet-lang/src/main/scala/wvlet/lang/compiler/analyzer/SymbolLabeler.scala).
- Other nodes may not have symbols yet; they rely on structural `relationType`/`dataType` until we broaden symbol coverage.

**Invariants to keep in mind**
- Trees are immutable except for `tpe`, which the Typer sets in place. Other updates assign a new `SymbolInfo` or emit a rewritten tree with new fields (e.g., a `FileScan` with a concrete `schema`).
- When a node has a symbol and also a stable schema (e.g., `ModelDef`, `TableScan`, `Values`), the symbol’s `dataType` should match the node’s `relationType`.

## Compilation Pipeline (Phases)

### 1) Parsing → Trees
[WvletParser](https://github.com/wvlet/wvlet/blob/main/wvlet-lang/src/main/scala/wvlet/lang/compiler/parser/WvletParser.scala) (for `.wv`) and [SqlParser](https://github.com/wvlet/wvlet/blob/main/wvlet-lang/src/main/scala/wvlet/lang/compiler/parser/SqlParser.scala) (for `.sql`) turn source into `LogicalPlan`/`Expression` trees. Both parsers are driven by scanners that produce a stream of token records.

**Lexer/Scanner basics**
- Token enums: [WvletToken](https://github.com/wvlet/wvlet/blob/main/wvlet-lang/src/main/scala/wvlet/lang/compiler/parser/WvletToken.scala) and [SqlToken](https://github.com/wvlet/wvlet/blob/main/wvlet-lang/src/main/scala/wvlet/lang/compiler/parser/SqlToken.scala) classify keywords, identifiers, operators, literals, quotes, and control tokens (comments, whitespace, EOF). They also encode reserved vs non‑reserved keywords.
- Scanners: [WvletScanner](https://github.com/wvlet/wvlet/blob/main/wvlet-lang/src/main/scala/wvlet/lang/compiler/parser/WvletScanner.scala) and [SqlScanner](https://github.com/wvlet/wvlet/blob/main/wvlet-lang/src/main/scala/wvlet/lang/compiler/parser/SqlScanner.scala) extend a shared [ScannerBase](https://github.com/wvlet/wvlet/blob/main/wvlet-lang/src/main/scala/wvlet/lang/compiler/parser/Scanner.scala), which yields `TokenData` via `nextToken()`; parsers inspect tokens with `lookAhead()` and `consume(...)`.
- Comments/doc: scanners surface `COMMENT` and `DOC_COMMENT` tokens; the parser attaches them to nodes so that the Wvlet formatter can preserve them. Generated SQL has no comments of the query.
- Strings/interpolation: `WvletScanner` handles triple‑quoted and back‑quoted interpolation (`STRING_INTERPOLATION_PREFIX`, `BACKQUOTE_INTERPOLATION_PREFIX`) and emits `STRING_PART` tokens; `SqlScanner` recognizes double‑quoted identifiers and string literals.

**Design philosophy**
- Unlike the textbook split of “lexer → parser → AST” (e.g., the Dragon Book) where comments are discarded, Wvlet’s parser and tree model are designed to also serve as a syntax formatter.
- Trees preserve source information for formatting and diagnostics:
  - Comments are retained on every `SyntaxTreeNode` (see [TreeNode.scala](https://github.com/wvlet/wvlet/blob/main/wvlet-lang/src/main/scala/wvlet/lang/model/TreeNode.scala)), then printed by the formatter ([WvletGenerator.scala](https://github.com/wvlet/wvlet/blob/main/wvlet-lang/src/main/scala/wvlet/lang/compiler/codegen/WvletGenerator.scala)).
  - Every node carries a precise `Span` and maps to a `SourceLocation` via `Context.sourceLocationAt`, used in error messages and headers. See [Context.scala](https://github.com/wvlet/wvlet/blob/main/wvlet-lang/src/main/scala/wvlet/lang/compiler/Context.scala) and [CompilationUnit.scala](https://github.com/wvlet/wvlet/blob/main/wvlet-lang/src/main/scala/wvlet/lang/compiler/CompilationUnit.scala).
- The result is a “format‑aware” LogicalPlan/Expression tree that can regenerate readable Wvlet with the user’s comments, and readable SQL.

A few special cases:
- [ValDef](https://github.com/wvlet/wvlet/blob/main/wvlet-lang/src/main/scala/wvlet/lang/model/plan/plan.scala): the parser sets `dataType` from explicit annotations, table column syntax (`val t(a,b) = [[...]]`), or the expression’s type. This is later reflected into the symbol.
- Table/file references are parsed as [TableRef](https://github.com/wvlet/wvlet/blob/main/wvlet-lang/src/main/scala/wvlet/lang/model/plan/relation.scala)/[FileRef](https://github.com/wvlet/wvlet/blob/main/wvlet-lang/src/main/scala/wvlet/lang/model/plan/relation.scala) with `UnresolvedRelationType`.

### 2) Symbol Labeling
`analyzer/SymbolLabeler.scala` assigns symbols and seeds `SymbolInfo`:
- `ModelDef`: `ModelSymbolInfo` with the declared schema when given; otherwise a lazy `ModelDefCompleter` that types the model body on demand in its defining context.
- `ValDef`: `ValSymbolInfo` seeded from the parsed `v.dataType` and expression.
- Top‑level queries/relations get `QuerySymbol`/`RelationAliasSymbolInfo` as appropriate.

This phase also establishes scopes for packages, types, and methods so later passes can resolve names.

### 3) Type Resolution and Tree Rewrites
[Typer.scala](https://github.com/wvlet/wvlet/blob/main/wvlet-lang/src/main/scala/wvlet/lang/compiler/typer/Typer.scala) types the plan with in-place `tpe` assignment (following the Scala 3 compiler's design) and replaces unresolved leaves with concrete scans/values. A single bottom-up pass interleaves structural resolution and expression typing, followed by a fixpoint loop that inlines function calls and aggregation shorthands only when candidates are present:
- [TableRef](https://github.com/wvlet/wvlet/blob/main/wvlet-lang/src/main/scala/wvlet/lang/model/plan/relation.scala) → [TableScan](https://github.com/wvlet/wvlet/blob/main/wvlet-lang/src/main/scala/wvlet/lang/model/plan/relation.scala) via catalog lookup or known type definitions.
- [FileRef](https://github.com/wvlet/wvlet/blob/main/wvlet-lang/src/main/scala/wvlet/lang/model/plan/relation.scala) → [FileScan](https://github.com/wvlet/wvlet/blob/main/wvlet-lang/src/main/scala/wvlet/lang/model/plan/relation.scala) by inspecting JSON, Parquet, CSV, or TSV to obtain a `schema`.
- [ModelScan](https://github.com/wvlet/wvlet/blob/main/wvlet-lang/src/main/scala/wvlet/lang/model/plan/relation.scala) binds to the referenced [ModelDef](https://github.com/wvlet/wvlet/blob/main/wvlet-lang/src/main/scala/wvlet/lang/model/plan/plan.scala)’s `relationType`.
- [ValDef](https://github.com/wvlet/wvlet/blob/main/wvlet-lang/src/main/scala/wvlet/lang/model/plan/plan.scala) table value constants: when referenced as a table, the resolver detects `SchemaType` on the `ValDef` and rewrites to a [Values](https://github.com/wvlet/wvlet/blob/main/wvlet-lang/src/main/scala/wvlet/lang/model/plan/relation.scala) relation with that schema.

**Where types live today**
- The Typer assigns each expression's type to its mutable `tpe` field in place; the legacy `def dataType` reports a resolved `tpe` first and falls back to a structural computation (`typedOr`).
- Plans compute `def relationType`. Leaf/source plans also carry `schema: RelationType` in constructors; locally-scoped references (CTE aliases, flow stages) carry their relation type in `tpe`.
- Definitions store type on their `SymbolInfo` (authoritative for `ModelDef`, seeded for `ValDef`).
- Genuine type mismatches are collected as per-unit diagnostics (`CompilationUnit.typerErrors`); `CompilerOptions.failOnTypeErrors` turns them into compile failures. Columns that an input of known columns doesn't have (`MissingColumnCheck`), and arguments that can't be of the parameter's declared type (`ArgumentTypeCheck`), are warnings without it.

**Name visibility (issue #93)**
- Units declaring a named `package` are visible only within that package or through an `import`; standard-library presets and units without a package declaration are globally visible.
- A top-level name defined in multiple visible files resolves deterministically (source file name order) and reports a duplicate-definition warning.

Ongoing work: unifying `dataType`/`tpe` into a single field (issue #71); see issue #392 for the overall typing roadmap.

### 4) Normalization / Optimizations (ongoing)
Tree rewrites are expressed via `RewriteRule` and applied with the `transform*` APIs on plans/exprs. Typical examples:
- Rewriting expressions and seeds for every engine (`RewriteExpr`, `FoldReachableSeeds`)
- Rewriting what one engine lacks (`TrinoRewritePivot`, `HiveRewriteFunctions`, `HiveRewriteUnnest`)
- Pushing projections/filters (future work)

### 5) Execution Planning
[`ExecutionPlanner.scala`](https://github.com/wvlet/wvlet/blob/main/wvlet-lang/src/main/scala/wvlet/lang/compiler/planner/ExecutionPlanner.scala) turns a `LogicalPlan` into an [`ExecutionPlan`](https://github.com/wvlet/wvlet/blob/main/wvlet-lang/src/main/scala/wvlet/lang/model/plan/execution.scala) DAG used by runners:
- Removes `TestRelation`/`Debug` from evaluated queries while generating separate tasks for them.
- Emits tasks such as `ExecuteQuery`, `ExecuteSave`, `ExecuteValDef`.

### 6) Code Generation / Pretty Printing
`codegen/WvletGenerator.scala` and `LogicalPlanPrinter.scala` render plans/expressions back to Wvlet syntax for `explain` and logs. For SQL output and layout details, see:
- [GenSQL: SQL Generation](#gensql-sql-generation) — end‑to‑end SQL statement generation and task handling.
- [SQL Formatting (Wadler Doc)](#sql-formatting-wadler-doc) — how the pretty printer builds compact/expanded SQL.

## Typing Model

Types appear in three places today:
- **Expression nodes**: expose `def dataType: DataType` (structural).
- **Plan nodes**: expose `def relationType: RelationType` (structural/derived); leaf sources carry a `schema`.
- **Definitions’ symbols**: `symbol.symbolInfo.dataType` (a phase may assign a new `SymbolInfo`).

Short‑term plan (tracked in [#1175](https://github.com/wvlet/wvlet/issues/1175)):
- **Authoritative definitions**: Treat `SymbolInfo.dataType` as authoritative for definitions (`ModelDef`, `ValDef`).
- **Seed source relations**: For leaf sources (e.g., `TableScan`, `FileScan`, `Values`), keep `schema` on the node, and seed `symbol.dataType` from it so downstream code can read a uniform view via symbols.
- **Functional operators**: Keep intermediate operators purely functional: compute `relationType` from children; do not introduce new type fields.

## Traversal and Transformation

**Common utilities you’ll use while writing rules**
- `LogicalPlan.transform` / `transformUp` / `transformOnce` for plan rewrites
- `LogicalPlan.transformExpressions` to operate on embedded expressions
- `Expression.transformExpression` and the `traverse*` helpers for inspection

**Important details**
- Always return the original node if nothing changes (structural sharing reduces churn).
- When replacing a node with a new instance, the symbol (if any) is preserved and its `tree` back‑pointer is updated by `copyInstance`.

## Catalog and External Schemas

Resolving `TableRef` and `FileRef` requires external metadata:
- **Catalog lookup**: provides `SchemaType` for known tables.
- **File inspection**: JSON/Parquet analyzers infer `RelationType` for files.

The resolver rewrites leaves to `TableScan`/`FileScan` with an explicit `schema`, from which `relationType` is derived (or projected if `columns` are specified).

## Debugging and Developer Ergonomics

**Printing**
- `plan.pp` prints a readable tree with nested indentation.
- `WvletGenerator` renders a Wvlet program; useful in `explain` outputs.

**Logging**
- Many phases respect debug flags; append `-- -l debug` to test invocations to see detailed logs, e.g.:
  - `./sbt "runnerJVM/testOnly *RunnerSpecBasic -- -l debug"`

**Targeted testing**
- Parser/typing focused tests live under `wvlet-lang/src/test/scala/...` and can be run per class with `testOnly`.

## GenSQL: SQL Generation

GenSQL converts a resolved `LogicalPlan` (and its `ExecutionPlan` tasks) into executable SQL text for a target SQL engine. It orchestrates statement generation, handles dialect differences, and preserves useful metadata in header comments.

- **Entrypoint**: [GenSQL.scala](https://github.com/wvlet/wvlet/blob/main/wvlet-lang/src/main/scala/wvlet/lang/compiler/codegen/GenSQL.scala)
- **SQL printer**: [SqlGenerator.scala](https://github.com/wvlet/wvlet/blob/main/wvlet-lang/src/main/scala/wvlet/lang/compiler/codegen/SqlGenerator.scala)
- **Dialects and flags**: [DBType.scala](https://github.com/wvlet/wvlet/blob/main/wvlet-lang/src/main/scala/wvlet/lang/compiler/DBType.scala), `SQLDialect` enums
- **Formatting**: [CodeFormatter.scala](https://github.com/wvlet/wvlet/blob/main/wvlet-lang/src/main/scala/wvlet/lang/compiler/codegen/CodeFormatter.scala)

**What GenSQL does**
- **Plans tasks**: Uses `ExecutionPlanner.plan(...)` to obtain an `ExecutionPlan`, then walks tasks:
  - `ExecuteQuery(Relation)`: generates a single SELECT using `generateSQLFromRelation`.
  - `ExecuteSave(Save, ...)`: emits DDL/DML strings via `generateSaveSQL` (CTAS, INSERT INTO, COPY, DELETE). Honors dialect flags such as `supportCreateOrReplace`, `supportCreateTableWithOption`, `supportSaveAsFile`.
  - `ExecuteValDef`: evaluates native expressions (e.g., `NativeExpression`) and updates the `ValDef` symbol.
  - `ExecuteCommand(ExecuteExpr)`: prints an expression to SQL via the shared `SqlGenerator`.
  - **Concatenates** multiple statements with `;` and prepends a header comment containing version and source location.

**Generating a SELECT**
- `generateSQLFromRelation(relation)` performs:
  1) **Expand**: Inline `ModelScan` bodies and function arguments; evaluate backquoted identifier interpolations; re-run the `Typer` on the inlined tree.
  2) **Print**: Hand the expanded `Relation` to `SqlGenerator.print` with a `CodeFormatterConfig(sqlDBType = ctx.dbType)`.
  3) **Wrap**: Optionally add a header comment with compiler version and source position.

**Expansion details (inline models and locals)**
- **Model binding**: Looks up the referenced `ModelDef` and creates a child `Context` where model parameters are bound as `ValSymbolInfo` with their argument expressions.
- **Rewrite & evaluate**: Rewrites the model body with those bindings and evaluates backquote‑interpolated identifiers and simple native expressions.
- **Re‑resolve types**: Resolves the result again through `Typer.resolveRelation` to ensure types and schemas are consistent post‑inlining.

**SqlGenerator (SELECT/DDL printer)**
- **Purpose**: Works on `LogicalPlan` and `Expression` to produce a pretty‑printed SQL `Doc` using the Wadler‑inspired formatter.
- **Merges operators into SELECT** (`SQLBlock`):
  - Projection/aggregation → SELECT list (with `distinct` when present).
  - `where` right after `group by` → HAVING; otherwise → WHERE, over a nested SELECT when it follows `agg`.
  - `OrderBy`, `Limit`, `Offset` are positioned correctly and compacted when possible.
  - `WithQuery` emits `WITH ... AS (...)` CTEs before the main query.
  - Set operations (`UNION`, `INTERSECT`, `EXCEPT`) and pivots are lowered into supported SQL shapes.
  - DDL/updates like `CreateTableAs` and `InsertInto` are printed for engines that support them; VALUES handling respects `requireParenForValues`.

**Dialect handling**
- The current dialect (`ctx.dbType`) influences both printing and DDL choices:
  - `supportCreateOrReplace`, `supportCreateTableWithOption`, `supportSaveAsFile` change emitted statements.
  - Expression syntax variations (e.g., array/map constructors, row/struct support) are toggled by `SQLDialect` flags in [DBType.scala](https://github.com/wvlet/wvlet/blob/main/wvlet-lang/src/main/scala/wvlet/lang/compiler/DBType.scala).

**Outputs**
- **Single SELECT**: one SQL block with a header.
- **Multiple tasks**: concatenated statements separated by semicolons; a trailing semicolon is added for multi‑statement outputs.

**Notes and TODOs**
- **Show models** currently prints via `SqlGenerator` by introspecting known symbols; it may be moved out of SQL generation later.
- **Dialect coverage**: Some database dialects aren’t fully covered yet; adding support typically requires small DBType/SQLDialect flag updates plus minor printer branches.

## SQL Formatting (Wadler Doc)

Wvlet uses a Wadler‑style pretty printer to format SQL predictably. The generator builds a tree of small layout tokens (Docs), then flattens a Group to one line if it fits the configured width; otherwise it expands with newlines and indentation.

- **Doc algebra**: Text, NewLine, MaybeNewLine, WhiteSpaceOrNewLine (wsOrNL), LineBreak, HList (`+`), VList (`/`), Nest, Block, Group. See [CodeFormatter.scala](https://github.com/wvlet/wvlet/blob/main/wvlet-lang/src/main/scala/wvlet/lang/compiler/codegen/CodeFormatter.scala).
- **Groups**: Try a single‑line layout by flattening soft breaks; if the flattened length `<= maxLineWidth`, keep it; else render with real breaks and indentation.
- **Soft breaks**: `wsOrNL` becomes a space when flat, a newline when expanded; `MaybeNewLine` may elide entirely when flat. Use `LineBreak` for hard, non‑flattenable breaks.
- **Helpers**:
  - `cl(a, b, c)`: comma list with `,` + `wsOrNL` as a separator (compact when it fits; one item per line when not).
  - `wl(x, y, z)`: join with spaces; good for keywords and short fragments.
  - `group(...)`, `nest(...)`, `paren(...)`, `indentedParen(...)`: wrap subqueries/blocks so they compact or expand consistently.

Example (SELECT list)
```sql
-- Code pattern in generator
group(wl("select", cl(selectItems.map(expr))))

-- Compact (fits width)
select a, b, c

-- Expanded (too long; breaks at cl separator)
select
  a,
  b,
  c
```

Example (FROM with subquery)
```sql
-- Code pattern in generator
wl("from", indentedParen(query(child)))

-- Compact
from (select a from t)

-- Expanded
from (
  select a
  from t
)
```

Tuning knobs live in `CodeFormatterConfig` (indent width, max line width, dialect for printing expressions). `SqlGenerator` uses these building blocks so that adding new operators mostly means placing soft breaks (`wsOrNL`) at legal SQL boundaries and wrapping groups appropriately.

## Glossary

- DataType: type of an expression or column (e.g., `int`, `varchar(20)`, `array[int]`).
- RelationType: schema of a relation (table‑like value) with named fields.
- NamedType: a `(name, DataType)` pair describing a field.
- Symbol: stable identifier for a tree; anchors its `SymbolInfo`, which a phase may replace.
- Denotation (`SymbolInfo`): the symbol’s type and other metadata at a phase.

---

Questions or proposals? Open an issue and tag “compiler” or send a PR updating this page alongside your change.

## Invariants and Guidelines (WIP)

- **Avoid duplication**: Trees are immutable; types should not be stored twice when avoidable.
- **Consistency**: If a plan node has both a symbol and an intrinsic schema, keep them consistent (`symbol.dataType == relationType`).
- **Single source of truth**: Prefer computing types from children; use `SymbolInfo` as the single source of truth for definitions and named entities.
- **Locality**: Keep rewrites local and explicit; avoid hidden global state.

## Roadmap and Open Questions

- Symbol‑centric typing (definitions first, then source relations). See [#1175](https://github.com/wvlet/wvlet/issues/1175).
- Expand optimization passes (projection/filter pushdown, join key normalization).

If you’re about to change phase ordering, explain why in the PR description and update this page.
