# Fuse chains of row functions on the Wvlet engine

## Goals

- Per-row scalar expressions on the Wvlet engine still use 3–5× DuckDB's CPU on the synthetic per-row benchmark: sha256 → substring → 17-branch `case` → integer arithmetic → `::string` → concat, 4M rows.
- `RowFn.eval` is about 11% self time in the JFR profile. Each nested `RowFn` builds a whole intermediate vector (`VecBuilder.add` for every row), and the next call boxes the value back out with `vs(j).get(i)`.
- Outcome: a chain of row functions runs row by row. No intermediate vectors are built between them, and boxing happens only where vector values enter the chain. Values, NULLs, and the rows that fail stay the same, the plan text does not change, and the change sits behind one `Optimization` toggle.

## Background

- `RowFn` is the fallback for functions that have no vector kernel. Its function is `Array[Any] => Any`. For each row it reads every argument vector with `get(i)` and, unless the call is `nullSafe`, gives NULL when any argument is NULL. Since #3413 it reads constant arguments once per batch.
- Some expression nodes already have vector kernels: `Arith`, `CastExpr` (numeric casts since #3413), `Compare`, and `CaseWhen`. In the benchmark chain on current main, `sha256`, `substring`, and `concat` are `RowFn`s. `concat` wraps a non-string argument in a `CastExpr` (`ScalarFunctions.str`), so the only RowFn → RowFn edge is sha256 → substring.
- Two sessions are changing this code now:
  - wvlet-engine-substring-kernel moves `substring` to a vector kernel, which removes that edge.
  - wvlet-engine-sha256-jvm moves sha256 on the JVM to `MessageDigest`.
  - **After both PRs merge, the motivating benchmark has no RowFn → RowFn edge at all.** Plain RowFn fusion would not speed it up. The 11% `RowFn.eval` self time then comes from single calls (the row loop, boxing at `get(i)`, and `VecBuilder.add`), from the 17-branch CASE, or both.
- Guarded evaluation (`Guarded`): CASE branches, later CASE conditions, later COALESCE arguments, and the right side of AND/OR first run over the whole batch. Only when that run throws do they run again over the rows that need them. A row the guard excludes must never fail the query.
- CSE (`CommonSubexpressions.share`) runs in `Lowering` after `expr()` and its rewrites (`FoldConstants`, `FuseDecimalArith`, `MaskCaseWhen`, `SubstringInLists`, `DeferredNullChecks`), but only for projections and filters. Join keys, sort keys, and aggregate arguments go through `expr()` only. CSE moves shared subtrees into projected `__cse_k` columns, and `cse_function_ids` matches `RowFn`s by `functionId`.
- Volatile calls and UDFs (`RowFn.callsVolatile`, `UserFunctionExpr`) must not be shared, moved, or replayed. The optimizer must treat UDFs as opaque. An opaque `FnRef` can only be written as a process-local expression.
- Distributed fragments serialize the `RuntimePlan` with its bound expressions (`FragmentWriter.bexpr`), and each worker lowers its fragment itself (`PhysicalSteps.fragment`). A node made during lowering never passes through the codec.
- Precedent for the toggle: `fused_decimal_arith` changes how an expression evaluates but prints as before. It has a `noPlanChange` entry in `EngineOptimizerToggleTest` and a test that compares its values with the unfused path.

## Step 1 results (2026-12-19)

- Profile of q4h on current main: spark-6193 (aarch64, 20 cores), Zulu JDK 25.0.5.1, 4M rows, under the bench lock. Three runs took 5.98–6.81 s wall and 47.5–49.9 s CPU. JFR self time (843 samples):
  - `Kernels.compareScalar` 17%, `CaseWhen.evalBranches` 9%, and `CaseWhen.fill` 2%: about 28% goes to the 17-branch CASE's comparison passes.
  - `RowFn.eval` 14%: single `substring`/`concat` calls over columns. CSE already shares the `sha256` value and each CASE operand.
  - Arithmetic about 13%, and sha256 itself about 5%.
- Calls of a row function whose argument is another row function, counted with a temporary probe in `RowFn.eval`:
  - TPC-H: none of 4 calls.
  - TPC-DS plus spec/basic: 46 of 605 calls, almost all spec/basic function tests over a few rows (`concat(printf ...)`, `replace(regexp_extract ...)`).
- **Decision: C, narrowed to the CASE lookup (`case_lookup`).** Fusion (A) has nothing to fuse in these workloads. Typed single-call accessors wait until the substring kernel lands, since `substring` is most of what remains in `RowFn.eval`.
- `case_lookup`: a CASE of three or more WHENs that all test one deterministic string, INTEGER, or BIGINT operand for equality with non-NULL constants evaluates the operand once and looks up each row's branch. The first WHEN of a repeated constant wins, and a NULL operand takes ELSE. Branch values are evaluated as before, under `Guarded`, on the rows that take them. It is a flag on `CaseWhen`, as `const_case_select` is: the plan text and the fragment format are unchanged apart from one flag.

## Design

- Lane: **Standard**. It adds a new evaluation path for every query that calls row functions, behind a new toggle, and the profile decides its scope.
- **Step 1: measure on top of the sibling PRs.** Rebase onto the merged substring-kernel and sha256 PRs. Take a JFR profile on the Spark of the per-row benchmark and of TPC-DS SF1, and count the RowFn → RowFn edges in spec/tpch, spec/tpcds, and spec/basic. I report the split between single-call loops, chains, and CASE before writing code. The user approved "profile, then pick" among these; step 1 picked C (see Step 1 results):
  - **A, RowFn fusion as requested** (detailed below). It pays off only where real queries nest row functions, and not on this benchmark after the sibling PRs.
  - **B, A plus row evaluators for `CastExpr` and `Arith` inside a region**, so `concat(cast(...))` and `fn(x) + 1` chains fuse too. It needs per-row copies of the cast and arithmetic semantics, with their errors.
  - **C, faster single calls instead of fusion.** A `RowFn` reads primitive leaves through typed accessors (`isNull`, `getLong`, and so on) and appends to the typed builder without a second box. A CASE whose conditions all compare one operand with constants (the benchmark's 17-branch hex-digit CASE) becomes one lookup per row. This is likely where this benchmark spends its time.
  - My recommendation: run step 1 first and pick between A and C from its numbers. Each option goes behind its own toggle.
- **Fused node (A):** `FusedRowFns`, a `VExpr` that replaces a maximal subtree of `RowFn`s and keeps the original tree.
  - Leaves are the subtree's non-`RowFn` children: `ColRef`, `Const`, and vector-kernel nodes such as `Arith`, `CaseWhen`, or `CastExpr`. Each leaf is evaluated once per batch as a vector, as today.
  - Inner nodes are evaluated per row with no intermediate vector: a small tree of row evaluators with one reusable argument array per node. The output is built once.
  - Fusion applies only where a `RowFn` has another `RowFn` as an argument. A single `RowFn` stays as it is.
  - `children` returns the leaves, so `RowFn.callsVolatile` and other walks over the tree still work. `display`, `id`, and `Selection.cost` delegate to the original tree, so neither golden plans nor the order of filter conjuncts change.
- **Placement:** a separate pass after CSE. It runs on the output of `shared` for projections and filters, and on every lowered expression that skips `share` (join keys, sort keys, aggregate arguments). A fused node never hides a `RowFn` from CSE, and a region never crosses a `__cse` column.
- **NULLs:** each inner call keeps its own `nullSafe` rule. All of a node's arguments are evaluated before its NULL check, as today, so an argument that throws still throws when a sibling argument is NULL.
- **Errors and guards:**
  - The fused node is an ordinary `Batch => Vec`. Under a guard (a CASE branch, for example), `Guarded` retries it on the needed rows as it retries any expression.
  - Guarded nodes (`CaseWhen`, `Coalesce`, `AndExpr`, `OrExpr`) are never pulled into a region; they stay leaves.
  - The same rows fail as today. When two calls in one batch both fail, the error that surfaces first may differ, because the calls interleave row by row instead of running one whole vector after another.
- **Volatile calls, UDFs, and opaque functions are boundaries.** A volatile `RowFn`, a `UserFunctionExpr`, and a `RowFn` with an `FnRef.Opaque` are never inner nodes of a region, so they run exactly as often as today and stay opaque.
- **Distributed:** workers lower their own fragments, so the fused node needs no codec change. The worker fuses when the toggle is on in its own engine.
- **Toggle (A, not built):** `fused_row_functions`; the CASE lookup that was built uses `case_lookup`, at the end of the expressions group in `Optimization` and in `OptimizerOptionsTest`'s list. It gets a `noPlanChange` entry in `EngineOptimizerToggleTest` ("Changes how nested row functions evaluate; they print as before") and a bullet in `design/engine.md` next to `fused_decimal_arith`. The PR runs `WVLET_ENGINE_VERIFY=all`, as `design/engine.md` asks for changes that the plan text doesn't show.
- **Tests:**
  - A shared `FusedRowFnsTest` compares fused and unfused values, NULLs, and failing rows, including a fused region under a CASE guard and a volatile call at the boundary.
  - `ExprIdTest`'s case for the new class.
  - A check that `Selection.cost` is unchanged.
  - The toggle test entry, and `EngineFnRefRebindTest` passing with fusion on.
- **Benchmarks** run on the DGX Spark (spark-6193, aarch64, 20 cores, Zulu JDK 25, under `flock /home/leo/wvlet-bench.lock`, in `~/wvlet-perf/rowfn-fusion`). They use the synthetic `range` → Parquet benchmark and `engine-bench tpch/tpcds --ab <toggle>` at SF1. Every number comes with its host and conditions.

## Alternatives and Why Not?

- **Generated code (JVM bytecode or Janino):** the fastest option on the JVM, but the engine also runs on Scala.js and Native, where code generation is not available, so the whole interpreter would stay as well. It also adds a compiler dependency and the harder debugging that comes with it.
- **Specialized primitive function signatures (`Long => Long` and so on) in the registry:** removes boxing inside the functions, but every registry entry would need rewriting. Option C gets most of the gain with typed accessors at the call boundary only.
- **Fuse every node row by row (`Compare` and `CaseWhen` included):** vector kernels over primitive arrays beat a per-row interpreter, and a row-by-row CASE would change how `Guarded` retries work.
- **A fragment tag for the fused node:** not needed, because workers lower fragments themselves.
- **One reusable row array for the whole region instead of an array per node:** saves a few allocations per batch, but it makes argument positions depend on the region's shape, and the per-node arrays are allocated only once per batch anyway.
