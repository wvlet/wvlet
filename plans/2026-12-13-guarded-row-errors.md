# Errors of rows that a guard excludes

Item: errors of rows that CASE, AND, OR, COALESCE, or if() exclude fail the query (rule 1 of [SQL semantics](../design/sql-semantics.md)). It blocks the rule-5 fixes that make integer `%` / `//` by zero, int32 overflow, decimals past 38 digits, and narrowing decimal casts fail: each would turn `case when b <> 0 then a % b end` into an error.

## Where the engine evaluates a guarded part on every row

- `CaseWhen.evalBranches`: the conditions after the first run on every row, including rows an earlier WHEN took; each branch taken by some row runs on every row. `CaseWhen.masked` runs the THEN value on every row.
- `Coalesce`: each later argument runs on every row while some row is still NULL.
- `AndExpr` / `OrExpr`: both sides run on every row (projections, and filters that don't select).
- `Selection.leaf` (filters that select): a cheap leaf runs over the whole batch even when earlier conjuncts removed rows.
- if() lowers to `CaseWhen`.
- `CommonSubexpressions` shares only parts some occurrence evaluates unconditionally, but counted the right side of AND / OR as unconditional: a part there that can fail now counts as conditional (TPC-DS q58 keeps one decimal cast unshared).
- Already safe: `PushDownFilters` and `reorder_conjuncts` keep parts that can throw (`Selection.isSafe`) in place; `DenseSelectedRows` only computes parts that can't throw.

## Options

1. **Selective evaluation, always** (DuckDB): gather the rows a branch takes, evaluate, scatter back. Correct by construction, but adds a gather and a scatter per branch per batch on the hot path, even when nothing fails (most CASE branches over TPC-DS are cheap arithmetic or constants).
2. **Deferred per-row errors**: kernels mark failing rows instead of throwing, and only rows that survive raise. Touches every throwing kernel (arithmetic, casts, row functions), and every composite must carry error masks. Too broad.
3. **Retry on error (chosen)**: evaluate a guarded part over the whole batch as today; only when it throws, evaluate it again over the rows that need it (gathered with `Batch.take`) and scatter the result, NULL elsewhere. If the error is in a needed row, the retry throws it. The happy path is unchanged apart from a try/catch, so batches that don't fail pay nothing; a batch whose excluded rows fail pays one extra evaluation of that part.

The needed rows: a CASE condition after the first, the rows no earlier WHEN took; a branch, the rows that take it; a later COALESCE argument, the rows still NULL; the right side of AND, rows where the left isn't FALSE; of OR, rows where the left isn't TRUE; a selecting filter's leaf, the rows still selected.

Volatile parts evaluated twice on the retry are fine: the first result is discarded.

Nested guards: inside a retry (a per-thread depth counter), a nested guarded part runs on its needed rows directly instead of trying the whole batch first, so a ladder of d nested guards retries O(d²) parts, not 2^d.

## Toggle and benchmark

The change makes no plan choice, and an `Optimization` toggle could only switch the catch block, which successful batches never reach, so a one-JVM toggle A/B would measure nothing. AndExpr / OrExpr have ~180 constructor and pattern sites, so a field for a toggle is also costly. Per `design/engine.md` ("a change that cannot be toggled is benchmarked against an origin/main worktree, alternating rounds"), benchmark TPC-H and TPC-DS SF1 against an origin/main worktree on a Spark under `flock ~/wvlet-bench.lock`, to confirm the try/catch costs nothing measurable.

## GPU

`GpuExprs` evaluates CASE / COALESCE on the device; device kernels don't throw per row, so nothing changes there. Integer `+ - *` already stay on the CPU unless constant; integer `/ // %` are offloaded, so the division-by-zero follow-up must check zero divisors on the device or keep them on the CPU.

## Tests

`EngineGuardedErrorsTest` compares rows with DuckDB for CASE (both branch kinds, later conditions, masked), AND / OR in filters and projections, COALESCE, and if(), and checks that an error in a row the guard selects still fails.
