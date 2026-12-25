# Report missing columns with `--strict`

## Problem

`wvlet compile --strict` ("Fail compilation on typing errors") accepts a query that reads a column its input doesn't have, for every target. DuckDB then reports the error at the generated SQL, and the Wvlet engine reports it only when the query runs.

## Cause

- `TyperRules.identifierRules` does notice the name: it sets the node's type to `ErrorType("Unresolved identifier: ...")`. Nothing reads it. `Typer.collectTypeMismatches`, the only source of expression diagnostics, looks at binary operators whose two operands are concrete scalars, and an unresolved operand makes them neither. The diagnostic class for it, `UnresolvedIdentifier`, was never created.
- `--strict` only throws the first error in `CompilationUnit.typerErrors`, so it reports nothing. The LSP reads the same list, so editors show nothing either.
- `TyperCoverageCheck` counts typed nodes over `spec/basic` against a floor. It doesn't tell a missing column from an untyped one.
- The engine finds the column later, in `Binder.column`, which looks it up in the physical schema of the plan.
- Part of the leniency is deliberate. Tables without a declaration or a catalog, raw SQL, and pivots have columns the compiler doesn't know, and `TyperDiagnosticsTest` pins that `unknown_col + 1` is not a type mismatch. The gap is that an input whose columns are all known is treated the same way.

## Behavior

With `--strict`, a name in `where`, `select`, `add`, `transform`, `group by`, `agg`, `order by`, or a join condition fails with `COLUMN_NOT_FOUND` when every column of the input is known and none has the name. Without `--strict` it is a warning, which editors show too: a declared table can be older than the real one, so failing by default could reject a query that runs.

- `Column not found: c_mktsegment (available: n_name, n_code)`, at the column's position.
- In a fragment: `Column not found: c_mktsegment in 'in_segment' applied at q.wv:5:1 (available: ...)`, at the column in the definition, also when that is in another file.

`MissingColumnCheck` runs on each resolved statement and only reads the typed tree, so name lookup, typing rules, generated SQL, and the Lean models don't change.

Names that some engine accepts are not reported: other letter case, `order by` of a column that the `select` before it drops, aliases of earlier items, a grouping key named in the following `select`, keywords such as `current_user`, and hidden columns such as `rowid`.

Not covered, on purpose:

- SQL files, whose clauses see names by other rules.
- An input built on one with unknown columns, even after a `select` that lists its columns.
- `zz.id` where `zz` is no relation of the input, and `no_col.f(x)` of an engine function with arguments, since the qualifier may be a schema.
- Unknown names in `exclude`, `rename`, and `shift`, which engines ignore today.

## Effect on specs

Every file under `spec/` was compiled before and after, with DuckDB's TPC-H and TPC-DS tables and without a catalog, for DuckDB and the Wvlet engine:

- Without `--strict`, results and generated SQL are identical, apart from the warnings.
- With `--strict`, the only new errors are in `spec/cdp-bench/oracle`, whose files read `run_cutoff` and other `val`s that `CdpOracle` puts before them. With those `val`s added, all 64 files compile.

## Argument types

An argument of `apply f(...)` or `from m(...)` whose type can't be the parameter's declared one is reported the same way, a warning and an error with `--strict`: `Type mismatch: parameter 'n' of 'm' is int, got string`. `ArgumentTypeCheck` compares kinds (number, string, boolean, date or timestamp), because engines convert within a kind. It accepts a string literal that reads as the declared type (`'1'` for an int), any string literal for a date, `null`, and unknown or other types.

Not covered: calls of scalar functions, whose definitions are chosen by other rules, and comparisons in a body such as `n_code = c` with a string `c`. Equality is always typed boolean (`equalityType`, modelled in Lean), so a check of it needs a rule for which pairs are errors first.
