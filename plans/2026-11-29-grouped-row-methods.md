# Resolve row methods before an aggregation after group by

## Goals

- `group by k` / `agg n.sqrt.sum` returns the sum of the square roots, on every target. Today the method is left in the SQL (`sum(n.sqrt)`), and the wvlet engine returns an empty value without an error.
- The same expression means the same with and without `group by`.

## Background

- After `group by`, a column that is not a key has the type `array[T]`, so that `n.sum` finds the aggregations of `array`. `n.sqrt` is then looked up on `array` and `any` only, and stays unresolved. Without `group by` the column has its row type, and all of this works.
- Observed on 2f210d8a3, after `group by k`, beyond the reported cases:
  - A wrong value, not only an empty one: `n.count_if(n.abs > 5)` returns `0` for 4 and -9 (should be 1), and `_.count_if(...)` does too.
  - `s.max_by(n.abs)`, `sum(n.abs)`, `(n.abs + 1).sum`, `(n + 1).abs.sum`, and `where n.abs.sum > 5` fail or are empty.
  - Names on both `array` and `string` pick the array version: `s.length.max` compiles to `max(cardinality(s))` on Trino, and `s.reverse.max` and `s.concat('z').max` fail on DuckDB and the engine (`list_reverse(s)`, `list_concat(s, 'z')`). `s.length.max` and `s.contains('y').bool_or` work there only because `length` and `contains` take both.
- `n.abs.to_array` stays unresolved for a different reason, with and without `group by`: the version that takes a sort key is chosen, then dropped for having no argument.
- The typer types an expression against one input relation. The name lookup rule that Lean models takes that input as given.

## Design

Lane: Standard. Query results change for users. No always-gate area.

- User flow: nothing to learn. A query that returned an empty or wrong value returns the right one. Without a row method, the compiled SQL is the same as today.
- Inside an aggregation, an operand (the aggregated expression or an argument) with a method that doesn't resolve is typed against the rows below the `group by`. Its methods then resolve as they do without `group by`. Name lookup, operator, and coercion rules are unchanged, only the input they get, so the Lean models and fixtures don't change.
- An operand whose methods all resolve today is left as it is: the same SQL, types, and `--strict` diagnostics. Typing every operand against the rows made `n.count_if(e.or_else(d) > '2024-01-05')`, which works, a `--strict` error.
- A column of the rows wins over a grouping key with the same alias (`group by n.abs as n`), as in the SQL that runs. A key that is no row column keeps its type.
- "An aggregation" is one of the aggregation and statistics members of `array` (`sum`, `max_by`, ...), or a SQL call of those names or of a common SQL aggregate (`array_agg`, `any_value`, `approx_distinct`, ...). The stdlib reference page already keeps the first list, and both will share one copy. A test checks every `array` member is classified.
- Window calls (`n.abs.sum over (...)`, `sum(n.abs) over (...)`) are left alone in both spellings.
- `group by k agg n.sqrt` stays an error, as no aggregation encloses the method. `s.upper.reverse` too.
- A bare column (`n.sum`, `n.avg`) keeps today's array type, so result types and `--strict` diagnostics of existing queries don't change.
- Real arrays are safe: a grouped `xs` of `array[int]` has rows of `array[int]`, so `xs.size.max` keeps the array method and `xs.sqrt.sum` stays unresolved. An array column without `group by` is not touched.
- `to_array` without an argument picks the version without parameters, so `n.abs.to_array` works.
- Tests cover numeric, string, date, and unit methods; arguments, `where`, real arrays, key aliases, windows, and `--strict`; values on the engine, DuckDB, and Trino; and the SQL for Snowflake, Hive, and BigQuery. The docs, the skill, and the ADR say that a row method may come before the aggregation.
- A spike that types every operand against the rows fixed the cases above except `to_array`, and the lang, runner, and engine suites passed with no golden change. The narrower rule here is not spiked yet.

### To decide

- **Names on both `array` and the column's type (`s.length.max`).**
  - Keep, as the request says: the array version when it is the only method. `s.trim.length.max` still uses the string version, as `trim` has no other meaning.
  - Recommended: the row's own method. `s.length.max` becomes `length(s)` on Trino instead of `cardinality(s)`, and `s.reverse.max` and `s.concat('z').max` work on DuckDB and the engine. The SQL also changes where it worked: Trino's `s.concat('z')` from `concat` to `||`, and `s.reverse` from `array_reverse` to `reverse` on Snowflake and BigQuery. Real arrays keep the array version. Columns of unknown type are unaffected.

## Alternatives and Why Not?

- **Fall back from `array[T]` to members of `T` in the method lookup.** A real array column has the same type, so `xs.sqrt` would become a row method, and `agg n.sqrt` would be accepted.
- **Give the column its row type after `group by` everywhere.** Changes the types of every `n.avg` and accepts `agg n.sqrt`.
- **Retry the unresolved methods in `AggregationResolver`.** Runs after the other methods were already resolved against the array, so `(n + 1).abs` and `s.trim.length` need a second typing pass, and a wrong array method can't be undone.

## Known limits

- Qualified columns (`g.n.abs.sum`) stay empty, with or without `group by`: a separate name resolution bug, noted in the Parquet session's plan.
- `order by n.abs.sum` after `agg` stays unresolved. The engine rejects any aggregation there, but on DuckDB and Trino the query would be valid.
- A SQL aggregate outside the list (an engine's own function) keeps today's behavior.
