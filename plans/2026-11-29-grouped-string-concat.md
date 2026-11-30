# Resolve concat of an aggregated string to the string method

## Goals

- `group by k` / `agg s.max.concat('a')` compiles to `max(s) || 'a'` on every target, also when the type of `s` is unknown.
- `s.concat('a')` of a non-key column is an error, never an arbitrary row's value.
- A list or map function of the wvlet engine that gets another type reports a user error, not a ClassCastException.

## Background

- `concat` is a member of both `string` and `array`. With a known column type, `s.max.concat('a')` resolves to the string method (`wvlet run` at 97759ef7c returns the right rows). It goes wrong when the type of `s` is unknown, e.g. `wvlet compile` without a catalog.
- A receiver without a type is looked up in the aggregation shorthand, which searches every member of `array`, not only the aggregations. It finds `array.concat`, and the SQL becomes `list_concat(max(s),'a')`. The DuckDB CLI rejects `list_concat` of a string. For Trino the SQL is `concat(max(s),'a')`, which should work (not run).
- `max(s).concat('a')` and `any_value(s).concat('a')` after `group by` crash for a different reason: the call takes the type of its argument, and a grouped column is `array[string]`. `max(s).upper` fails from the same cause.
- `s.concat('a')` of a non-key column has the type `array[string]` there, so the array method is the one its type asks for. #2687 keeps row methods without an aggregation unresolved, so `agg n.sqrt` is an error.
- The engine is lenient for a bare non-key column: `agg s` and `s || 'z'` return an arbitrary row's value. So resolving `s.concat('a')` to `||` would hide the mistake.

## Design

Lane: Standard. Query results and SQL change for users. No always-gate area. The launch prompt says not to merge, so the PR stops for the user's approval.

- User flow: nothing to learn. A query that crashed or failed returns the right rows, or an error that names the function and the type it got. Nothing to back out of: no state or setting is added.
- `concat` with a string argument resolves to the string method when the receiver has no type and either the input is not grouped or the receiver contains an aggregation. A bare grouped column keeps the array method, so it stays an error on every target.
- With an array or unknown argument, nothing changes. `length`, `reverse`, and `contains` have no argument that tells the types apart, so they don't change either.
- A receiver with a known type resolves as today. Name lookup and operator rules are untouched, so no Lean model changes.
- The engine's list and map functions, with the lambda functions, report `INVALID_ARGUMENT` with the function name and the type they got. NULL handling doesn't change. This only replaces a crash, so there is no `Optimization` toggle.
- Tests cover the SQL on every target with and without a known type, grouped and not, and the engine's errors, including that an untyped `s.concat('a')` after `group by` never returns a value.

### To decide

- **What `n_name.concat('a')` on a non-key column means.** Recommended: an error, as for `n.sqrt`. The alternative is an arbitrary row's value, as for a bare `agg n_name` on the engine.
- **`max(s).concat('a')` with a SQL aggregate.** Recommended: in this PR it changes from a crash to the engine's error, and typing SQL aggregates of grouped columns becomes a follow-up, as it can change `--strict` diagnostics. The alternative is to fix the type here.

## Alternatives and Why Not?

- **Search only the aggregations in the shorthand.** Breaks `x.size` or `x.reverse` of columns with unknown types, which compile today.
- **Use the string method for every untyped `concat('a')`.** On the engine, a grouped column would return an arbitrary row's value.

## Known limits

- An array column of unknown type with `x.concat('a')` without `group by` changes from `concat(x,'a')` to `x || 'a'` on Trino. Both should append the element there; not verified on Trino.
