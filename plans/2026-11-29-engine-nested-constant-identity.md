# Keep nested constants of different types apart

## Goals

- `max(case when k > 0 then [1] end)` next to the same call with `['1']` returns `[1]` and `['1']`, as each does alone. Today both return `[1]`.

## Background

- The binder merges aggregate calls, group keys, and window calls with equal `VExpr.sig`, and `FactorOr` matches conditions by it, so equal text has to mean equal value and type.
- A scalar constant's text ends with its physical type, which settles the value's class. Inside a list or map, in an `any` constant, and in a `KeyedFn` key, nothing states the class: `1`, `'1'`, `1L` print alike, as do `interval '1' second` and `interval '1.5' second`, whose `toString` drops the fraction.
- `EngineConformance` reports these queries as matching. DuckDB's JDBC values keep the element type (`Integer[]` and `String[]`, map keys too); the comparison drops it, as `nested()` prints elements with `toString`, and `valueEquals` compares a number and a string by their text.

## Design

- Lane: **Express**. A correctness fix with a clear diagnosis and no always-gate area; merge authorization is recorded in the work item.
- A second text form, with the class of each value, is used wherever the type doesn't settle it: nested values, `any` constants and `any` IN lists, and `KeyedFn` values.
- Integers, booleans, and doubles stay bare, and so do strings that can't read as one of them. Other strings are quoted, and other classes carry a tag.
- Plan text of typed scalar constants doesn't change, except a double `-0.0` on Scala.js, which printed `0` like `0.0`. In nested constants, `any` constants, and `KeyedFn` keys, strings that read as another value gain quotes, longs `L`, decimals `:decimal`, and intervals their fields.
- `Const` of type any compares (`==`) by the same text, as `CommonSubexpressions` merges by `==` and Scala takes `List(1) == List(1L)`.
- Scala.js can't tell an `Int` from a whole `Double`, so `[1]` and `[1.0e0]` share a text there, as they share a value; class checks run on the JVM.
- Values with fields (intervals) print every field rather than their `toString`.
- No `Optimization` toggle, as turning it off would bring the wrong values back (as in #2640).
- Tests read raw engine values and classes, each call alone and together, for aggregates, group keys, window calls, and OR-factored filters.

## Alternatives and Why Not?

- Types on every element: the plan text of all nested constants and keys changes.
- A structured key instead of text: that is `ExprId`, designed separately.
- Comparing classes in `EngineConformance`: a wider change to every conformance query, so a follow-up.

## Follow-ups

- `[date '1970-01-02']` gives an Integer element even alone: a separate type loss.
- `EngineConformance` should compare the class of nested and scalar values.
- `Const(0.0, Float64) == Const(-0.0, Float64)` is still true, so passes that match by `==` can merge them.
- #2643 (function arguments) changes neither `KeyedFn.scala` nor `VExpr.scala`; its new `KeyedFn` call takes the new text. Both edit `design/engine.md` next to each other.
