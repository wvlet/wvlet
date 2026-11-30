# Stricter test forms

## Goals

- A Wvlet `test` can state a result exactly: values with their types, rows in any order, and the error a query must end with. A curated Wvlet corpus can then be evidence, not only an example.
- Users testing their own models get the same forms.

## Background

- `should be` is lenient on purpose: Trino sends decimals and booleans as text, and 440 spec tests rely on it. Changing its meaning would break users' tests, so strictness needs new forms.
- The probe of 2026-11-30: `'1'` and `1.0` equal `1`, `'true'` equals `true`, `-0.0` equals `0.0`; NaN can't be written; `select distinct` returns rows in another order on DuckDB than on the engine.
- A query that fails ends the spec, so only `spec/neg` can check errors, one per file.
- DuckDB through JDBC, Trino, and the cross-platform connectors return values in different representations. The cross-platform route turns every value into text.

## Design

Lane: Standard — new syntax, and the forms are hard to change once released.

- User flow: write a query, add a `test` line, run `wvlet run` or the playground. A failure shows both sides and, for unordered rows, the missing and unexpected ones.
- Rows in any order: `test _.rows should be {[2], [1]}`, also with `should not be` and `exactly`. A multiset: duplicates count. Only on the right of `should [not] be` against `_.rows`, with rows as elements; a list inside a row keeps its order. No rows is `[]`; `{}` stays an empty struct and is rejected with that hint. A failure shows the missing and unexpected rows. Lenient equality isn't transitive, so rows are paired by augmenting paths, not greedily.
- Types: `test _.types should be ['int', 'decimal(10,2)']`, in Wvlet's names as `_.output` shows them.
- Exact values: `test _.rows should be exactly [[1]]`. A cell is (type class from the result's schema, value), a literal is one too, and both must be equal. No coercion, tolerance, or trimming.
  - Integers ignore the width and decimals the scale (`_.types` has them); doubles: 0.0 isn't -0.0, and all NaNs are equal; text by code points; lists, structs, and maps element by element; NULL equals NULL in a column of any type.
  - Typed literals: `1.0::double`, `'NaN'::double`, `'2024-01-02'::date`. `1.0` is a decimal.
  - Rows are positional. Names belong to `_.columns`.
  - Equal, different, or unknown: unknown fails `should be exactly` and `should not be exactly`. Unknown is what the route lost: text-only connectors, unresolved column types, nested values on JDBC whose elements became text, repeated names on JDBC, and timestamps on JDBC until a test shows that they arrive intact.
- Errors: `test _.error should contain 'Could not convert'`. `_.error` directly after a query expects it to fail: the error no longer fails the run, a query that succeeds fails the test, and other inspections of a failed query fail. Runtime errors only: compile errors stay in `spec/neg`. Only `should contain` and `should be` with a text: a negated form would pass on any other error. The query text that messages repeat is dropped, so a test can't match its own query. Only errors that the values cause can be expected, at the end of a statement: DuckDB's conversion, invalid input, out of range, and constraint errors, and the engine's invalid arguments, raised after the query was sent. Status codes don't tell these from time-outs or bugs, so this is a list of what is accepted, and errors of other databases always fail the run. A tested query reads every row, as the first rows may come before the one that fails.
- `exactly` is a word only after `should [not] be`, not reserved: columns of this name keep working.
- The Wvlet printer prints every form back. Docs, the agent page, and the bundled skill change in the same PR.
- Tests cover each form on DuckDB and the engine, with a wrong expectation that must fail.
- On the engine, nested columns have no element type yet, so `exactly` on them is unknown. Structs, maps, and timestamps with time zones are unknown everywhere for now.
- Two PRs: (a) `exactly`, `{[...], [...]}`, and `_.types`; (b) `_.error`, which changes how a run continues after an error.

## Alternatives and Why Not?

- **Make `should be` strict.** Breaks users' tests and Trino's specs.
- **`should match`.** Elsewhere it means a pattern, so it reads as looser than `should be`.
- **`unordered` or `in any order`.** New words, and the first contradicts `exactly`.
- **Compare the classes of the values.** Decimals, dates, and nested values reach a test as text on every route; only the schema has the type.
- **`_.rows.sorted should be ...`.** Needs an order over mixed types and NULL, and hides which row is missing.
- **`query should fail with '...'` as its own statement.** Reads well, but is a second form of assertion beside `_.x should ...`.
- **Compare the text of `_.json`.** Loses NaN and types, and depends on formatting.
