# Specs that the Wvlet engine skips

## Goals

- Each of the 15 spec/basic files that `RunnerSpecWvletEngineBasic` skips runs, or says which feature is missing or which engine it is for.
- An entry that is no longer needed fails the test, so that the list can't go stale.

## Background

- Three entries (`flow-params.wv`, `flow-run.wv`, `table-in-binding.wv`) already ran: nothing checked the list.
- `table-value-constant.wv` was also skipped on DuckDB, which hid two bugs of a table value without rows: `(values )` in the generated SQL, and no columns on the engine.

## Design

Lane: **Express**, tests and two small fixes with a clear diagnosis.

- An entry records the error that the engine fails with. A spec that runs, or fails in another way, fails the test.
- A file is split when one part needs a missing feature: views apart from `reshape`, and `use connector duckdb` apart from `use <schema>`.
- A spec asserts what Wvlet promises, not an engine's choice: `unpivot` rows are documented as unordered, and the name of an unnamed column and the text of a printed map are each engine's own.
- A table value without rows is `select null, ... where 1 = 0` in SQL, with the declared types, and has the declared columns on the engine.
