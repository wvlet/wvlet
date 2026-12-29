# Two grouping keys of the same column name, with an agg

## Goals

- After `group by a.id, b.id` and an `agg`, both keys are named `id` on every target, as they are without an `agg` and after `select a.id, b.id`.
- Reading `id` after it fails with an error that says how to name the keys, instead of returning the first key.

## Background

- The Wvlet engine names the keys `a.id` and `b.id` since #3389, and the SQL of every other target names both `id`. The user chose `id` for both on 2026-12-29.
- With both named `id`, DuckDB and the engine would silently read the first key for `select id`. The engine's own check doesn't see it, as an aggregation drops the names of the inputs.

## Design

Lane: Standard, already approved by the user's answer; the merge is not approved.

- The type of an `agg` records the names that several of its keys have. The type passes through filters, `add`, joins, CTEs, and models, so the compiler reports a read of such a name for every target.
- Keys that an ON or USING of an inner or left join makes equal read as one column, as they do elsewhere in flow.
- `save to` on the Wvlet engine fails before the query runs, with the names to write: `group by a.id as a_id, b.id as b_id`. **Saves that work today fail until the keys are named.**
- `rename id` and `shift id` are ambiguous, `exclude id` drops both, and `a.id` isn't readable after the `agg`, as without an `agg`.
- Without an `agg`, reading `id` stays as it is.

## Alternatives and Why Not?

- **Check it in the engine only.** SQL targets would keep reading the first key.
- **Reject every read of a repeated name.** It would also change queries over `select a.id, b.id`, which weren't part of the question.
