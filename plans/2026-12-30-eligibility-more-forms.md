# Let more queries move between engines

## Goals

- `EngineEligibility` lets more queries move among Trino, Hive, and the Wvlet engine, and a query that moves still returns the same rows every time.
- Today, with the types of the built-in benchmark tables, 2 of 22 TPC-H and 0 of 99 TPC-DS queries may move between Trino and Wvlet, and 1 and 0 between Trino and Hive.

## Background

- The check refuses what it can't prove. Many refusals come from what it doesn't know, not from engines that differ: the type of a sum, the digits of a named expression, or which columns a subquery reads.
- Reasons come in sets, so most queries need several of these steps.
- Some reasons are real differences: decimal `avg` and `/`, subtotals, and a sum that overflows, which is NULL on Hive and an error elsewhere.

## Design

Lane: Standard, already approved by the start prompt, so this note is an FYI. Merges are approved after review and passing tests.

- **One form or small group per PR,** in the order of the queries it frees:
  1. Know what a name stands for: the kind and digits of a computed column are the widest of all that the query gives that name. A sum of whole numbers is judged by its own input.
  2. A limit after an order of every key of a `group by`: the keys are unique, so the kept rows are fixed.
  3. `exists`, `not in`, and scalar subqueries that read the columns around them.
  4. Joins of relations that share column names, when every column is named by its table.
  5. `concat`, unary minus, casts between known types, `coalesce`, `substring`.
- **Each form** gets its edge cases, a control that is allowed, and a place in the generator of `EligibilityAgreementTest`, which runs it on real Trino and Hive. A form with a counterexample stays refused, and the counterexample is recorded.
- **Counts are a test:** the TPC-H and TPC-DS queries that may move are listed for each pair, so a change shows what it frees.

## Alternatives and Why Not?

- Ordering text on the Wvlet engine as Trino does would free the most, but changes existing results, so it waits for the user.
- Trusting table statistics for overflow: they may be missing or old, and the check has no access to them.
