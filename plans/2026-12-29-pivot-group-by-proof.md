# Prove the rewrite of PIVOT to GROUP BY

## Goals

- Prove that `TrinoRewritePivot` keeps the rows of a pivot, and keep the proof tied to the code. It is the first dialect rewrite rule with a model.
- Settle the edge cases of a pivot against what DuckDB, Trino, and the Wvlet engine return.

## Background

- Trino has no PIVOT, so the rule writes one filtered aggregate per combination of the listed values.
- DuckDB has a PIVOT of its own, so its rows check the model's definition independently.
- Functions of the standard library are SQL text when the rule runs. It inserts FILTER clauses into that text.

## Design

Lane: Standard. The direction was approved with the task; two results change, so the merge waits for approval.

- Define a pivot by its long form: aggregate by grouping and pivot keys, then spread the rows into columns. The rewrite never builds that form, so the theorem isn't circular.
- An aggregate is any function of the rows it reads, so that the theorem covers those that keep NULLs.
- Export the cases as Wvlet text. One test compares the rule's plan with the model's group by, and another compares rows on the three engines.
- Fix the wrong results that the model found:
  - Trino counted other values' rows when a function had a FILTER clause of its own.
  - The Wvlet engine left the column of a listed NULL empty, though `k = null` is a null check in Wvlet.
  - The Wvlet engine grouped by a column that only a FILTER clause reads.

## Alternatives and Why Not?

- **Define a pivot as filtered aggregates.** That is the rewrite, so the theorem would say nothing.
- **Model the text of templates.** It needs a model of SQL's syntax. Running the queries checks it for less.
