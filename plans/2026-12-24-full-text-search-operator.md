# `apply search(...)` by scanning

## Goals

- Users find rows by the words in their text, ranked by relevance, over any source and without building an index.

## Background

- `wvlet.lang.api.search` already defines what matches and how rows are scored ([design](../design/full-text-search.md)). This change makes it an operator of the Wvlet engine.
- A BM25 score needs statistics of all rows, so no row can be scored before the last one is read.

## Design

- Lane: Standard, pre-approved with the goal, including the syntax.
- `from t apply search('query', title, body)` keeps the input columns and adds `score: double`; only matching rows stay. `tokenizer = '...'` is the one option.
- Rows aren't sorted. `order by score desc` and `limit` do that, as for any other column.
- The query is a constant. A literal one is checked when compiling.
- Nothing that removes rows moves below the search, as it would change the scores.
- Matching runs in the scan's tasks, and scoring after them, once. With a limit on a sort by score, only rows that can be in the result leave the scoring step.
- Other engines fail when compiling.

## Alternatives and Why Not?

- Two scans, one for the statistics: reads and tokenizes the text twice.
- A `match(...)` predicate with a `score()` function: the score would depend on the place of another expression in the query.
- Sorting by score inside the operator: costs a sort when the user wants another order.
