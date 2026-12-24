# `apply nearest(...)` by scanning

## Goals

- Users find the k rows whose embedding is nearest to a query vector, over any table or file, without building an index.

## Background

- The distance functions already rank rows, but `order by distance limit k` holds every row before it sorts, embeddings included.
- An index will answer the same query approximately. An ordinary sort must stay exact, so the search needs an operator of its own (decision D1 of the goal).

## Design

- Lane: Standard, pre-approved with the goal, including the syntax.
- User flow: narrow the rows with `where`, then `apply nearest(embedding, [0.1, ...], 10)`. The result is the 10 nearest rows, nearest first, with a `distance` column. A wrong metric, column type, or vector size fails with the reason.
- `metric` is `cosine` (default), `euclidean`, or `inner_product`, whose distance is negated so that smaller is always nearer.
- Rows with a NULL vector are never returned. Rows of equal distance keep the order of the input, so every run gives the same rows. On a cluster their order depends on the number of tasks.
- Each task of the scan keeps only its k nearest rows, and one sort merges them.
- It shares the way `search` and `reachable` become plan nodes. Other engines fail when compiling.

## Alternatives and Why Not?

- Recognizing `order by distance limit k`: an index would make an ordinary sort approximate.
- Returning rows unsorted, as `search` does: the operator already knows the order, and k is part of the question.
- A top-k inside the scan's tasks for every sort with a limit: useful, but it changes the plans of all queries. Left as a follow-up.
