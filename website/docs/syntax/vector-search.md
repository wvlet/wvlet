---
description: Find the rows whose embedding is closest in meaning to a query vector, using nearest.
---

# Vector Search

`nearest(column, query_vector, k)` returns the `k` rows whose vector is nearest to a query vector, each with its `distance`. With text or images turned into vectors (embeddings) by a model, near vectors mean similar content. It works on any rows: tables, Parquet and JSON files, and the result of a query. No index is needed, but a large table can have [one](#search-a-large-table-through-an-index).

```wvlet run
val docs(id, title, embedding) = [
  [1, 'Columnar engines', [0.9, 0.1, 0.0]],
  [2, 'Row stores', [0.7, 0.4, 0.1]],
  [3, 'Baking bread', [0.0, 0.1, 0.9]],
]

from docs
apply nearest(embedding, [1.0, 0.2, 0.0], 2)
select id, title, distance
```

`nearest` runs only on the Wvlet engine, which is the default of `wvlet run`, `wv`, and the playground. Compiling it for DuckDB, Trino, Snowflake, or Hive fails. There, sort by a [distance function](#distances-as-functions) instead.

Wvlet doesn't compute embeddings. Store the vectors that your model gives for each row in an array column, and pass its vector for the question as the query.

## Filter before you search

A `where` before `nearest` narrows the rows to choose from, so you get the `k` nearest of the rows you want. One after it can only drop rows from the result:

```wvlet
from docs
where tenant = 1                          -- the 10 nearest rows of this tenant
apply nearest(embedding, [0.1, 0.2, 0.3], 10)
where distance < 0.5                      -- drop weak matches
```

## Find rows like another row

Put a query in parentheses to take the query vector from a table, instead of copying it into the query:

```wvlet
from docs
where id != 42                            -- leave out the document itself
apply nearest(embedding, (from docs where id = 42 select embedding), 10)
```

The query in parentheses runs once, before the search, and must return one row with one column that holds a vector. No row, several rows, or a NULL vector is an error. It can't use columns of the rows being searched.

## Choose a metric

`metric = '...'` sets how the distance is measured. Use the one your embedding model recommends; most text models are made for `cosine`.

| Metric | Distance | Use it for |
|--------|----------|------------|
| `cosine` (default) | 1 minus the cosine of the angle: 0 for the same direction, 2 for the opposite one | text embeddings |
| `euclidean` | the length of the difference (L2) | vectors whose length matters |
| `inner_product` | the inner product, negated so that smaller is nearer | vectors of length 1, or models trained with it |

```wvlet
from docs
apply nearest(embedding, [0.1, 0.2, 0.3], 10, metric = 'euclidean')
```

## What it returns

- Every column of the input, then `distance`, a `double`. If the input has a column named `distance`, rename it first.
- The nearest row first. Rows with the same distance keep the order of the input, so every run returns the same rows. On a [cluster](../engines/wvlet-engine-cluster.md), their order depends on how the input is split among the workers instead.
- The exact `k` nearest rows, or all rows with a vector when there are fewer. Only a table with a [vector index](#search-a-large-table-through-an-index) gives an approximate result.
- Never a row whose vector is NULL. With `cosine`, a vector of all zeros has no direction, so its distance is NaN and it comes last.

The column must be an array of numbers. The query vector and `k` must be constants: literals, a `val`, or model arguments. The query vector can also come [from a query](#find-rows-like-another-row). A vector with another number of dimensions than the query, or with a NULL element, is an error.

Without an index, every search reads the vectors of all rows, so narrow a large table with `where` first when you can. Vectors stored in Parquet as `FLOAT` or `DOUBLE` lists are the fastest to read.

## Search a large table through an index

A table in an [L-Store database](../engines/wvlet-engine-lstore.md#vector-index) can have vector indexes. Declare one for each column and metric you search by:

```wvlet
call create_vector_index('docs', column: 'embedding')
```

From then on, `nearest` on that column by that metric reads only the part of the vectors that is likely to hold the nearest rows. That is much faster on a large table, but **approximate**: a search may miss a few of the nearest rows and return the next ones instead. Everything else stays the same: a `where` before `nearest` chooses the rows to search, you get `k` rows whenever there are `k`, their distances are exact, and new, changed, and deleted rows count at once.

Two arguments choose between speed and completeness:

```wvlet
from docs
apply nearest(embedding, [0.1, 0.2, 0.3], 10, effort = 0.3)   -- search at least 30% of the index: finds more, takes longer

from docs
apply nearest(embedding, [0.1, 0.2, 0.3], 10, exact = true)   -- compare all rows
```

`effort` is a number above 0 and up to 1, by default 0.1. With `inner_product`, vectors of very different lengths need more effort than the other metrics.

With vectors of 128 dimensions or more, a table written by an older version of Wvlet answers indexed searches more slowly. Rewrite it once, for example into a new table with `save to`, and create the index on the new table.

`explain` shows `NearestIndex(..., approximate, ...)` when a search uses the index, with the number of files it searches through the index and the number it scans. A search compares all rows when:

- the table has no index for the column and metric, or `exact = true` is set
- something other than `where` and `select` of columns comes between the table and `nearest`
- `k` is over 1000

On a [cluster](../engines/wvlet-engine-cluster.md), the workers divide the files of the table, and each searches the indexes of its own. One worker then searches a table with a single file.

`order by embedding.cosine_distance(...)` with `limit` never uses the index, so its result is always exact.

## Distances as functions

To compute a distance without choosing the nearest rows, call a function on the column: [`cosine_distance`, `euclidean_distance`, `inner_product`, or `cosine_similarity`](./stdlib.md). They also run on DuckDB and Trino:

```wvlet
from docs
add embedding.cosine_distance([0.1, 0.2, 0.3]) as distance
order by distance
limit 10
```

To find rows by their words as well, combine it with full-text search in a [hybrid search](./hybrid-search.md).

A partial query of your own named `nearest` takes precedence over this operator.
