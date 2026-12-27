---
description: Combine full-text search and vector search in one query, for retrieval-augmented generation (RAG).
sidebar_label: Hybrid Search
---

# Hybrid Search

[Full-text search](./full-text-search.md) finds names, codes, and rare words exactly. [Vector search](./vector-search.md) finds text with a similar meaning, even without a word in common. Running both and merging the results finds what either one would miss, which is what you want when you look up passages for a language model (retrieval-augmented generation, RAG).

This query searches the text chunks of one tenant both ways and returns the best three with the title of their document:

```wvlet run
val docs(doc_id, title) = [
  ['guide', 'Engine guide'],
  ['notes', 'Release notes'],
]

val chunks(id, doc_id, tenant, body, embedding) = [
  [1, 'guide', 1, 'A columnar engine reads only the columns of a query', [0.9, 0.1, 0.0]],
  [2, 'guide', 1, 'Vectors of similar text are near each other', [0.1, 0.9, 0.1]],
  [3, 'notes', 1, 'The engine now stores data by column', [0.8, 0.3, 0.0]],
  [4, 'notes', 1, 'Fixed typos in the manual', [0.0, 0.1, 0.9]],
  [5, 'notes', 2, 'A columnar engine for another tenant', [0.9, 0.1, 0.0]],
]

model by_words(words: string, t: int) = {
  from chunks
  where tenant = t
  apply search(words, body)
  order by score desc, id
  limit 50
  select id, row_number() over (order by score desc, id) as rank
}

model by_meaning(query: array[double], t: int) = {
  from chunks
  where tenant = t
  apply nearest(embedding, query, 50)
  select id, row_number() over (order by distance, id) as rank
}

model hits(words: string, query: array[double], t: int) = {
  from by_words(words, t)
  concat { from by_meaning(query, t) }
  group by id
  agg (1.0 / (60 + rank)).sum as relevance
}

from hits('columnar OR engine', [1.0, 0.2, 0.0], 1) as h
join chunks as c on h.id = c.id
join docs as d on c.doc_id = d.doc_id
where c.tenant = 1
order by h.relevance desc, c.id
limit 3
select c.id, d.title, c.body, h.relevance
```

## How the results are merged

A `score` and a `distance` can't be compared, so the query merges the ranks instead (reciprocal rank fusion): each search gives a chunk `1 / (60 + rank)`, and `relevance` is the sum. A chunk that is high in both lists comes first, and one that only one search finds still counts.

- **`60`** is the usual constant. A smaller one favors the very first results of each search.
- **`50`** is how many candidates each search contributes. Take a few times more than the rows you return.
- **To favor one search**, multiply its part, for example `2.0 / (60 + rank)` for the search by meaning. Compute that in each model before `concat`, as the two rows are summed afterwards.

## Adapt it to your data

- Put every filter, such as the tenant or a date, in both searches before `apply`, so that each one chooses among the rows you may return. Repeat it after the join, as the example does: if two tenants can have a chunk with the same `id`, the join would otherwise return the other tenant's text. The same goes for `doc_id`: if it is unique only within a tenant, join `docs` on the tenant as well.
- Use `OR` between the words of a question. Without it, a chunk must contain all of them. Put each word that a user typed in double quotes, after removing any double quotes in it, as in `"error:" OR "disk"`: punctuation such as `:` or `*` is part of the [query syntax](./full-text-search.md#write-a-query), and a query that isn't valid fails.
- Pass the vector that your embedding model gives for the question. It must be the model that made the stored vectors.
- `id` as the last sort key gives chunks with equal scores the same rank on every run.

`search` and `nearest` run only on the Wvlet engine.
