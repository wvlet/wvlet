---
description: "Find rows by their words with search, and find the rows that are nearest to a vector with nearest."
sidebar_label: "17.1 Full-Text and Vector Search"
title: "Full-Text and Vector Search"
---

# Full-Text and Vector Search

You can search a table by the words in its texts, or by *vectors*, which are arrays of numbers that stand for the meaning of the texts. Both searches run only on the Wvlet engine.

## Searching by Words

`search` takes the words to find and the columns to search. This table has three notes:

```wvlet run
val notes(id, body) = [
  [1, 'The blue pen writes well, and a new pen is cheap'],
  [2, 'Ink for the printer'],
  [3, 'Buy a pen and some ink'],
]

from notes
apply search('pen', body)
order by score desc
```

The result has the notes that contain the word `pen`, and a new column `score`. A higher score means a better match. Note 1 is first, because it has the word twice.

`search` compares whole words, and it ignores upper and lower case. With two words, a row must contain both. Write `OR` in upper case to accept either word:

```wvlet run
val notes(id, body) = [
  [1, 'The blue pen writes well, and a new pen is cheap'],
  [2, 'Ink for the printer'],
  [3, 'Buy a pen and some ink'],
]

from notes
apply search('blue OR printer', body)
select id, body
order by id
```

`search` returns a table, so you can put any operator below it. For example, `order by score desc` and then `limit 10` keep the ten best matches.

## Searching by Meaning

`nearest` finds the rows whose vectors are closest to yours. A search for `pen` doesn't find a note about a pencil, because the words differ. A machine learning model can turn a text into an *embedding*, which is such a vector. It gives similar vectors to texts with similar meanings.

Wvlet doesn't compute embeddings. Compute them with a machine learning model, and store them in an array column. Real embeddings have hundreds of numbers. The ones in this example have three:

```wvlet run
val docs(id, title, embedding) = [
  [1, 'How to choose a pen', [0.9, 0.1, 0.0]],
  [2, 'Pencils for artists', [0.7, 0.4, 0.1]],
  [3, 'Baking bread', [0.0, 0.1, 0.9]],
]

from docs
apply nearest(embedding, [1.0, 0.2, 0.0], 2)
select id, title, distance
```

The second argument is the embedding of your question, and the third is the number of rows to return. `nearest` adds the column `distance` and puts the nearest row first.

`nearest` returns two rows here even if neither is a good match. To drop weak matches, add a `where` on `distance` below it. A `where` above it does another job, because it chooses the rows that are searched.

[Full-Text Search](../../syntax/full-text-search.md) and [Vector Search](../../syntax/vector-search.md) cover the other options, and indexes for large tables. [Hybrid Search](../../syntax/hybrid-search.md) combines both searches.
