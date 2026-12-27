---
description: Find rows by the words in their text columns and rank them by relevance, using search.
---

# Full-Text Search

`search('words', column, ...)` returns the rows whose text columns contain the words, each with a relevance `score`. It works on any rows: tables, Parquet, CSV, and JSON files, and the result of a query. No index is needed, but one makes searches of a large table much faster.

```wvlet run
val articles(id, title, body) = [
  [1, 'Columnar engines', 'A columnar engine reads only the columns that a query needs'],
  [2, 'Row stores', 'An engine for many small writes'],
  [3, 'Data lakes', 'Files on object storage, read by any engine'],
  [4, '東京タワー', '東京都港区にある'],
]

from articles
apply search('engine', title, body)
order by score desc
```

`search` runs only on the Wvlet engine, which is the default of `wvlet run`, `wv`, and the playground. Compiling it for DuckDB, Trino, Snowflake, or Hive fails.

## Write a query

A row matches when it contains every word of the query, in any of the columns and in any order. Upper and lower case are the same, and so are letters with and without accents: `cafe` finds `Café`.

| Query | Finds rows with |
|-------|-----------------|
| `columnar engine` | both words (`columnar AND engine` is the same) |
| `columnar OR row` | either word |
| `engine NOT columnar` | the first word but not the second |
| `"columnar engine"` | the words next to each other, in this order |
| `colum*` | a word that begins with `colum` |
| `title: engine` | the word in the column `title` |
| `title: (columnar OR row) engine` | parentheses group parts of a query |

- `AND`, `OR`, and `NOT` are operators only in upper case. `NOT` binds most tightly, then `AND`, then `OR`.
- Punctuation outside quotes separates words, so `wi-fi` finds rows with `wi` and `fi` next to each other.
- `''` in a query is one quote character, as in every Wvlet string.
- The query must be a constant: a string, a `val`, or a model argument. A malformed query is an error, and one without any word finds nothing.

## Rank the results

`score` is a `double`, higher for better matches ([BM25](https://en.wikipedia.org/wiki/Okapi_BM25)): it grows with the number of times that the words occur, counts rare words more than common ones, and favors short texts. To get the best matches, sort by it and add a limit:

```wvlet
from articles
apply search('columnar engine', title, body)
order by score desc
limit 10
```

Scores compare the rows of one search only. They depend on all rows that `search` reads, so a `where` before it changes them, and one after it doesn't:

```wvlet
from articles
where published_at >= '2026-01-01':date   -- search only these rows
apply search('engine', title, body)
where score > 1.0                         -- drop weak matches
```

## Show why a row matches

`highlight` marks the words that a query finds in a text, and `snippet` returns the part of a long text with the most of them. Give them the same query as `search`:

```wvlet run
val notes(id, body) = [
  [1, 'The scan reads each column on its own, so a columnar engine skips the columns that a query does not name'],
  [2, 'An engine for many small writes keeps the values of a row together'],
]

val words = 'columnar engine'

from notes
apply search(words, body)
select id, body.highlight(words, '[', ']') as marked, body.snippet(words, 6, '[', ']') as part
```

| Function | Gives |
|----------|-------|
| `s.highlight(query)` | the text with each match between `<b>` and `</b>` |
| `s.highlight(query, open, close)` | the same with your own marks |
| `s.snippet(query)` | at most 20 words of the text around the matches, with `…` where text is left out |
| `s.snippet(query, words)`, `s.snippet(query, words, open, close)` | the same with another number of words and your own marks |

- If you search with a `tokenizer`, pass it last: `s.highlight(query, '[', ']', 'words+porter')`.
- Column names in the query are ignored: `title: engine` marks `engine` in any text. Words after `NOT` aren't marked.
- In `snippet`, a Chinese, Japanese, or Korean character counts as one word. With the `trigrams` tokenizer, every character does.
- The text isn't escaped. Escape it yourself before you put the result in a web page, for example by marking with characters that the text doesn't have and replacing them after escaping.

## Chinese, Japanese, and Korean text

Text in these languages has no spaces between words, so any part of it can be found: `港区` and `京都` both find `東京都港区`. No setting is needed, and one text can mix languages.

## Choose a tokenizer

`tokenizer = '...'` changes what counts as a word, in the query and in the text:

| Tokenizer | Finds | Use it for |
|-----------|-------|------------|
| `words` (default) | whole words | most text, names, logs |
| `words+porter` | English words by their stem: `reading` finds `reads` | English prose |
| `trigrams` | any part of a word: `lumn` finds `column` | codes, identifiers, parts of words |

```wvlet
from articles
apply search('reading queries', body, tokenizer = 'words+porter')
```

## What it returns

- Every column of the input, then `score`. If the input has a column named `score`, rename it first.
- Each matching row once. The order is not defined without `order by`.
- NULL text matches nothing.
- The columns must be strings. Cast others, for example `search('2026', id::string)`.

## Search a large table faster

Without an index, every search reads the text of all rows. For a table of an [L-Store database](../engines/wvlet-engine-lstore.md), build a text index once, and later writes keep it up to date:

```wvlet
call create_text_index('articles', columns: 'title, body')
```

- The search doesn't change: `search` uses the index when all its columns are indexed with its tokenizer, and gives the same rows and scores.
- Put filters after `search`. With a `where` before it, the index isn't used, so do that only when the filter leaves few rows.
- A query that runs on a [cluster](../engines/wvlet-engine-cluster.md) gives the right rows but doesn't use the index. To search through it, [run the query on the server](../engines/wvlet-engine-cluster.md#choose-where-queries-run) with `use device local`.

See [Index text columns](../engines/wvlet-engine-lstore.md#text-index) for the tokenizer, rebuilding, and dropping an index.

A partial query of your own named `search` takes precedence over this operator.
