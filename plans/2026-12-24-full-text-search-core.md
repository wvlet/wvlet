# Full-text search core: tokenizer, query syntax, and BM25

## Goals

- One definition of what a search query matches and how rows are scored, used by the scan (next PR) and by the L-Store index (a later one), so the index can never change a result.

## Background

- An index built on one platform is read on another. The JDK, Scala.js, and Scala Native carry different Unicode versions, so asking `java.lang.Character` would tokenize the same text differently.
- Chinese, Japanese, and Korean text becomes bigrams. A plain bigram index can't find a one-character query.
- BM25 needs the row count, average length, and document frequencies of the whole table before the first row is scored.

## Design

Lane: Standard, pre-approved by the goal run (2026-12-24).

- **Place.** `wvlet.lang.api.search` in `wvlet-api`: the compiler, the engine, and `wvlet-lstore` all depend on it, and on nothing else in common.
- **Unicode.** The classes and foldings of code points are a generated table in the source, with a version that an index stores.
- **Grams of every length at the end of a run.** 東京都 gives 東京, 京都, and 都. A one-character query is then a prefix lookup that misses nothing. Trigrams do the same.
- **Query syntax.** That of FTS5: terms are all required, `"phrases"`, `prefix*`, `AND`/`OR`/`NOT`, parentheses, `column: term`. Punctuation in a word is not an error; `columnar-engine` is a phrase.
- **Interface.** A `PostingsSource` gives, per column and term, the rows and positions in row order, plus lengths and live rows. `SearchMatcher` runs a query on one source. `SearchStatistics` are integers that add up over sources, so scores don't depend on how rows are split.
- **BM25.** FTS5's formula, with `ln(1 + (N - n + 0.5) / (n + 0.5))` as the inverse document frequency. FTS5's own can be zero or less for a term in over half the rows, and is then replaced by a constant.

## Alternatives and Why Not?

- A new module: one more artifact to publish and one more Native test binary to link, for a few files.
- Unigrams and bigrams both, as Lucene can: twice the postings, for what a prefix lookup already finds.
