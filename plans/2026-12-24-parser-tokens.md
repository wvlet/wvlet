# Wvlet parser: read each token once, with fewer allocations

## Goals

- Halve what the parsers allocate, and get warm parsing to 2 times (`.wv`) and 1.5 times (SQL) the speed of the start commit 23fe6ba70.

## Background

- `lookAhead()` made a new `TokenData` per call, also for a token already read. The parsers call it several times per token.
- Every name was copied to a buffer and then to a string before the keyword lookup, also for keywords.
- `peekAhead(n)` builds a scanner per call, each with a buffer of 1,024 characters.
- `SqlParser` built its constant sets per instance, and `removeUnderscore` compiled a regular expression per number.

## Design

Lane: Express (pre-approved goal item, no change in behavior).

- The scanner keeps the `TokenData` of the looked-ahead token.
- `KeywordTable` finds keywords and symbols from the characters of the text, and tokens share its strings.
- `peekAhead` keeps its last result, and a scanner's buffer is allocated when it is needed.
- Comment attachment reads each node's span once.

## Alternatives and Why Not?

- **Skip the subtrees without a comment nearby:** spans don't nest. In 816 of 900 texts, some node starts before or ends after its parent.
- **Buffer the peeked tokens in the main scanner:** it would have to undo its state at interpolated strings. The kept result has most of the gain.
