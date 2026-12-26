# Fail on every lexical error

## Goals

- A mistake inside a token (an unclosed quote, a stray character) always fails, where the mistake is. Today most only log a line, and the query compiles to something else.
- Text being typed (REPL colors, completion, plan cache) still scans without an exception or a loop.

## Background

- `ScannerBase.reportError` logs in the parsers and throws in editor scans. Unclosed `'` and block comments got their own failing path later.
- An unclosed `--- doc comment` drops the rest of the file. `spec/basic/query.wv` ran 3 of its 8 queries because of one.
- Look-ahead of several tokens starts another scanner, which reports the same error early or twice.

## Design

Lane: Express. The goal's lane is pre-approved, and the diagnosis is on the work item.

- One way to fail in the scanner: a syntax error at a position. `reportErrorToken` turns it into an ERROR token, for all kinds.
- Unclosed quotes and comments point at the opener, and a trailing `_` at the `_`.
- A character that starts no token fails with its code point, since smart quotes and no-break spaces look like the real ones.
- A single non-ASCII letter stays a name. In a longer word it fails: `select né` is read as `n as é` today.
- Look-ahead gives ERROR tokens, so the error is reported once, when the parser gets there. It also knows when it starts inside an interpolated string.
- In SQL, `---` starts a line comment, as in every SQL engine.
- CR LF: the scanner's folding of it never worked and shifted offsets, so it goes away. Strings keep their CR LF, as today.

## Alternatives and Why Not?

- Unicode names without quotes: new syntax, a separate decision.
- Collecting errors in the scanner and going on: belongs to recovery, the third item of the lane.
