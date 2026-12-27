# Wvlet parser: linear comment attachment, with its gate and benchmark

## Goals

- Attach comments to a parsed plan without collecting and sorting all of its nodes, once for both parsers. This is over a third of the warm parse of `.wv` files.
- Give the parser's speed work a gate that shows every plan, span, and comment is the same as before, and a benchmark that compares two commits.

## Background

- Both parsers have a copy of the same code. It runs only for a text with comments, so a corpus without them hides its cost.
- The rule has quirks that users can't see but the formatter depends on: among nodes with the same start the innermost gets the comment, and comments before the last node go to the package. They stay.
- `ParserBench` in `wvlet-labs` compares Wvlet with Trino's parser. `scripts/remote-bench` runs only the commands of `bench/pack`.

## Design

Lane: Express (pre-approved goal item, no change in behavior).

- One traversal keeps the innermost node of each start offset in an array, and one sweep over the array and the comments attaches them.
- `engine-bench parse` measures the first pass in a new JVM, warm time, scan time, and allocation per character over `.wv` and SQL corpora with many comments. Its reports are those `remote-bench` reads.
- `engine-bench parse-dump` writes the tokens, plans, spans, and comments of every text to a file, so that the files of two commits can be compared with `diff`.
- A test compares the attached comments of all texts with the previous rule, and checks that a comment moved to the next node is found.

## Alternatives and Why Not?

- **Checked-in golden plans:** every PR that adds a spec text would have to regenerate them.
- **Attach comments while parsing:** a node's end and its parents aren't known yet, and speculative parses would attach twice.
