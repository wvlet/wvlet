# Scanners and parsers

`wvlet.lang.compiler.parser` turns the text of a unit into an unresolved plan. `WvletScanner` and `SqlScanner` share `ScannerBase`, and the hand-written `WvletParser` and `SqlParser` share `SyntaxErrorReporter`.

## Strict parsing

- `ParserPhase.parseOnly` throws if the text has any mistake, with the first few in the message, and never repairs a text. Callers use the throw as an answer: `QueryLanguage.Auto` ("not this language") and the REPL ("the input isn't complete"). A repaired text would run another query than the one written.
- Text that is not a valid token fails in the scanner, where it is: at the opener for an unclosed quote or comment. No scanner path may log a problem and go on.
- Text that no database reads as SQL is an error also where the parser could guess: `group by a b` (a missing comma), `from select ...` without parentheses, or a type parameter that is no type. What the parser drops or guesses, `SqlGenerator` prints as another query.
- Operator characters that are no operator, such as `==`, are an `UNKNOWN_SYMBOL` token, which no rule of the grammar accepts. They are names only in quotes. A new operator needs its own token.
- The items of a list in brackets need a comma between them: call `endOfItem` (Wvlet) or `missingComma` after each item. Two commas in a row are an error, and a comma at either end of the list is not.

## Limits

- Expressions, queries, statement blocks, and types nest at most 1000 levels (`SyntaxErrorReporter.maxNesting`, DuckDB's default). Wrap a new rule that can hold itself in `nested(...)`. A thread's stack may run out before that: the JVM recovers with the same kind of syntax error, but Scala Native can't.
- Read a list or a chain, such as columns, `a.b.c`, or comments, in a loop, not with a call per item, so that a long query isn't an error.
- Convert the text of a number with `intValue`, `longValue`, or `doubleValue` of `SyntaxErrorReporter`: `toInt` throws an exception that isn't a syntax error.
- The work after an error must stay linear in the length of the text, also when it is a single line.

## Reading on after an error

- `ParserPhase.parseIntact` returns the statements without a syntax error, and every error. It is for editors only, as its plan lacks statements: the outline, completion, hover, definition, and diagnostics use it, the ones that compile through `CompilationUnit.ofEditor`. Both entry points run the same code, so their first error is the same.
- After an error, a Wvlet text is read on from the next semicolon outside of braces, or the next keyword that starts a statement (`WvletToken.statementStarts`, `WvletParser.statementHeadSoftKeywords`) on a line that isn't indented more than the first line of the text. SQL is read on after the next semicolon outside of a transaction. A keyword that also continues a query, such as `select` or `save`, is not a place to go on.
- A parser field that a failed statement may leave changed is reset in `resumeAt`.
- Next to a syntax error, editors show no type errors: a name may be unknown only because its definition is broken.

## Scans of text being typed

- With `ScannerConfig.reportErrorToken`, a scan returns an ERROR token instead of throwing, and goes on after it. REPL colors, completion, and the plan cache scan this way on every key press, so a scan must end: `ScannerBase.fail` needs at least one character read since the start of the token, or the end of the text.
- A look-ahead of several tokens (`peekAhead`, `peekTokens`) also scans this way. The error is reported when the parser reads that far, so the first mistake in the text is the one reported.
- `lookAhead` and `peekAhead` keep their last result. Anything new that changes what the scanner reads next, such as its region, has to be part of what a kept result is checked against.

## Messages

- A syntax error is written for the author of the query: what was expected, or what doesn't fit, with tokens as they write them. The names of `WvletToken` and `SqlToken` and the positions in the parser's source go to the debug log only.
- `KnownMistakes` holds the operators of other languages and the words that may be misspelled. A hint names only a form that compiles (`KnownMistakesTest` compiles each one), and nothing when no keyword, or more than one, is close. A name where only an operator fits is an error at that name (`failAtBareName`): a fragment needs `apply`, so a new operator keyword can't change what a query means.
- Fail through `expected("a value", t)`, `expectedToken`, or `syntaxError` of `SyntaxErrorReporter`, which add the token before, the construct being read, and the marked range. An unclosed bracket points at its opener.
- Wrap a new construct in `node("...")` (Wvlet) or `reading("...")`, with a name that fits after "in". This is all the work the success path does for error messages. Everything else is found by scanning the text again after the error, so don't record more while parsing.
- `SyntaxError.format` in `wvlet-api` is the look in the CLI and REPL. Editors mark the range themselves and show `SyntaxError.summary`.

## Gates

- `SyntaxErrorCatalogTest` holds the full message of common mistakes in `spec/syntax-errors/`. Add an entry for a new kind of mistake, and read the diff when a message changes.
- `SyntaxErrorRecoveryTest` breaks one token of texts under `spec/`: no crash, the same first error as `parseOnly`, and at most 3 errors in 95% of them. PRs run a sample. After a change to where reading goes on, run all files with `WVLET_PARSER_MUTATIONS=all`.
- `LexicalErrorTest` has a case per lexical error, in both languages, strict and being typed.
- `ParserFuzzTest` checks that any text ends in a plan or a syntax error. See [testing](testing.md#fuzz-tests).
