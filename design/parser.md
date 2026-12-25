# Scanners and parsers

`wvlet.lang.compiler.parser` turns the text of a unit into an unresolved plan. `WvletScanner` and `SqlScanner` share `ScannerBase`, and the hand-written `WvletParser` and `SqlParser` share `SyntaxErrorReporter`. The Markdown parser is separate and accepts any text.

## Strict parsing

- `ParserPhase.parseOnly` throws on the first mistake and never repairs a text. Callers use the throw as an answer: `QueryLanguage.Auto` ("not this language"), the REPL ("the input isn't complete"), and the dbt import. A repaired text would run another query than the one written.
- Text that is not a valid token fails in the scanner, where it is: at the opener for an unclosed quote or comment. No scanner path may log a problem and go on.

## Scans of text being typed

- With `ScannerConfig.reportErrorToken`, a scan returns an ERROR token instead of throwing, and goes on after it. REPL colors, completion, and the plan cache scan this way on every key press, so a scan must end: `ScannerBase.fail` needs at least one character read since the start of the token, or the end of the text.
- A look-ahead of several tokens (`peekAhead`, `peekTokens`) also scans this way. The error is reported when the parser reads that far, so the first mistake in the text is the one reported.
- `lookAhead` and `peekAhead` keep their last result. Anything new that changes what the scanner reads next, such as its region, has to be part of what a kept result is checked against.

## Messages

- A syntax error is written for the author of the query: what was expected, or what doesn't fit, with tokens as they write them. The names of `WvletToken` and `SqlToken` and the positions in the parser's source go to the debug log only.
- Fail through `expected("a value", t)`, `expectedToken`, or `syntaxError` of `SyntaxErrorReporter`, which add the token before, the construct being read, and the marked range. An unclosed bracket points at its opener.
- Wrap a new construct in `node("...")` (Wvlet) or `reading("...")`, with a name that fits after "in". This is all the work the success path does for error messages. Everything else is found by scanning the text again after the error, so don't record more while parsing.
- `SyntaxError.format` in `wvlet-api` is the look in the CLI and REPL. Editors mark the range themselves and show `SyntaxError.summary`.

## Gates

- `SyntaxErrorCatalogTest` holds the full message of common mistakes in `spec/syntax-errors/`. Add an entry for a new kind of mistake, and read the diff when a message changes.
- `LexicalErrorTest` has a case per lexical error, in both languages, strict and being typed.
