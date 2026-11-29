# Return DuckDB's rows for one-argument trims and case-insensitive patterns

## Goals

- `trim`, `ltrim`, and `rtrim` without characters strip what DuckDB strips.
- A case-insensitive pattern, from the `i` option or inline flags, folds the letters RE2 folds, on the JVM, Scala.js, and Native.

## Background

- Follow-up of #2655 and #2668. Both were suspected from the code, and reproduce on the JVM.
- Measured on DuckDB 2.0.1 through JDBC over every code point:
  - The trims strip the 17 space separators (Unicode category Zs), and keep tabs, newlines, and other controls. The engine's `trim` strips controls instead, and its `ltrim` and `rtrim` both.
  - RE2 folds Unicode with simple case folding. On the JVM, an inline `(?i)` folds only ASCII: 2828 of 2933 cased letters match differently. Scala.js has the same rule, and rejects scoped flags and `\b` with Unicode folding.
  - Java's UNICODE_CASE isn't RE2's folding: `i` matches `ı` and `İ`. Setting it alone would make `(?i)i`, which is right today, wrong. The `i` option already has that bug.
  - With the `i` option, Java doesn't fold some ranges (`[A-Z]` and the Kelvin sign, Greek variants, digraphs): 90 letters differ in ranges, 58 elsewhere. RE2 also folds `\w`, so `(?i)\w` matches `ſ` and the Kelvin sign.

## Design

Lane: Express — wrong rows with a clear diagnosis, no always-gate area. It is not to be merged without the user's approval (launch prompt).

- **The trims share one rule** in the engine, used only by the SQL functions. Casts and parsers keep theirs.
- **The JVM folds Unicode for inline flags too**, and the translation of patterns handles where Java differs from RE2: `i` and its look-alikes, the members of a class, and `\w`. Hex escapes and quoted text are read too, and negated classes are folded first.
- **Scala.js gets the letters written out**, without the flag, so scoped `i` flags and `\b` work there too. Native is RE2, and needs no change.
- **The `i` option is fixed along the way**, as it is the same translation, also of literal patterns (`l`).
- **Known limits**: letters newer than DuckDB's Unicode data, `\p{..}` under `i` (Scala.js rejects it), and octal escapes. `ILIKE` has a path of its own, and is unchanged.
- No `Optimization` toggle, as turning it off would bring the wrong rows back, as in #2655. `design/engine.md` gets the contract.
- Tests extend `RegexCases` and `OptionalCases`, which run on all platforms and are checked against DuckDB.

## Alternatives and Why Not?

- **Only set UNICODE_CASE.** It trades wrong rows for letters like `é` for wrong rows for `i`.
- **Use RE2/J on the JVM.** A new dependency, slower, and no Scala.js build.
