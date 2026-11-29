# Return DuckDB's rows for `$` in regular expressions and for per-row function arguments

## Goals

- `$` in a pattern or a replacement of the regexp functions means what it does in DuckDB, on the JVM, Scala.js, and Native.
- An aggregate or window argument that differs per row is evaluated per row, or rejected, as DuckDB does. Today the engine reads it from one row.

## Background

- Follow-up of #2643, whose note lists these as known limits. The arguments #2643 rejects that DuckDB implements are a second PR, whose scope needs the user's go-ahead.
- Measured on DuckDB 2.0.1 through JDBC:
  - Without `(?m)`, `$` matches only at the end of the text. Java's also matches before a final `\n`. With `(?m)`, `^` and `$` match at every line, and `^` also after a final `\n`, where Java's doesn't.
  - A class ends where RE2 ends it: `[a[$]` is a class, `[[:alpha:]$]` has a POSIX class in it, and `&&` is two characters. Java reads nested classes and intersections, so finding which `$` are in a class needs RE2's rules.
  - In a replacement, `$` is text, `\0` to `\9` are groups, and `\\` is a backslash. Anything else after `\`, and a group the pattern lacks, are errors, also when nothing matches. A global replacement skips an empty match right after a match (`b*` in `abc` gives `-a-c-`).
  - `quantile_cont`, `quantile_disc`, `quantile`, `approx_quantile`, and the separator of `string_agg` must be constant: other expressions are bind errors, and so is a NULL fraction. A NULL separator gives NULL. Fractions are in [-1, 1], negative ones count from the largest value; `approx_quantile` takes [0, 1].
  - `lag` and `lead` read the offset and the default per row. A NULL offset gives NULL, without the default. The default is cast to the value's type.
  - `ntile` reads its argument per row: NULL gives NULL, and less than 1 is an error. `nth_value` reads its n per row, as the engine does, but NULL gives NULL and a large n isn't truncated.
  - Offsets and counts must be integers, or string literals of them.

## Design

Lane: Express — wrong rows with a clear diagnosis, no always-gate area. It is not to be merged without the user's approval (launch prompt).

- **Patterns are translated once**, before the platform compiles them: anchors are rewritten by the `m` flag in effect, and classes are re-written with RE2's rules. Native's library is RE2 with Java's `$`, so its patterns are translated too, except for the anchors under `(?m)`, as it has no lookaround.
- **Known limits of `(?m)^`**: Scala.js rejects it (it needs lookbehind, ES2018), and on Native it doesn't match after a final newline. Flags other than `i`, `m`, and `s` are rejected: Java and RE2 read `U` and `x` differently.
- **`regexp_split_to_array` follows DuckDB's loop** for empty matches, as `$` is one.
- **Replacements are expanded by the engine**, not by the platform's matcher, with RE2's syntax and errors.
- **Constant arguments are checked when binding**, for aggregates and aggregates used as windows, with DuckDB's rules. A non-constant `string_agg` separator, which the engine read per row, becomes an error, as in DuckDB. List fractions stay unsupported and are rejected with a message.
- **Window arguments are read per row**, and their types are checked when binding.
- No `Optimization` toggle, as turning it off would bring the wrong rows back. `design/engine.md` gets the contract.
- Tests extend `RegexCases` (all platforms, checked against DuckDB) and `EngineFunctionArgumentsTest`.

## Alternatives and Why Not?

- **Replace every `$` with `\z`.** It breaks classes, escapes, `\Q..\E`, and `(?m)`.
- **Use RE2/J on the JVM.** A new dependency, slower, and no Scala.js build.
- **Reject per-row `lag`, `lead`, and `ntile` arguments.** DuckDB implements them, and they need no new state.
