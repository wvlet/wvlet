# Reject or honor every function argument in the engine

## Goals

- `regexp_matches(s, p, 'i')` and the other regexp functions return DuckDB's rows when they are given options.
- A call with an argument the engine doesn't implement fails at bind time. Today it returns rows as if the argument were not there.

## Background

- The regexp builders read fixed positions and drop the rest. `regexp_replace` reads only `g`, and reads a non-constant or NULL options argument as no options.
- Most scalar builders do the same, as nothing requires a function to declare how many arguments it takes. Aggregates and ranking window functions have no check either.
- Where DuckDB gives the dropped argument a meaning, the engine returns wrong values: `ltrim`/`rtrim` characters, `trunc` digits, `list_sort`/`list_reverse_sort` order, `list_slice` step, `array_length` dimension, `min`/`max`/`arg_min`/`arg_max` n, `histogram` bins. Elsewhere DuckDB rejects the call.
- DuckDB 2.0.1 (measured through JDBC), for options:
  - `c`/`i`: the last one wins. `s`: `.` matches a newline. `m`, `n`, `p`: it doesn't (also the default; none of them changes `^` or `$`). `l`: the pattern is text. Spaces are ignored. `g` is accepted by `regexp_replace` only. Other letters, NULL, and non-constant options are errors, also over zero rows.
  - `regexp_extract(s, p, 'i')` takes options in third place. A list there names groups, and the result is a struct.
- The regex libraries differ. Java's `.` also excludes `\r` and Unicode line separators. Case folding is ASCII-only without `UNICODE_CASE`, which Scala Native (RE2) rejects, as it always folds Unicode, and which Scala.js can't combine with `\b` below ES2018.
- Other parts of a call are dropped before its arguments could be counted: the receiver of an aggregate or window method call that no stdlib function resolves (`x.sum(y)`), a `*` next to other arguments, DISTINCT, FILTER, and ORDER BY in window and scalar calls, and argument names (the SQL parser passes `trim(c from s)` as `trim(c, from = s)`, which trims the wrong operand).
- #2640 makes a constant a builder reads part of the expression's signature, so this branch starts from main after it.

## Design

Lane: Express — a bug fix with a clear diagnosis; the launch prompt leaves the scope to this note. It is not to be merged (user's instruction).

- **Options implemented** for `regexp_matches`, `regexp_replace`, `regexp_extract` (third or fourth argument), `regexp_extract_all`, and `regexp_split_to_array`, with DuckDB's letters and errors. They are parsed at bind time. A constant expression counts as a constant.
- The parsed options are part of the expression's signature.
- `.` excludes only `\n` on every platform, with and without options, as the options define it.
- On Scala.js, a case-insensitive ASCII pattern with `\b` folds ASCII only. A non-ASCII one fails.
- `regexp_like` takes two arguments: DuckDB has no such function, and Snowflake's options differ.
- **Every registered function declares its argument counts**: registering a scalar function without them doesn't compile, and aggregates and ranking window functions have a table that a test checks for completeness. Other counts, too few included, fail with the function's name and the counts it takes.
- **Other dropped parts of a call are read or rejected**: a receiver is the first argument, `count_if(x = 1)` is a comparison (the parsers read it as an argument named x), `trim(c from s)` trims `c` from `s`. DISTINCT, FILTER, ORDER BY, and IGNORE NULLS are rejected where they aren't read.
- Arguments only DuckDB implements (listed in Background) are rejected, and group name lists too. Implementing them is separate work.
- No `Optimization` toggle, as turning it off would bring the wrong rows back. `design/engine.md` gets the new contract and the engine docs page the new errors.
- Known limits, listed in the PR for follow-up: Java's `$` also matches before a final newline; `quantile_cont(x, y)`, `lag(x, y)`, and `ntile(y)` read a per-row `y` from one row; on Scala.js, the `\b` fallback above doesn't match K (Kelvin sign) with `k`.
- No stdlib signature changes, so no catalogs to regenerate.
- Tests compare each option with DuckDB on the JVM, run the same cases as literals on Scala.js and Native, and call every registered function with one argument too many.

## Alternatives and Why Not?

- **Check the counts at compile time.** The stdlib knows signatures, but raw `sql"..."` and method calls on untyped columns reach the engine unchecked.
- **Take the counts from DuckDB's catalog.** It lists arguments the engine doesn't implement, which are the ones to reject.
- **Link Scala.js as ES2018.** It fixes `\b`, but changes the output of every JS bundle.
- **Implement the rejected arguments here.** Each needs its own comparison with DuckDB, and an error is enough to stop the wrong rows.
