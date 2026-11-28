# Format numbers with `s.format(...)` on the wvlet engine

## Goals

- `'%d'.format(42)`, `'%05d'.format(42)`, `'%.2f'.format(3.14159)`, and `'%s=%d'.format('x', 3)` work on the wvlet engine, as they do on DuckDB and Trino.
- Where the engine still rejects a template, the error names the specifier the user wrote. Today a `%d` template fails with "%s takes text".

## Background

- The failure is deliberate, not a bug. `adr/2026-11-23-stdlib-function-naming.md` defines `fmt.format(a, ...)` with `%s` and `%%` only, and calls other specifiers engine-specific. The report from #2612 called it a bug before this was known.
- DuckDB (`printf`), Trino (`format`), Hive (`printf`), and BigQuery (`format`) have a variant and pass other specifiers through. Snowflake has none. Only the wvlet engine is limited to `%s`.
- Results measured on duckdb_jdbc 2.0.1 and a Trino 484 test server; BigQuery from its documentation; Hive not run, but its `printf` uses the same Java formatter as Trino:

| Form | DuckDB | Trino | BigQuery |
| --- | --- | --- | --- |
| `%d`, `%5d` (Trino: inferred), `%05d`, `%-5d`, `%+d` of an int or long | same | same | documented the same |
| `%.2f` of 3.14159 | 3.14 | 3.14 | accepts decimal and double |
| `%.2f` of double 0.125 / 2.675 | 0.12 / 2.67 | 0.13 / 2.68 | rounding not documented |
| `%.2f` of decimal 1.005 | 1.00 (goes through a double) | 1.01 (exact) | rounding not documented |
| `%.2f` of -0.001 | -0.00 | -0.00 | not checked |
| `%f` of NaN / infinity | nan / inf | NaN / Infinity | nan / inf |
| `%f` of an int | error | error | error |
| `%s` of a number | error | 42, 42.0, 1.0E20 | error |
| `%10s`, `%-10s` of text | same | same | documented the same |
| `%,d` | 1,234,567 | 1,234,567 | spelled `%'d` |

- Three of the points are real disagreements: rounding of `%f`, NaN and infinity text, and `%s` of a number.
- The playground runs the engine on Scala.js, and the CLI has a Native build, so the formatter cannot rely on `java.util.Formatter` matching across platforms.

## Design

Lane: Standard — it changes a recorded stdlib decision and adds user-visible behavior.

- User flow:
  - Someone writes `'%05d'.format(id)` in the playground or `wvlet run` and gets the padded text, with no cast.
  - A wrong pairing fails with the specifier, its argument position, the type it got, and a fix: `printf: %d takes an integer, but argument 1 is double; cast it with to_long or use %f`.
  - A specifier outside the supported set fails by name and lists the supported ones.
- The engine supports the forms the engines share:
  - `%d` for integers, with the flags `-`, `0`, `+`, and a width
  - `%f` for doubles and decimals, with the same flags, a width, and a precision (default 6)
  - `%s` for text, with `-` and a width
  - `%%`
- `%d` takes ints and longs, including integer sums, which the engine types as long. A decimal, double, or boolean is an error: Trino rejects all but long-like integers, and DuckDB's `1` for true is not portable.
- `%s` keeps accepting everything it accepts today besides text, such as booleans, dates, and timestamps.
- An argument whose type is unknown at planning (an element taken from a list or map) keeps working with `%s`; `%d` and `%f` ask for a cast, because Scala.js cannot recover the type from the value.
- `-` together with `0` is rejected: DuckDB zero-pads and Java rejects it. NaN and infinity are padded with spaces, not DuckDB's `nan00000`.
- `%f` of a double rounds its exact binary value, ties to even, as DuckDB and C do. NaN and infinity print as `nan` and `inf`.
- `%f` of a decimal is exact and rounds half up, so 1.005 gives 1.01 as on Trino, and `%.0f` of 2.5 gives 3 for a decimal but 2 for a double. A negative value that rounds to zero keeps its sign (`-0.00`), as on both engines. This departs from DuckDB, which loses digits by converting to a double. Wvlet's literal `3.14159` is a decimal, so this is the common case. **Needs your decision.**
- `%s` of a number stays an error. The text of a double differs between engines, and DuckDB and BigQuery reject it. **Needs your decision.**
- A NULL argument still gives NULL.
- One formatter in shared Scala code, so JVM, Scala.js, and Native print the same text. It picks the conversion from the column type, because Scala.js cannot tell an int from a double at run time.
- A constant template is checked when the query is planned, so the error appears even with no rows.
- The `.wv` function definitions keep their SQL. Their comments, the generated reference page, `website/docs/syntax/stdlib.md`, and the ADR entry describe the shared set and the known differences; the catalogs and `spec/snowflake-sql` are regenerated. `for-ai-agents.md` and the skill do not mention `format`, so they need no change.
- Tests cover conformance against DuckDB for every supported form, the documented decimal difference, error messages, and the portable forms as a spec that also runs on Trino.

## Alternatives and Why Not?

- **Keep `%s` only and fix the error message.** Smallest change and keeps the ADR as is, but number formatting stays unavailable on the default engine while every other engine has it. Offered on the card.
- **Use `java.util.Formatter`.** Matches Trino rather than DuckDB on rounding and NaN, and Scala.js and Native reimplement it.
- **Round decimals through a double, as DuckDB does.** Full conformance, but wrong digits for money and for large decimals.
- **Convert numbers to text for `%s`.** Convenient on the engine, but the same query then fails on DuckDB and BigQuery.
- **Make the other engines agree on rounding.** Their templates are plain strings, possibly columns, so a SQL variant cannot rewrite individual specifiers.
- **Also support `%,d`, `%x`, `%e`, `%g`.** The engines disagree on spelling or output; they can be added when someone needs them.
