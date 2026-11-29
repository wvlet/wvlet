# ADR: Stdlib function names are Wvlet's engine-neutral contract

Date: 2026-11-23 · PR #2322

## Context

- The `wvlet` engine is becoming the default local engine, and it lacks many functions users reach for: `sha1`, base64, `corr`, hyperbolic math, timestamp parsing, JSON builders, and more (`EngineStdlibCoverageCheck`, `EngineFunctionCoverageCheck`, PR #2320).
- Function names are hard to change once queries depend on them. Wvlet already has an engine-neutral standard: the stdlib's dot-syntax functions (`name.upper`, `price.round(2)`, `s.sha256`), which compile to each engine's SQL through `in duckdb` / `in trino` / ... variants (`wvlet-stdlib/module/standard/*.wv`).
- The engine follows the DuckDB dialect (`DBType.dialectContextName`, ADR 2026-11-21-wvlet-engine-connector). That made it tempting to port DuckDB's catalog (786 functions) by name. Doing so would make DuckDB's names, aliases, and quirks de facto Wvlet API: `argmax`/`arg_max`/`max_by` for one aggregate, `list_*`/`array_*` duplicates, `date_sub` that returns a difference, `to_days(n)` that builds an interval, and `array_unique` that returns a count.
- Engines disagree on names and on meaning. The comparison over ANSI, DuckDB, Trino, PostgreSQL, Spark SQL, Snowflake, and BigQuery is in `plans/2026-11-23-function-name-comparison.md`. Examples:
  - Parsing a timestamp is `strptime`, `date_parse`, or `to_timestamp`, with three format dialects.
  - `cast(2.5e0 as bigint)` is 2 on DuckDB/PostgreSQL (half even) and Spark (truncation), but 3 on Trino/Snowflake/BigQuery.
  - Day-of-week numbering has four schemes.

## Decision

### The contract
- The public function surface is the stdlib: receiver-first methods (`x.f(args)`) in snake_case, one name per capability, no aliases. Aggregations keep the column as the receiver (ADR 2026-10-27).
- A bare SQL function call (`select corr(a, b)`, `sql"..."`, `.sql` files) is engine SQL, not part of the contract. It works where that engine has the function.

### Choosing a name
Apply these rules in order:
1. **Existing Wvlet conventions win.**
   - `to_*` converts the receiver's value: `to_long`, `to_json`, `to_base64`. It never builds a different kind of value, so DuckDB's `to_days(n)` interval constructor is not adopted.
   - `from_*` converts back (`from_unixtime`, `from_base64`), and `try_*` returns NULL instead of failing.
   - `diff_*` / `add_*` for date math, `is_*` for predicates, `max_by` / `min_by` for value-at-extreme.
   - A function on the same kind of input as an existing one follows it. `s.split(separator)` returns an array, so the regex form is `s.regexp_split(pattern)`, not PostgreSQL/DuckDB's `regexp_split_to_array`.
2. **The ANSI SQL name, when there is one**, e.g. `normalize`, `json_object`, `json_array`.
3. **The name most of the seven sources share**, counting ANSI and the six engines, e.g. `corr`, `covar_samp`, `regr_slope`, `translate`, `sinh`, `sha1`, `regexp_extract_all`, `url_encode`.
4. **Otherwise a descriptive name in Wvlet style** (`round_half_even`, `day_name`), never an engine-specific abbreviation.

### Semantics are part of the name
- A stdlib function means one thing on every engine. Each dialect variant implements that meaning, wrapping the engine's function as needed. Where an engine cannot, the function is absent for that engine (a compile error), never different.
- The meaning is written in the function's doc comment and checked by the engine conformance probes. The recurring decisions:
  - Indexes and positions are 1-based.
  - Regex functions search for a match, except functions named `*_full_match`. `regexp_extract_all` defaults to the whole match (group 0).
  - `regexp_extract` returns NULL when the pattern does not match, as Trino, Snowflake, and BigQuery do; a match keeps its text, even an empty one. DuckDB and Hive return `''`, so their variants return the extract only on a match (PR for the 2026-11-23 dbt gap report).
  - `day_of_week` is ISO: 1 = Monday through 7. It already is today.
  - Day and month names are full English names.
  - `diff_*` counts unit boundaries crossed, as the DuckDB, Snowflake, and BigQuery `DATE_DIFF` variants do today. Hive's `months_between`-based variants truncate to complete months and are a follow-up.
  - `url_encode` encodes a space as `%20`. Trino and Spark encode it as `+`, so their variants wrap it.
  - Hex output is lowercase: digests (`md5`, `sha1`, `sha256`) and `to_hex`. `from_hex` accepts either case. Encoding functions work on a string's UTF-8 bytes, and decoders return a string (PR #2325).
  - NULL in gives NULL out unless the doc says otherwise. String concatenation is the existing exception (ADR 2026-11-18-string-concat-null).
  - Stdlib timestamps are UTC wall-clock times: `from_unixtime` reads epoch seconds in UTC, and `to_unixtime` floors to a whole second on every engine (DuckDB and Trino used to round half even).
  - Format patterns for parsing and formatting dates use strftime `%` codes. Variants for engines with Java- or Oracle-style patterns translate them. Today's `date.format(pattern)` passes the pattern through unchanged and is the first follow-up.
- Engine-only capabilities with no shared name (`mad`, `kahan_sum`, `damerau_levenshtein`, `list_grade_up`, `json_merge_patch`, ...) are added only on request, through the same rules.

### First names (tier 1)
- **Aggregates** (column receiver):
  - `y.corr(x)`, `y.covar_pop(x)`, `y.covar_samp(x)`
  - `y.regr_slope(x)`, `y.regr_intercept(x)`, `y.regr_r2(x)`, `y.regr_count(x)`
  - `x.kurtosis` and `x.skewness`, both sample statistics
  - `x.bit_and`, `x.bit_or`, `x.bit_xor`
  - Existing `max_by` / `min_by`; no `arg_max`.
- **Strings:**
  - `s.translate(from, to)`, `s.normalize` (NFC), `s.octet_length`
  - `s.regexp_extract_all(pattern)` / `(pattern, group)`, `s.regexp_split(pattern)`
  - `s.url_encode` / `s.url_decode` (`%20` for a space)
  - `s.hamming_distance(other)`, `s.jaro_winkler_similarity(other)` (0 to 1, case-sensitive)
- **Encoding:** `s.to_base64` / `s.from_base64`, `s.to_hex` / `s.from_hex`, `s.sha1`, and a top-level `uuid` that returns a string.
- **Math:**
  - `x.gcd(y)`, `x.lcm(y)`, `n.factorial`
  - `x.sinh`, `x.cosh`, `x.tanh`, `x.asinh`, `x.acosh`, `x.atanh`, `x.cot`
  - `x.round_half_even(digits)`
- **Date/time:**
  - `d.day_name`, `d.month_name`, `d.iso_year`
  - `s.to_timestamp(format)` and `s.try_to_timestamp(format)`, which returns NULL on failure. These are format overloads of the existing `s.to_timestamp`, with strftime codes; `to_timestamp(s, fmt)` is the name PostgreSQL, Spark, and Snowflake share.
  - `current_date`, `current_timestamp`, written bare: today's date and the current time in UTC on every engine, not the session time zone (PR for the date/time family)
  - `ts.to_time_zone(zone)` and `ts.from_time_zone(zone)` convert a UTC wall-clock time to an IANA zone's and back (user-approved addition, date/time PR). Spark's `from_utc_timestamp` / `to_utc_timestamp` were not adopted: rule 1's `to_*` / `from_*` reads the direction more clearly
- **Casts:**
  - `to_int` / `to_long` on a fractional value truncate toward zero on every engine (2.5 → 2, -2.5 → -2), like Scala/Java `toLong` and Spark. `round` stays the way to round.
  - Numeric `to_boolean` means non-zero is true.

- **Formatting** (user-approved addition, 2026-11-24, from the TD dbt gap report):
  - `fmt.format(a, ...)`, Scala/Java-style `'%s:%s'.format(a, b)`, with up to 5 arguments: each specifier takes the next argument and `%%` is a literal `%`. Number specifiers were added on 2026-11-28 (user-approved); before that the contract was `%s` and `%%` only.
  - The shared specifiers are `%d` (int and long; flags `-` `0` `+` and a width), `%f` (double and decimal; the same flags, a width, and a precision), and `%s` (text; `-` and a width). Everything else is engine-specific, and the wvlet engine rejects it by name. `%,d` is not shared: BigQuery spells it `%'d`.
  - `%s` of a number is an error on the wvlet engine, as on DuckDB and BigQuery; call `to_string` first. Trino prints it, with a text of doubles that differs from the others' (`1.0E20`).
  - `%f` rounding is not unified, because a template may be a column and SQL variants cannot rewrite its specifiers. The wvlet engine rounds a double by its exact binary value, ties to even, as DuckDB does (2.675 → 2.67; Trino gives 2.68). It rounds a decimal exactly, half up, as Trino does (1.005 → 1.01): DuckDB converts it to a double (1.00), which loses digits of large values, and Wvlet's fractional literals are decimals. NaN and infinity print as `nan` and `inf`, as on DuckDB and BigQuery; Trino prints `NaN` and `Infinity`.
  - The engine formats in shared Scala code (`PrintfFormat`) rather than `java.util.Formatter`, which rounds doubles differently from DuckDB. It chooses by the argument's planned type, since Scala.js cannot tell an int from a double at run time, so `%d` and `%f` need a cast for an element of unknown type.
  - A NULL argument gives NULL. DuckDB (`printf`) and BigQuery (`format`) already do; Trino's `format` and Hive's `printf` print `null`, so their variants check the arguments first. PostgreSQL prints `''`. Snowflake has no printf-style function, so `format` is absent there.
  - Fixed arities instead of varargs, so the NULL check can name each argument.

- **Map aggregation** (user-approved addition, 2026-11-24):
  - `key.map_agg(value)`, Trino's name (Snowflake's `OBJECT_AGG` builds an OBJECT, not a map). The receiver is the key, as `x.max_by(y)` reads `max_by(x, y)`.
  - Rows with a NULL key are skipped and NULL values are kept, as Trino does; a group with no key gives NULL. Keys must be unique: DuckDB and the engine raise an error on a duplicate, Trino keeps one value.
  - DuckDB has no `map_agg`, so its variant is `map(list(k) filter (where k is not null), list(v) filter (where k is not null))`. Absent on Snowflake (OBJECT_AGG drops NULL values), Hive, BigQuery, and PostgreSQL, which have no map aggregate.

- **Ordered aggregation** (user-approved, 2026-11-24):
  - `x.to_array(key)` collects the grouped values in ascending order of `key`, as an overload of the existing `to_array`. It is `array_agg(x ORDER BY key)` on DuckDB, Trino, and BigQuery, and `ARRAY_AGG(x) WITHIN GROUP (ORDER BY key)` on Snowflake. Absent on Hive, whose `collect_list` has no ordering.
  - The engine implements ORDER BY inside aggregate calls instead of dropping it, so `string_agg(x, ',' ORDER BY y)` in SQL input is ordered too.
  - NULL elements follow the existing `to_array`: DuckDB, Trino, and the engine keep them, Snowflake drops them, and BigQuery rejects them.

- **Ids** (user-requested, 2026-11-29):
  - `uuidv7` is the name DuckDB and PostgreSQL 18 share. It returns a string and gives a new value per row, as `uuid` does. Order within a millisecond is engine-specific.
  - `uuid` is a type, `uuid extends string`: `uuid` and `uuidv7` return it and `s.to_uuid` makes it from a string. The operator rules know no `uuid` type, so `uuid + uuid` and `1 + uuid` are no longer rewritten to `concat` and fail on SQL databases (user-approved). With a `string` result, `uuid.to_base62` would give NULL without an error. Values stay text on every engine.
  - `id.to_base62` is a method of `uuid` that encodes its 128 bits, and `s.from_base62` returns a `uuid`. The receiver type tells it apart from `to_base64` and `to_hex`, which encode a string's UTF-8 bytes, so the type is not repeated in the name.
  - `nanoid` / `nanoid(size)` / `nanoid(size, alphabet)`, in the argument order of the PostgreSQL extension. Sizes are limited to 1024.
  - The Base62 and NanoId functions run on uni's implementations, so only the wvlet engine has them. `uuidv7` is on DuckDB too.

- **Higher-order array functions** (user-approved, 2026-11-25):
  - `xs.transform(x -> ...)`, `xs.filter(x -> ...)`, and `xs.reduce((acc, x) -> ...)`, so arrays read like Scala collections and chain: `xs.transform(x -> x * 2).filter(x -> x > 2)`. `transform` and `filter` are the Trino, Spark, and Snowflake names (DuckDB's are `list_transform` / `list_filter`); `reduce` is the name four sources share. Scala's `map` was not adopted: `map` already names the map type and literal (`map {'a': 1}`), and `transform` is the shared SQL name (rule 3).
  - `reduce` folds from the first element, as DuckDB's `list_reduce` without an initial value, and an empty array is an error. Trino has only the initial-value form, so its variant is `reduce(slice(xs, 2, n), xs[1], f, s -> s)`; the out-of-range subscript keeps the empty-array error.
  - The Typer gives lambda parameters the element type of the array (both parameters for `reduce`), so methods on them resolve: `names.filter(s -> s.length > 3)` is string `length` on every engine. Parameters shadow same-named columns (`identify_lambda_param` in `formal/WvletFormal/NameLookup/Resolve.lean`).
  - `xs.exists(x -> ...)` and `xs.forall(x -> ...)` test for some / every element (user-approved, 2026-11-25). They are the Scala and Spark SQL names (ClickHouse: `arrayExists` / `arrayAll`); Trino's `any_match` / `all_match` read less naturally, and `any` already names the arbitrary-value aggregate. `exists(f)` overloads the no-argument `xs.exists` (not empty) as Scala pairs `nonEmpty` with `exists(p)`. `forall` stays one word, as in Scala and Spark. An empty array gives false / true. NULL follows SQL `or` / `and`: when no element decides the answer and the lambda gives NULL for some element, the result is NULL, as Trino's `any_match` / `all_match` and Spark do. DuckDB has no such function, so its variants fold the lambda results with `or` / `and`.
  - `xs.reduce(init, (acc, x) -> ...)` folds from an initial value (user-approved, 2026-11-25), the `reduce(arr, init, f)` that Trino, Spark, and Snowflake share. An empty array gives the initial value, and the accumulator takes its type. DuckDB's form is `list_reduce(xs, f, init)`.
  - `xs.zip_with(ys, (x, y) -> ...)` combines the elements at the same position (user-approved, 2026-11-25), the name Trino and Spark share. The shorter array is padded with NULL, as both do, and a NULL array gives NULL.
    - DuckDB has no `zip_with` and cannot call a lambda passed as a value, so its variant maps over the positions, `list_transform(range(1, n + 1), lambda __wv_i: ...)`, and applies the lambda in the template: `${f(this[__wv_i], other[__wv_i])}`. The function inliner substitutes the arguments for the lambda parameters (beta reduction), matching parameters by the symbol the Typer bound, so a nested lambda that reuses a name keeps its own binding.
    - The wvlet engine's lambdas cannot refer to values outside them, so it has an `in wvlet` variant and binds `zip_with` itself.
  - DuckDB 2.0 rejects the `x -> ...` arrow inside raw SQL templates, so `in duckdb` variants that write a lambda themselves use `lambda x: ...`. The arrow in user code is converted by the SQL generator.
  - DuckDB and Trino variants only, the engines CI runs them on. Snowflake's TRANSFORM / FILTER / REDUCE are a follow-up once they can be tested; Hive and BigQuery have no lambdas.

- **Units** (user-approved, 2026-11-29): the first functions Wvlet adds without an SQL model.
  - SQL functions are global, so their names carry the kind and the direction (`pg_size_pretty`, `parse_data_size`, `formatReadableTimeDelta`). In Wvlet the receiver's type can carry the kind, so **a new family defines a type, and its methods stay short and generic**. `pretty` is the one display name for values with a unit.
  - A bare unit says what a number is (`n.bytes`, `t.millis`), and `to_*` converts it to a number in a unit (`to_gigabytes`) or reads it from text (`to_data_size`, `to_duration`; `try_to_*` gives NULL on other text, as `try_to_timestamp`). Function-per-kind names (`format_data_size`), `from_*` readers (`'2.5h'.from_elapsed_time` reads backwards), and units as string arguments (`pretty('ms')`, unchecked) were not adopted.
  - A count has no unit and so no type: `n.pretty_count` and its reverse `s.to_count`. There is no `pretty_size` or `pretty_duration`, which would be second names for `n.bytes.pretty` and `t.millis.pretty`.
  - The types are traits erased in SQL: a data size is bytes and a duration is seconds. Arithmetic on them is not typed yet (the operator rules know no unit types), so calculate before adding the unit. An aggregation keeps the unit, before or after `group by` (`n.millis.sum.pretty`).
  - Units and text follow uni's `DataSize`, `ElapsedTime`, and `Count`, except that counts have no digit grouping, negative sizes and times are allowed (one bad row should not fail a query). Units are case-sensitive, as in uni.
  - Text rounds half up by `floor(abs(x) * 100 + 0.500000001) / 100`, the same double arithmetic on every engine (the last digit keeps decimal ties such as 1.005, which is just below the tie as a double, rounding up as in uni): `round(x, 2)` and `%.2f` differ by engine on ties. Strict readers fail by casting `'Invalid data size: ...'` to a number, because the wvlet engine has no error function; the casts of text are `try_cast`, because it evaluates CASE branches for whole batches. Converting a size beyond the long range (`to_bytes`) is an error, as for `to_long`, and NaN and infinity have no text (NULL).
  - DuckDB (and so the wvlet engine) and Trino only, the engines CI runs.

Later families (JSON, lists, maps, structs) add their rows to this ADR in the PR that introduces them, each with a comparison row.

### The engine's own SQL names
- The engine binds every function name that its dialect's stdlib variants expand to, so the stdlib works. Beyond that it adds a bare name only when the naming rules above would pick it, so `.sql` input on the engine reads like portable SQL.
- DuckDB-only aliases are not added.
- `DBType.Wvlet` gets its own `wvlet` dialect context.
  - It inherits the hand-written `in duckdb` stdlib variants (`type wvlet extends duckdb`), because the engine runs their DuckDB SQL.
  - It does not inherit the generated DuckDB catalog (`standard/duckdb/functions.wv`). Engine queries see a generated catalog of the names the engine binds (`EngineFunctions`), so a function the engine lacks fails at compile time with the stdlib name to use, not at run time with "Unsupported function in the engine".
  - The DuckDB connector keeps the full DuckDB catalog.

## Consequences

- Coverage is measured on the stdlib first (`EngineStdlibCoverageCheck`). The DuckDB-catalog count (`EngineFunctionCoverageCheck`) is a compatibility measure, not a target.
- Each new function is a stdlib definition with dialect variants, an engine implementation of what the DuckDB variant expands to, and a conformance probe. The stdlib reference page and the engine catalogs regenerate as usual.
- Existing definitions that break these rules are fixed in follow-ups, not renamed silently:
  - The probe found that the engine's double `to_long` rounds 2.5 to 3, but DuckDB's gives 2. Both change to truncation, as do the variants for engines that round: Trino, Snowflake, BigQuery, DuckDB, and PostgreSQL wrap the cast in `trunc`. The other candidates were half away from zero (Trino/Snowflake/BigQuery and plain `round`) and half even (DuckDB/PostgreSQL). Truncation was chosen to match Scala/Java `toLong`, which Wvlet's users expect, with `round` available when rounding is wanted.
  - `date.format(pattern)` passes engine-specific patterns through.
  - `type_of` returns engine type names (`INTEGER` on DuckDB, `int` on the engine).
- The `wvlet` dialect context was planned to land with the CLI default-engine switch, but #2316 switched the default first, so the context came in its own PR. It generates the engine's name list from `EngineFunctions` (`WvletEngineFunctionNames`) instead of a `.wv` catalog: the generated DuckDB catalog defs whose names the engine binds stay visible, so they keep their typed signatures, and names the engine binds without a DuckDB def still pass the check. Queries that call a DuckDB-only name on the engine then fail at compile time and must use the stdlib name or the DuckDB connector; the release notes list this.
