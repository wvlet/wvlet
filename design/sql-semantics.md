# SQL semantics

This page owns how to decide what a SQL query means on the engine when other engines disagree. It covers the SQL route (`SqlParser` → engine) and the SQL that Wvlet generates for each target. Flow semantics are Wvlet's own; see the rules below for where they meet SQL.

## Reference engines

DuckDB, PostgreSQL, and Trino, and SQLite where its type rules apply. DuckDB is the one the tests run (`DUCKDB_JDBC_VERSION`): the oracle of `GeneratedQueryTest`, `EngineConformance`, and `DuckDBLogicTest`. A fix that decides a case records each reference engine's result in its PR: a run for DuckDB, and a run or the engine's documentation for the others.

## Rules, in order

1. **Standard SQL, or all reference engines agree: follow them.** Anything else is a bug.
2. **The engine gives a result that no reference engine gives: a bug.** For example, NULL for an integer modulo by zero, where the others fail or give NaN.
3. **The reference engines disagree: follow DuckDB on the SQL route.** Users who move from DuckDB to the engine keep their rows, and the oracle needs no exceptions.
4. **Fail closed.** SQL that DuckDB rejects is rejected, unless rule 3 or a Wvlet extension gives it a meaning. Supporting a form properly is a separate change, and the rejection comes first. An unsupported form must fail with a `WvletLangException`, never run with a guessed meaning.
5. **Don't lose information silently.** Overflow, narrowing casts, and malformed text fail or give NULL as the reference engines do; they never wrap, truncate, or guess.
6. **Presentation is not a wrong row.** A wider integer type than DuckDB's, type names, or the text of nested values differ only in presentation when every value is exact. They are their own category of known differences, below wrong rows. The exception is a difference that changes later results, such as a FLOAT that isn't rounded to 32 bits and then compares differently.
7. **Flow semantics are Wvlet's.** Once a flow form has a meaning, the SQL generated for every target must return the same rows. When a target can't express it, the generator writes it out (an explicit ORDER BY in a window, say) or fails.

Speed is not a reason to keep a result that rules 1, 2, or 5 call wrong. Under rule 6 the cheaper representation may stay.

## Text in generated SQL

Text of a query must stay text in the SQL of every target, as access checks run before SQL is generated.

- Write a string with `DBType.stringLiteral`, never with quotes of your own. A backslash in a Wvlet or SQL string is a plain character, and `StringQuote` escapes it for the databases that read it as an escape.
- Write a name with `NameExpr.toSQLAttributeName`, `DBType.identifierQuote`, or `DBType.qualifiedName` (a table to write to). A name in backquotes can be any text, also as a type or a struct field.
- SQL text means what its database does, and a flow means the same on every database. So `wvlet convert` writes out what differs for the target: array indexes from 0 and `rlike` as `sql"..."`, and `nulls first` in a descending order.
- `StringLiteralSqlTest` covers each kind of text, and `AccessCheckTest` that it can't add a table the check doesn't see.

## Who decides

| Tier | Rules | Decision |
| --- | --- | --- |
| A, bug | 1, 2, 4, 5 | Fix it, with a test that states the rule |
| B, DuckDB's choice | 3, 6 | Fix it; ask the maintainer first only when the change alters the rows of existing flow queries |
| C, Wvlet's choice | 7, and any case these rules don't settle | The maintainer decides before a fix |

Changes to oracles, floors, and known differences without a fix still need the maintainer's approval ([testing](testing.md)).

## Settled cases

| Case | Rule | Behavior |
| --- | --- | --- |
| `count_if` over no rows, in flow | 7 | 0 on every target. DuckDB's own `count_if` gives NULL, so the SQL generated for it counts a `CASE` instead |
| `-0.0 = 0.0`, in filters, groups, joins, and ranks | 1 | Equal |
| A boolean compared with a number | 3 | The boolean is 0 or 1 |
| Parquet UINT64 | 5 | `decimal(20,0)` |
| `TIMESTAMP '...'` without an offset | 1 | TIMESTAMP, not TIMESTAMPTZ |
| `extract(dow from d)` | 3 | 0 for Sunday to 6, as DuckDB and PostgreSQL, also in the SQL for Trino, whose own `dow` is `day_of_week`: 1 for Monday to 7 |
| Flow `x.count` | 7 | Counts the non-NULL values of `x`, as `count(x)` |
| An unqualified column that more than one input has | 1, 4, 7 | An error in SQL and in flow; in flow, join keys equated by ON or USING read as one column |
| Columns of `NATURAL` and `USING` joins | 1 | The join columns come first, once, as the standard and Trino order them |
| A key of an outer `USING` join read by an input's name, `u.b` | 1 | The input's own key, NULL in its unmatched rows; unqualified `b` is the merged key |
| `sum(bigint)` past 64 bits | 4 | An overflow error; DuckDB returns a 128-bit value |
| `ulid_string()` | 7 | A new value per row and per lambda element |
| A date or a timestamp `+` a string, in flow | 4, 7 | A compile-time error with a hint (`1.days`, `'1 day':duration`, or `d::string + 'x'`), not a concatenation; Trino rejects `date + varchar`, and DuckDB reads the string as an interval. In SQL, `--strict` reports it |
| A window in a sort key over computed columns: flow `select 10 - v as v \| order by sum(v) over ()` | 1, 7 | Flow reads the computed `v` (the projection opens a nested block); SQL's own `ORDER BY` over its SELECT reads the input's `v`, as SQL does |
| `(with u as ... select ...) order by k`, in SQL | 3 | `k` is a key of the SELECT in parentheses: it reads its input and `u`, as in DuckDB, where Trino reads only the output |
| A model parameter named like a column of the input it is read over: `model m(s: string) = { from t select s }` | 4, 7 | A compile-time error that asks to rename the parameter. Over an input of unknown schema (`sql"..."`, a table missing from the catalog), the name is the parameter. A column, of any type, never takes the type of a parameter of a model that reads its model |
| An error in a row that CASE, AND, OR, COALESCE, or if() excludes | 1 | Doesn't fail the query: a guarded part counts only the rows that reach it. AND / OR in a projection don't fail either, where DuckDB evaluates both sides |
| `x // 0` and `x % 0` of integers and decimals, and `x // 0.0` of doubles | 1 | An error, as in DuckDB, PostgreSQL, and Trino; `/` of doubles gives an infinity or NaN |
| INTEGER `+ - * // %` INTEGER | 1 | INTEGER, failing past 32 bits; with a BIGINT operand, BIGINT |
| `x // y` with a fraction: a DOUBLE, FLOAT, or DECIMAL operand | 3 | The plain quotient, `7.5 // 2` is 3.75, as in DuckDB, the only reference engine with `//`. Integers truncate |
| `x DIV y` of Hive and MySQL | 3, 4 | The quotient of whole numbers, truncated. With a fraction it fails and asks for `trunc(a / b)`, since `//` would keep the fraction; only SQL for Hive keeps `DIV` (user chose 2026-12-31) |
| A DECIMAL value past its type: arithmetic or SUM past 38 digits, an explicit CAST to a narrower DECIMAL | 1 | An error, as in DuckDB; TRY_CAST gives NULL. DECIMAL(38, 0) arithmetic, which also holds integers past BIGINT, fails past 128 bits as HUGEINT |
| A DECIMAL type wider than 38 digits, such as `DECIMAL(40)` | 2, 4 | An error, as in DuckDB and Trino (PostgreSQL's NUMERIC goes to 1000 digits); the engine used to read it as DECIMAL(38) |
| FLOAT (REAL) values | 1 | 32-bit, as in DuckDB, PostgreSQL, and Trino: casts, FLOAT arithmetic, and FLOAT with a decimal or an integer (also in comparisons) round to 32 bits; FLOAT with DOUBLE is DOUBLE; FLOAT prints its shortest float digits |
| A fraction in an interval literal, such as `INTERVAL '1.5' DAY` | 3 | Dropped toward zero above seconds, as in DuckDB: 1 day, and `'1.5' SECOND` stays 1.5 seconds; PostgreSQL keeps it as 1 day 12 hours. DuckDB keeps it in text with units, such as `'1.5 days'` |
| Spaces, hours, and years in `strptime` and flow `to_timestamp(format)` | 3 | As in DuckDB: spaces around the text are skipped, a space of the format matches one or more, and no others are; `%I` takes 1 to 12, and `%Y` no sign |
| The texts `infinity` and `-infinity`, in any case, as a DATE or TIMESTAMP | 3 | Casts, `try_cast`, and literals read them, as DuckDB does, also in flow (user chose 2027-01-01); `strptime` reads them and `epoch` by any format. An infinite value stays infinite when an interval or days are added. The average is the infinity among the values, or NULL with both. A difference with an infinite timestamp, a `range` up to one, and its time of day fail. Trino has no infinite dates. DuckDB's casts of `inf` and `epoch` still fail on the engine |
| The parts of an infinite date or timestamp: `year(d)`, `epoch(ts)`, `date_diff`, `last_day`, and so on | 3 | NULL, as in DuckDB, so `year(d)` isn't ordered like `d`: both infinities share the partition of NULL. `date_trunc` and `strftime` keep the infinity |
| Casts to MAP and STRUCT types, and lists of them | 2 | As in DuckDB: keys, values, and fields convert; STRUCT fields pair by name (Trino's ROW casts pair by position), a target field with no match is NULL, and no match at all is an error. TRY_CAST makes NULL the failing element, value, or field, the whole map when a key fails, and the whole value when the source is a VARIANT. A STRUCT casts to a MAP; a MAP to a STRUCT is an error (TRY_CAST: NULL) |
| `=`, `<>`, and `list_contains` of VARIANT values | 2 | As in DuckDB, values of different kinds are unequal: a number and a string, a boolean and a number, a DOUBLE and an integer. Integers and decimals of any width compare by value, as do FLOAT and DOUBLE. The engine knows the kind only of a value cast to VARIANT in the query; a VARIANT column compares as before |
| SQL `first(x)` and `last(x)`, aggregate and window | 3 | The first and last values, NULLs included, as DuckDB's `first`/`last` and the standard `first_value`/`last_value` |
| Flow `x.arbitrary` (`x.any`) | 7 | Any non-NULL value of the group, NULL only when all are NULL, on DuckDB (`any_value`), BigQuery (`any_value`), Trino (`arbitrary`), and the Wvlet engine. Snowflake reads `any_value`, not yet checked for NULLs. The user chose this on 2026-12-14 |
| Flow `route` | 7 | Its cases are the branches of one `CASE`, in order, so a row reaches one target: a NULL condition doesn't match, cases may share a target, and `else` takes the rest. A NULL key of `route by` is in no percentage bucket: it goes to `else`, or, when the percentages add up to 100 without an `else`, to the last percentage case |
| Flow `merge a, b on ...` | 4, 7 | A compile-time error that points to `from a \| join b on ...`; `merge` is a union of all rows |
| Flow `group by k` without an aggregate | 7 | The keys and `_`, the list of the group's rows as structs, with one struct per input after a join. A column that isn't a key is the list of its values, also inside a larger expression, except in the arguments of a function that the engine doesn't have, which may be an aggregate of the target. NULLs are kept, and NULL keys form one group. DuckDB (`list(struct_pack(…))`), the Wvlet engine, and Trino 479+ (`array_agg(row(x as "x"))`; a cast would have to repeat types that aren't always known exactly) return it; the other targets fail at compile time where the rows or a list are read, and compile keys, counts, and aggregates. The user chose this on 2026-12-22 |
| Flow grouping keys with the same column name, `group by a.id, b.id`, with and without an `agg` | 1, 4, 7 | Each key is named by its column, `id`, on every target, as after `select a.id, b.id`. After an `agg`, reading `id` is a compile-time error that asks for names (`a.id as a_id, b.id as b_id`), also through models and CTEs, unless an ON or USING of an inner or left join makes the keys equal. `exclude id` drops both. `save to` on the Wvlet engine fails with the same advice; DuckDB saves `id` and `id_1`. The user chose the names on 2026-12-29 |
| Order of the rows in a flow group | 7 | That of an `order by` before the `group by`, for the rows, column lists, and `first`, `last`, `array_agg`, and `string_agg`, through `where`, `select`, `add`, `exclude`, `rename`, `shift`, and `limit`; unspecified otherwise. The sort keys go inside the calls, since a target may ignore the order of a subquery (Trino does). Hive has no such call and fails at compile time |
| UTINYINT to UHUGEINT `+ - *` and negation | 2 | An error past the unsigned type, as in DuckDB (the only reference engine with unsigned types): unsigned with unsigned is the wider type, and with an integer literal that fits, the unsigned type; with another signed integer it is signed, and a UHUGEINT with a signed integer is DOUBLE, as are its round, floor, and ceil. The engine holds unsigned values in signed types, so `typeof` gives the stored type (user decision, 2026-12-14) |
| `quantile_cont(x, q ORDER BY k DESC)` and `quantile_disc` with an ORDER BY inside the call | 3 | As in DuckDB: one descending key, whatever it is, takes the quantile from the largest value (PostgreSQL's `WITHIN GROUP (ORDER BY x DESC)` agrees when the key is the argument); two keys, `median`, and the `quantile` alias ignore the order |
| `typeof(x)` | 2 | DuckDB's type names: `INTEGER`, `BIGINT`, `DOUBLE`, `VARCHAR`, `DECIMAL(10,2)`, `INTEGER[]`, `"NULL"` (Trino prints lower-case names of its own). Types the engine holds in a wider one print that type: SMALLINT as INTEGER, UBIGINT as DECIMAL(20,0) |
| `arg_min(x, y)` / `min_by` and `arg_max` / `max_by` when `x` is NULL, in SQL and flow | 3, 7 | Rows whose `x` or `y` is NULL are skipped, as in DuckDB (user chose 2026-12-14); Trino skips only a NULL `y`, so flow on Trino can still return NULL |
| `approx_count_distinct` and other approximate functions | 3 | May return the exact value: DuckDB's HyperLogLog estimate is its own implementation choice, so `test_approximate_distinct_count.test:59` stays an accepted known difference (user chose 2026-12-14) |
| `list_concat` with NULL arguments | 3 | NULL lists are skipped; only untyped NULLs alone give NULL (`list_concat(NULL)`), typed NULL lists give `[]`, as in DuckDB |
| A negative list position, `xs[-1]` and `list_extract(xs, -1)` | 3 | Counts from the end, as in DuckDB; Trino rejects it in a subscript. Position 0 and positions past the list are NULL |
| A subscript of JSON, `j[1]` and `j['a']` | 3 | The element, from 0 and from the end when negative, or the value of the key, as JSON, as in DuckDB. `list_extract` of JSON reads its text there and here |
| A map looked up by a literal text, `m['2024-01-01']` with DATE keys | 3 | The text is cast to the type of the keys, as in DuckDB, and fails when it isn't one |
| `map(a, b)` in SQL that is printed or converted, and `` `map`(a, b) `` in flow | 1, 4 | A list of keys and a list of values, as in DuckDB and Trino, when `a` is a list. A key and its value, as in Hive, when `a` is surely no list, or `b` is none and the type of `a` is unknown. When neither type says it, the call is printed as it is written: a database that reads it in the other way rejects the types, so it never gives other rows. Four or more arguments are pairs. A map of two lists that aren't written out is an error for Hive |
| A number with an exponent, such as `2.5e1` | 1 | A DOUBLE, as in DuckDB and Trino (NUMERIC in PostgreSQL); `2.5` is a DECIMAL. Generated SQL keeps the exponent |
| A DOUBLE cast to text, and `'inf'`, `'infinity'`, `'nan'` cast to DOUBLE | 3, 6 | DuckDB's text: the shortest digits, fixed from 1e-4 to below 1e16 (`123456789.125`, `100.0`), otherwise `1.5e+16` or `1e-07`; `inf`, `-inf`, `nan`. Those words read back in any case and with a sign |
| Text cast to a number | 3 | As in DuckDB, `_` may stand between digits (`1_000`), and only the digits 0 to 9 count: full-width digits, a suffix (`5F`, `10d`), and `0x1p3` fail |
| Text cast to BOOLEAN | 3 | `true`, `t`, `yes`, `y`, `1`, and their opposites in any case, as in DuckDB, without spaces around them |
| A DOUBLE cast to DECIMAL | 3 | As in DuckDB, the product with 10^scale is computed as a DOUBLE and rounded, so `1.005::double::decimal(10,2)` is 1.00. Trino and PostgreSQL round the printed digits and give 1.01 |
| A set operation with a text branch beside a number, boolean, date, timestamp, or interval branch, in SQL and flow | 3 | The column is VARCHAR, and every branch of one chain is cast to it at once (`true UNION ALL 1 UNION ALL 'x'` gives `'true'`), as in DuckDB; a chain in parentheses is typed on its own first. SQL `text + x` and `sum(text)` then fail and need a cast; flow keeps `+` as concatenation (user chose 2026-12-14) |
| `0xFF` in SQL | 3 | No hexadecimal literals: `select 0xFF` is `0` aliased `xFF` and `select 0xFF x` is a syntax error, as in DuckDB (Trino, PostgreSQL 16+, and SQLite read 255); in flow it is a syntax error |
| `upper` and `lower` of letters whose full mapping is longer or depends on the word | 3 | One code point at a time, as in DuckDB: `upper('ß')` is `ẞ`, not `SS`, `upper('ﬁ')` stays, a final `Σ` is `σ`, and `İ` is `i`; the same in every locale. A letter added in a newer Unicode version than DuckDB knows may still be mapped |
| `log(b, x)` and `log2(x)` | 3 | Quotients of `log10`, as in DuckDB, so powers of 2 and 10 give whole numbers; Trino's quotients of `ln` can differ in the last digit |
| Flow `replace(s, '', x)`, an empty search text | 7 | `s`, as in DuckDB and PostgreSQL. Trino and Hive insert `x` between all characters, so their SQL has a guard; not checked on Snowflake (user chose 2026-12-31) |
| `list_distance`, `list_inner_product`, `list_cosine_similarity`, and `list_cosine_distance` | 3, 6 | As in DuckDB: a NULL list gives NULL; a NULL element or lists of different lengths are an error; the cosine is NULL for empty lists and NaN when a vector is all zeros or has an infinity. The result is a DOUBLE computed in doubles, also for FLOAT[], where DuckDB computes in FLOAT |
| The group of `regexp_extract(s, p, i)` from a column | 4 | An extension: each row takes its own group, by DuckDB's rules for a constant one. DuckDB rejects a group that isn't constant; Trino takes one from a column, and PostgreSQL's `regexp_substr` has it as an ordinary integer argument. The user chose this on 2026-12-31 |
| `zip::string` directly on a column of a CSV file, in flow | 7 | The text in the file (`007`, `1.50`), also through operators that pass the column on and models that aren't materialized. After a group by that column, a set operation, `dedup`, or a build, the value's text. SQL files send the cast as written |
