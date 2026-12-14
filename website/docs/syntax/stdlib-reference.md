---
sidebar_label: Stdlib Reference
---

import StdlibFn from '@site/src/components/StdlibFn';

# Standard Library Reference

<!-- Generated from wvlet-stdlib/module/standard/*.wv. DO NOT EDIT.
     Regenerate with: ./sbt "engineJVM/Test/runMain wvlet.lang.engine.StdLibDocGenerator" -->

Complete listing of the functions defined in the Wvlet standard library, generated from
its sources and grouped by purpose. Call a function with dot syntax on a value of its
receiver type (`string.upper` is called as `name.upper`, `numeric.round(decimal: int)` as
`price.round(2)`). See [Standard Library Functions](stdlib.md) for a guided tour.

A function defined on several types shows its receiver as `T` and lists the types
(`T.abs: T` for T in int, long, ...). Example results are computed by running each example
on the [Wvlet engine](../engines/wvlet-engine.md); try them in the
[Playground](https://wvlet.org/wvlet/playground/). A function marked with engines is
specialized for those engines only; the others have a single dialect-neutral definition
that serves every supported engine (DuckDB, Trino, Hive, Snowflake, and BigQuery).

| Category | Functions |
|----------|-----------|
| [Text](#text) | 27 |
| [Pattern Matching](#pattern-matching) | 10 |
| [Numeric](#numeric) | 37 |
| [Date and Time](#date-time) | 39 |
| [Units](#units) | 34 |
| [Type Conversion](#conversion) | 10 |
| [Comparison and Null Handling](#comparison) | 7 |
| [Aggregate](#aggregate) | 23 |
| [Statistical Aggregate](#statistical-aggregate) | 15 |
| [Window](#window) | 15 |
| [Array](#array) | 24 |
| [Map](#map) | 5 |
| [JSON](#json) | 3 |
| [Hashing, Encoding, and IDs](#encoding) | 18 |

## Text {#text}

Functions of string values.

<StdlibFn>

`string.length: int`

Number of characters in the string

- `'San Francisco'.length` → `13`

</StdlibFn>

<StdlibFn>

`string.upper: string`

- `'tokyo'.upper` → `'TOKYO'`

</StdlibFn>

<StdlibFn>

`string.lower: string`

- `'Ada.Lovelace@Example.com'.lower` → `'ada.lovelace@example.com'`

</StdlibFn>

<StdlibFn>

`string.trim: string`

- `'  blue whale  '.trim` → `'blue whale'`

</StdlibFn>

<StdlibFn>

`string.ltrim: string`

- `'   42.50'.ltrim` → `'42.50'`

</StdlibFn>

<StdlibFn>

`string.rtrim: string`

- `'Dear Grace,  '.rtrim` → `'Dear Grace,'`

</StdlibFn>

<StdlibFn>

`string.reverse: string`

- `'stressed'.reverse` → `'desserts'`

</StdlibFn>

<StdlibFn>

`string.concat(other: string): string`

Concatenate the given string after this string

- `'sun'.concat('flower')` → `'sunflower'`

</StdlibFn>

<StdlibFn>

`string.replace(search: string, replacement: string): string`

Replace all occurrences of the search string with the replacement string

- `'a-b-c'.replace('-', '/')` → `'a/b/c'`

</StdlibFn>

<StdlibFn>

`string.lpad(length: int, pad: string): string`

Pad the string to the given length by prepending (lpad) or appending (rpad) the pad string

- `'42'.lpad(5, '0')` → `'00042'`

</StdlibFn>

<StdlibFn>

`string.rpad(length: int, pad: string): string`

- `'ab'.rpad(5, '.')` → `'ab...'`

</StdlibFn>

<StdlibFn>

`string.strpos(substr: string): int`

1-origin position of the first occurrence of the substring (0 if not found)

- `'ada@example.com'.strpos('@')` → `4`

</StdlibFn>

<StdlibFn>

`string.substring(start: int): string`<br/>`string.substring(start: int, length: int): string`

Substring from the 1-origin start position (to the end, or of the given length)

- `'ORD-20417'.substring(5)` → `'20417'`
- `'2024-03-15'.substring(6, 2)` → `'03'`

</StdlibFn>

<StdlibFn>

`string.translate(source: string, target: string): string`

Replace each character of `source` with the character at the same position in `target`; characters of `source` with no counterpart in `target` are removed

- `'2024-03-15'.translate('-', '/')` → `'2024/03/15'`

</StdlibFn>

<StdlibFn engines={"duckdb, trino, hive, snowflake, bigquery"}>

`string.contains(substr: string): boolean`

- `'dark chocolate cake'.contains('chocolate')` → `true`

</StdlibFn>

<StdlibFn engines={"duckdb, trino, hive, snowflake, bigquery"}>

`string.split(separator: string): array[string]`

Split the string by the separator into an array of strings

- `'a,b,c'.split(',')` → `['a', 'b', 'c']`

</StdlibFn>

<StdlibFn engines={"duckdb, trino, hive, snowflake, bigquery"}>

`string.octet_length: int`

Number of bytes in the UTF-8 encoding of the string

- `'é'.octet_length` → `2`

</StdlibFn>

<StdlibFn engines={"duckdb, trino, bigquery"}>

`string.normalize: string`

Unicode NFC normalization

- `'Café'.normalize.length` → `4`

</StdlibFn>

<StdlibFn engines={"duckdb, trino"}>

`string.hamming_distance(other: string): int`

Number of positions with different characters; the strings must have the same length

- `'karolin'.hamming_distance('kathrin')` → `3`

</StdlibFn>

<StdlibFn engines={"duckdb"}>

`string.jaro_winkler_similarity(other: string): double`

Jaro-Winkler similarity from 0 (different) to 1 (equal); case-sensitive

- `'martha'.jaro_winkler_similarity('marhta')` → `0.961111`

</StdlibFn>

<StdlibFn engines={"duckdb, trino, hive, snowflake, bigquery"}>

`string.levenshtein(other: string): int`

Edit distance between two strings

- `'kitten'.levenshtein('sitting')` → `3`

</StdlibFn>

<StdlibFn engines={"duckdb, trino, hive, bigquery"}>

`string.format(a: any): string`<br/>`string.format(a: any, b: any): string`<br/>`string.format(a: any, b: any, c: any): string`<br/>`string.format(a: any, b: any, c: any, d: any): string`<br/>`string.format(a: any, b: any, c: any, d: any, e: any): string`

printf-style formatting with this string as the format. Each specifier takes the next argument: %s text, %d an int or long, %f a double or decimal; %% is a literal %. Use %-10s or %10s to pad, %05d to zero-pad, %+d for a sign, and %.2f for decimal places. Rounding of %f differs slightly by engine, and other specifiers are engine-specific. A NULL argument gives NULL. Up to 5 arguments

- `'Hello, %s!'.format('Ada')` → `'Hello, Ada!'`
- `'%05d'.format(42)` → `'00042'`
- `'%.2f'.format(3.14159)` → `'3.14'`
- `'%s=%d'.format('x', 3)` → `'x=3'`
- `'%05d %.2f'.format(42, 3.14159)` → `'00042 3.14'`
- `'%s, %s, %s'.format('Kyoto', 'Osaka', 'Nara')` → `'Kyoto, Osaka, Nara'`
- `'%s ordered %d x %s at $%.2f'.format('Ada', 3, 'tea', 4.5)` → `'Ada ordered 3 x tea at $4.50'`
- `'%d-%02d-%02d %02d:%02d'.format(2024, 3, 15, 9, 5)` → `'2024-03-15 09:05'`

</StdlibFn>

## Pattern Matching {#pattern-matching}

Match strings against `like` patterns, prefixes, and regular expressions.

<StdlibFn>

`string.like(pattern: string): boolean`

- `'report-2024.csv'.like('report-%.csv')` → `true`

</StdlibFn>

<StdlibFn>

`string.regexp_extract(pattern: string): string`<br/>`string.regexp_extract(pattern: string, group_index: int): string`

Extract the first substring matching the regular expression (the whole match, or the given capture group). NULL when the pattern does not match; an empty match is ''

- `from [['order-123']] as t(s) select s.regexp_extract('[0-9]+')` → `'123'`
- `from [['key=value']] as t(s) select s.regexp_extract('([a-z]+)=([a-z]+)', 2)` → `'value'`

</StdlibFn>

<StdlibFn>

`string.starts_with(prefix: string): boolean`

- `'https://example.com'.starts_with('https://')` → `true`

</StdlibFn>

<StdlibFn engines={"duckdb, trino, hive, snowflake, bigquery"}>

`string.regexp_like(pattern: string): boolean`

Snowflake's REGEXP_LIKE matches the entire string, so use REGEXP_INSTR for the partial-match semantics of the other engines

- `'abc123'.regexp_like('^[a-z]+[0-9]+$')` → `true`

</StdlibFn>

<StdlibFn engines={"duckdb, trino, hive, snowflake, bigquery"}>

`string.regexp_replace(pattern: string, replacement: string): string`

Replace every substring matching the regular expression with the replacement

- `'a1b22c333'.regexp_replace('[0-9]+', '#')` → `'a#b#c#'`

</StdlibFn>

<StdlibFn engines={"duckdb, trino, hive, snowflake, bigquery"}>

`string.ends_with(suffix: string): boolean`

- `'holiday.jpg'.ends_with('.jpg')` → `true`

</StdlibFn>

<StdlibFn engines={"duckdb, trino, snowflake"}>

`string.regexp_extract_all(pattern: string): array[string]`<br/>`string.regexp_extract_all(pattern: string, group_index: int): array[string]`

All matches of the regular expression (the whole match, or the given capture group)

- `'a1b22c333'.regexp_extract_all('[0-9]+')` → `['1', '22', '333']`
- `'a=1, b=2'.regexp_extract_all('([a-z])=([0-9])', 1)` → `['a', 'b']`

</StdlibFn>

<StdlibFn engines={"duckdb, trino"}>

`string.regexp_split(pattern: string): array[string]`

Split the string around matches of the regular expression, keeping empty strings

- `'a1b22c'.regexp_split('[0-9]+')` → `['a', 'b', 'c']`

</StdlibFn>

## Numeric {#numeric}

Arithmetic, rounding, and math functions of numeric values (int, long, float, double, decimal).

<StdlibFn>

`numeric.round(decimal: int): double`

Round to the given number of decimal places

- `3.14159.round(2)` → `3.14`

</StdlibFn>

<StdlibFn>

`numeric.sqrt: double`

- `16.sqrt` → `4.0`

</StdlibFn>

<StdlibFn>

`numeric.cbrt: double`

- `27.cbrt` → `3.0`

</StdlibFn>

<StdlibFn>

`numeric.exp: double`

- `1.exp` → `2.718282`

</StdlibFn>

<StdlibFn>

`numeric.ln: double`

- `1.ln` → `0.0`

</StdlibFn>

<StdlibFn>

`numeric.log10: double`

- `1000.log10` → `3.0`

</StdlibFn>

<StdlibFn>

`numeric.log2: double`

- `8.log2` → `3.0`

</StdlibFn>

<StdlibFn>

`numeric.power(exponent: double): double`

- `2.power(10)` → `1024.0`

</StdlibFn>

<StdlibFn>

`numeric.sign: int`

- `(-5).sign` → `-1`

</StdlibFn>

<StdlibFn>

`numeric.sinh: double`

Hyperbolic sine, cosine, and tangent

- `1.0.sinh` → `1.175201`

</StdlibFn>

<StdlibFn>

`numeric.cosh: double`

- `1.0.cosh` → `1.543081`

</StdlibFn>

<StdlibFn>

`numeric.tanh: double`

- `1.0.tanh` → `0.761594`

</StdlibFn>

<StdlibFn>

`numeric.asinh: double`

Inverse hyperbolic sine, cosine (NaN below 1), and tangent (NaN outside -1..1, infinite at -1 and 1)

- `1.0.asinh` → `0.881374`

</StdlibFn>

<StdlibFn engines={"duckdb, trino, snowflake, bigquery"}>

`numeric.acosh: double`

- `2.0.acosh` → `1.316958`

</StdlibFn>

<StdlibFn engines={"duckdb, trino, snowflake, bigquery"}>

`numeric.atanh: double`

- `0.5.atanh` → `0.549306`

</StdlibFn>

<StdlibFn>

`numeric.cot: double`

Cotangent (1 / tan)

- `1.0.cot` → `0.642093`

</StdlibFn>

<StdlibFn engines={"duckdb, hive"}>

`numeric.round_half_even: double`<br/>`numeric.round_half_even(decimal: int): double`

Round to an integer, or to the given number of decimal places, rounding ties to the even neighbor (banker's rounding)

- `2.5.round_half_even` → `2`
- `2.345.round_half_even(2)` → `2.34`

</StdlibFn>

<StdlibFn types={"int, long, float, real, double, decimal"}>

`T.abs: T`

- `from [[-5]] as t(x) select x.abs` → `5`
- `(-3.5).abs` → `3.5`

</StdlibFn>

<StdlibFn types={"int, long, float, real, double, decimal"}>

`T.ceil: T`

- `3.2.ceil` → `4`

</StdlibFn>

<StdlibFn types={"int, long, float, real, double, decimal"}>

`T.floor: T`

- `3.8.floor` → `3`

</StdlibFn>

<StdlibFn types={"int, long, decimal"}>

`T.mod(divisor: T): T`

- `17.mod(5)` → `2`
- `10.5.mod(3)` → `1.5`

</StdlibFn>

<StdlibFn engines={"int: duckdb; long: duckdb"}>

`int.gcd(other: long): long`

Greatest common divisor and least common multiple (non-negative; 0 when both are 0)

- `12.gcd(18)` → `6`

</StdlibFn>

<StdlibFn engines={"int: duckdb; long: duckdb"}>

`int.lcm(other: long): long`

- `4.lcm(6)` → `12`

</StdlibFn>

<StdlibFn engines={"int: duckdb; long: duckdb"}>

`int.factorial: long`

n! for n in 0..20 (an error for negative n or when the result exceeds a long)

- `5.factorial` → `120`

</StdlibFn>

<StdlibFn engines={"float: duckdb, trino, bigquery; double: duckdb, trino, bigquery"} types={"float, double"}>

`T.is_nan: boolean`

- `0.0.to_double.is_nan` → `false`

</StdlibFn>

<StdlibFn engines={"float: duckdb, trino, bigquery; double: duckdb, trino, bigquery"} types={"float, double"}>

`T.is_finite: boolean`

- `1.0.to_double.is_finite` → `true`

</StdlibFn>

<StdlibFn engines={"float: duckdb, trino, bigquery; double: duckdb, trino, bigquery"} types={"float, double"}>

`T.is_infinite: boolean`

- `1.0.to_double.is_infinite` → `false`

</StdlibFn>

<StdlibFn>

`double.degrees: double`

- `3.141592653589793.to_double.degrees` → `180.0`

</StdlibFn>

<StdlibFn>

`double.radians: double`

- `180.0.to_double.radians` → `3.141593`

</StdlibFn>

<StdlibFn>

`double.sin: double`

- `0.0.to_double.sin` → `0.0`

</StdlibFn>

<StdlibFn>

`double.cos: double`

- `0.0.to_double.cos` → `1.0`

</StdlibFn>

<StdlibFn>

`double.tan: double`

- `0.0.to_double.tan` → `0.0`

</StdlibFn>

<StdlibFn>

`double.asin: double`

- `1.0.to_double.asin` → `1.570796`

</StdlibFn>

<StdlibFn>

`double.acos: double`

- `1.0.to_double.acos` → `0.0`

</StdlibFn>

<StdlibFn>

`double.atan: double`

- `1.0.to_double.atan` → `0.785398`

</StdlibFn>

<StdlibFn engines={"double: duckdb, trino, hive, snowflake, bigquery; decimal: duckdb, trino, hive, snowflake, bigquery"} types={"double, decimal"}>

`T.truncate: T`

Drop the fractional part of this value

- `(-3.7).truncate` → `-3`

</StdlibFn>

## Date and Time {#date-time}

Extract parts of dates and timestamps, shift and truncate them, and format them as text.

<StdlibFn engines={"numeric: duckdb, trino, snowflake, bigquery; int: duckdb, trino, hive, snowflake, bigquery; long: duckdb, trino, hive, snowflake, bigquery"} types={"numeric, int, long"}>

`T.from_unixtime: timestamp`

Interpret this value as unix epoch seconds (in UTC), keeping the fraction to the microsecond (to the millisecond on Trino, whose from_unixtime(double) is a timestamp(3))

- `1710498645.from_unixtime` → `2024-03-15 10:30:45`

</StdlibFn>

<StdlibFn engines={"td_trino"}>

`long.within(duration: string): boolean`

</StdlibFn>

<StdlibFn engines={"td_trino, td_hive"}>

`long.td_time_string(format: string): string`

</StdlibFn>

<StdlibFn engines={"td_hive"}>

`long.td_interval(duration: string): boolean`

</StdlibFn>

<StdlibFn engines={"duckdb, trino, bigquery"}>

`string.try_to_timestamp(format: string): timestamp`

- `'2024/03/15'.try_to_timestamp('%Y/%m/%d')` → `2024-03-15 00:00:00`

</StdlibFn>

<StdlibFn types={"date, timestamp"}>

`T.extract(field: string): int`

- `'2024-03-15'.to_date.extract('dow')` → `5`
- `'2024-03-15 10:30:45'.to_timestamp.extract('hour')` → `10`

</StdlibFn>

<StdlibFn types={"date, timestamp"}>

`T.year: int`

- `'2024-03-15'.to_date.year` → `2024`
- `'2024-03-15 10:30:45'.to_timestamp.year` → `2024`

</StdlibFn>

<StdlibFn types={"date, timestamp"}>

`T.month: int`

- `'2024-03-15'.to_date.month` → `3`

</StdlibFn>

<StdlibFn types={"date, timestamp"}>

`T.day: int`

- `'2024-03-15'.to_date.day` → `15`

</StdlibFn>

<StdlibFn types={"date, timestamp"}>

`T.quarter: int`

- `'2024-03-15'.to_date.quarter` → `1`

</StdlibFn>

<StdlibFn types={"date, timestamp"}>

`T.week: int`

- `'2024-03-15'.to_date.week` → `11`

</StdlibFn>

<StdlibFn types={"date, timestamp"}>

`T.truncate_to(unit: string): T`

Truncate to the given unit ('year', 'quarter', 'month', 'week', 'day')

- `'2024-03-15'.to_date.truncate_to('month')` → `2024-03-01`
- `'2024-03-15 10:30:45'.to_timestamp.truncate_to('hour')` → `2024-03-15 10:00:00`

</StdlibFn>

<StdlibFn types={"date, timestamp"}>

`T.diff_days(other: T): long`

Difference between this and the other date, in the given unit

- `'2024-03-15'.to_date.diff_days('2024-03-25'.to_date)` → `10`
- `'2024-03-15 10:00:00'.to_timestamp.diff_days('2024-03-18 09:00:00'.to_timestamp)` → `3`

</StdlibFn>

<StdlibFn>

`date.diff_months(other: date): long`

- `'2024-03-15'.to_date.diff_months('2024-06-15'.to_date)` → `3`

</StdlibFn>

<StdlibFn>

`date.diff_years(other: date): long`

- `'2020-03-15'.to_date.diff_years('2024-03-15'.to_date)` → `4`

</StdlibFn>

<StdlibFn engines={"date: duckdb, trino, hive, snowflake, bigquery; timestamp: duckdb, trino, hive, snowflake, bigquery"} types={"date, timestamp"}>

`T.day_of_week: int`

ISO day of week (1 = Monday, 7 = Sunday) and day of year

- `'2024-03-15'.to_date.day_of_week` → `5`

</StdlibFn>

<StdlibFn engines={"date: duckdb, trino, hive, snowflake, bigquery; timestamp: duckdb, trino, hive, snowflake, bigquery"} types={"date, timestamp"}>

`T.day_of_year: int`

- `'2024-03-15'.to_date.day_of_year` → `75`

</StdlibFn>

<StdlibFn engines={"date: duckdb, trino, hive, snowflake, bigquery; timestamp: duckdb, trino, hive, snowflake, bigquery"} types={"date, timestamp"}>

`T.add_days(n: int): T`

- `'2024-03-15'.to_date.add_days(20)` → `2024-04-04`
- `'2024-03-15 10:30:45'.to_timestamp.add_days(1)` → `2024-03-16 10:30:45`

</StdlibFn>

<StdlibFn engines={"date: duckdb, trino, hive, snowflake, bigquery; timestamp: duckdb, trino, snowflake"} types={"date, timestamp"}>

`T.add_months(n: int): T`

- `'2024-01-31'.to_date.add_months(1)` → `2024-02-29`
- `'2024-03-15 10:30:45'.to_timestamp.add_months(1)` → `2024-04-15 10:30:45`

</StdlibFn>

<StdlibFn engines={"date: duckdb, trino, hive, snowflake, bigquery; timestamp: duckdb, trino, snowflake"} types={"date, timestamp"}>

`T.add_years(n: int): T`

- `'2024-02-29'.to_date.add_years(1)` → `2025-02-28`
- `'2024-03-15 10:30:45'.to_timestamp.add_years(1)` → `2025-03-15 10:30:45`

</StdlibFn>

<StdlibFn engines={"date: duckdb, trino, hive, snowflake, bigquery; timestamp: duckdb, trino, hive, snowflake, bigquery"} types={"date, timestamp"}>

`T.format(pattern: string): string`

Format the date with a strftime-style pattern (e.g. '%Y-%m-%d')

- `'2024-03-15'.to_date.format('%Y/%m/%d')` → `'2024/03/15'`
- `'2024-03-15 10:30:45'.to_timestamp.format('%Y-%m-%d %H:%M')` → `'2024-03-15 10:30'`

</StdlibFn>

<StdlibFn engines={"duckdb, trino, hive, snowflake, bigquery"}>

`date.last_day: date`

The last day of the month of this date

- `'2024-02-10'.to_date.last_day` → `2024-02-29`

</StdlibFn>

<StdlibFn engines={"date: duckdb, trino, hive, bigquery; timestamp: duckdb, trino, hive, bigquery"} types={"date, timestamp"}>

`T.day_name: string`

Full English day and month names ('Monday', 'January')

- `'2024-03-15'.to_date.day_name` → `'Friday'`
- `'2024-03-15 10:30:45'.to_timestamp.day_name` → `'Friday'`

</StdlibFn>

<StdlibFn engines={"date: duckdb, trino, hive, bigquery; timestamp: duckdb, trino, hive, bigquery"} types={"date, timestamp"}>

`T.month_name: string`

- `'2024-03-15'.to_date.month_name` → `'March'`

</StdlibFn>

<StdlibFn engines={"date: duckdb, trino, snowflake, bigquery; timestamp: duckdb, trino, snowflake, bigquery"} types={"date, timestamp"}>

`T.iso_year: int`

ISO-8601 week-numbering year: the year of the Thursday of this date's ISO week

- `'2024-12-30'.to_date.iso_year` → `2025`

</StdlibFn>

<StdlibFn>

`timestamp.hour: int`

- `'2024-03-15 10:30:45'.to_timestamp.hour` → `10`

</StdlibFn>

<StdlibFn>

`timestamp.minute: int`

- `'2024-03-15 10:30:45'.to_timestamp.minute` → `30`

</StdlibFn>

<StdlibFn>

`timestamp.second: int`

- `'2024-03-15 10:30:45'.to_timestamp.second` → `45`

</StdlibFn>

<StdlibFn>

`timestamp.diff_seconds(other: timestamp): long`

Difference between this and the other timestamp, in the given unit

- `'2024-03-15 10:30:00'.to_timestamp.diff_seconds('2024-03-15 10:31:30'.to_timestamp)` → `90`

</StdlibFn>

<StdlibFn>

`timestamp.diff_minutes(other: timestamp): long`

- `'2024-03-15 10:30:00'.to_timestamp.diff_minutes('2024-03-15 12:00:00'.to_timestamp)` → `90`

</StdlibFn>

<StdlibFn>

`timestamp.diff_hours(other: timestamp): long`

- `'2024-03-15 10:30:45'.to_timestamp.diff_hours('2024-03-15 13:30:45'.to_timestamp)` → `3`

</StdlibFn>

<StdlibFn engines={"duckdb, trino, hive, snowflake, bigquery"}>

`timestamp.add_seconds(n: int): timestamp`

Timestamp arithmetic via unix epoch seconds (Hive has no timestamp interval functions)

- `'2024-03-15 10:30:45'.to_timestamp.add_seconds(30)` → `2024-03-15 10:31:15`

</StdlibFn>

<StdlibFn engines={"duckdb, trino, hive, snowflake, bigquery"}>

`timestamp.add_minutes(n: int): timestamp`

- `'2024-03-15 10:30:45'.to_timestamp.add_minutes(45)` → `2024-03-15 11:15:45`

</StdlibFn>

<StdlibFn engines={"duckdb, trino, hive, snowflake, bigquery"}>

`timestamp.add_hours(n: int): timestamp`

- `'2024-03-15 10:30:45'.to_timestamp.add_hours(3)` → `2024-03-15 13:30:45`

</StdlibFn>

<StdlibFn engines={"duckdb, trino, hive, snowflake, bigquery"}>

`timestamp.to_unixtime: long`

Unix epoch seconds of this timestamp, floored to a whole second

- `'2024-03-15 10:30:45'.to_timestamp.to_unixtime` → `1710498645`

</StdlibFn>

<StdlibFn engines={"duckdb, trino, hive, snowflake, bigquery"}>

`timestamp.to_time_zone(zone: string): timestamp`

This UTC wall-clock time as wall-clock time in the zone (e.g. 'Asia/Tokyo'), and the inverse

- `'2024-03-15 10:00:00'.to_timestamp.to_time_zone('Asia/Tokyo')` → `2024-03-15 19:00:00`

</StdlibFn>

<StdlibFn engines={"duckdb, trino, hive, snowflake, bigquery"}>

`timestamp.from_time_zone(zone: string): timestamp`

- `'2024-03-15 19:00:00'.to_timestamp.from_time_zone('Asia/Tokyo')` → `2024-03-15 10:00:00`

</StdlibFn>

<StdlibFn engines={"duckdb, trino, snowflake, bigquery"}>

`current_date: date`

current_date / current_timestamp: today's date and the current time, in UTC (stdlib timestamps are UTC wall-clock times). Written without parentheses

</StdlibFn>

<StdlibFn engines={"duckdb, trino, snowflake, bigquery"}>

`current_timestamp: timestamp`

</StdlibFn>

## Units {#units}

Data sizes, elapsed times, and counts: give a number a unit, show it as readable text, convert it, and read it from text.

<StdlibFn>

`numeric.bytes: data_size`

Read this number as a data size in the given unit (of 1024s)

- `1073741824.bytes.pretty` → `'1GB'`

</StdlibFn>

<StdlibFn>

`numeric.kilobytes: data_size`

</StdlibFn>

<StdlibFn>

`numeric.megabytes: data_size`

</StdlibFn>

<StdlibFn>

`numeric.gigabytes: data_size`

</StdlibFn>

<StdlibFn>

`numeric.terabytes: data_size`

</StdlibFn>

<StdlibFn>

`numeric.petabytes: data_size`

</StdlibFn>

<StdlibFn>

`numeric.nanos: duration`

Read this number as an elapsed time in the given unit

</StdlibFn>

<StdlibFn>

`numeric.micros: duration`

</StdlibFn>

<StdlibFn>

`numeric.millis: duration`

</StdlibFn>

<StdlibFn>

`numeric.seconds: duration`

- `5400.seconds.pretty` → `'1.50h'`

</StdlibFn>

<StdlibFn>

`numeric.minutes: duration`

</StdlibFn>

<StdlibFn>

`numeric.hours: duration`

</StdlibFn>

<StdlibFn>

`numeric.days: duration`

</StdlibFn>

<StdlibFn engines={"duckdb, trino"}>

`numeric.pretty_count: string`

Human-readable text of a count in thousands (K), millions (M), billions (B), trillions (T), or quadrillions (Q), with two decimals unless the value is whole

- `1500000.pretty_count` → `'1.50M'`

</StdlibFn>

<StdlibFn engines={"duckdb, trino"}>

`string.to_data_size: data_size`

Read text such as 2.5GB or 10 kB as a data size, and text without a unit as bytes. Units are case-sensitive. Other text is an error, and NULL in the try_ form

- `'2.5GB'.to_data_size.to_megabytes` → `2560.0`

</StdlibFn>

<StdlibFn engines={"duckdb, trino"}>

`string.try_to_data_size: data_size`

- `'5 apples'.try_to_data_size` → `null`

</StdlibFn>

<StdlibFn engines={"duckdb, trino"}>

`string.to_duration: duration`

Read text such as 2.5h or 10 ms as an elapsed time; the unit is required. Other text is an error, and NULL in the try_ form

- `'1.5h'.to_duration.to_minutes` → `90.0`

</StdlibFn>

<StdlibFn engines={"duckdb, trino"}>

`string.try_to_duration: duration`

- `'5 apples'.try_to_duration` → `null`

</StdlibFn>

<StdlibFn engines={"duckdb, trino"}>

`string.to_count: long`

Read text such as 1.5M or 1,234 as a number, rounding to an integer. Other text is an error, and NULL in the try_ form

- `'1.5M'.to_count` → `1500000`

</StdlibFn>

<StdlibFn engines={"duckdb, trino"}>

`string.try_to_count: long`

- `'5 apples'.try_to_count` → `null`

</StdlibFn>

<StdlibFn>

`data_size.to_bytes: long`

Convert this size to a number of bytes (dropping a fraction) or of a larger unit of 1024s

- `'2.5GB'.to_data_size.to_bytes` → `2684354560`

</StdlibFn>

<StdlibFn>

`data_size.to_kilobytes: double`

</StdlibFn>

<StdlibFn>

`data_size.to_megabytes: double`

</StdlibFn>

<StdlibFn>

`data_size.to_gigabytes: double`

- `2560.megabytes.to_gigabytes` → `2.5`

</StdlibFn>

<StdlibFn>

`data_size.to_terabytes: double`

</StdlibFn>

<StdlibFn>

`data_size.to_petabytes: double`

</StdlibFn>

<StdlibFn>

`duration.to_nanos: double`

Convert this elapsed time to a number of the given unit

</StdlibFn>

<StdlibFn>

`duration.to_micros: double`

</StdlibFn>

<StdlibFn>

`duration.to_millis: double`

- `1.5.seconds.to_millis` → `1500.0`

</StdlibFn>

<StdlibFn>

`duration.to_seconds: double`

</StdlibFn>

<StdlibFn>

`duration.to_minutes: double`

- `'2.5h'.to_duration.to_minutes` → `150.0`

</StdlibFn>

<StdlibFn>

`duration.to_hours: double`

</StdlibFn>

<StdlibFn>

`duration.to_days: double`

</StdlibFn>

<StdlibFn engines={"data_size: duckdb, trino; duration: duckdb, trino"} types={"data_size, duration"}>

`T.pretty: string`

Human-readable text in the largest unit that fits (B, kB, MB, GB, TB, PB; 1kB is 1024 bytes), with two decimals unless the value is whole

- `1536000.bytes.pretty` → `'1.46MB'`
- `1500.millis.pretty` → `'1.50s'`

</StdlibFn>

## Type Conversion {#conversion}

Cast a value to another type.

<StdlibFn engines={"timestamp: duckdb, trino, hive, snowflake, bigquery"} types={"any, int, long, float, real, double, decimal, boolean, timestamp, null"}>

`T.to_string: string`

Hive rejects `varchar` without a length in casts; its string type is `string`

- `42.to_string` → `'42'`
- `3.5.to_string` → `'3.5'`
- `true.to_string` → `'true'`
- `'2024-03-15 10:30:45'.to_timestamp.to_string` → `'2024-03-15 10:30:45'`

</StdlibFn>

<StdlibFn>

`any.to_int: int`

Truncate toward zero (2.5 -> 2, -2.5 -> -2); use round to round

- `'42'.to_int` → `42`
- `3.7.to_int` → `3`
- `true.to_int` → `1`

</StdlibFn>

<StdlibFn>

`any.to_long: long`

Truncate toward zero (2.5 -> 2, -2.5 -> -2); use round to round

- `'42'.to_long` → `42`

</StdlibFn>

<StdlibFn>

`any.to_float: float`

- `'1.5'.to_float` → `1.5`

</StdlibFn>

<StdlibFn>

`any.to_double: double`

- `42.to_double` → `42.0`
- `'3.14'.to_double` → `3.14`

</StdlibFn>

<StdlibFn types={"any, int, long, float, real, double, decimal, string, null"}>

`T.to_boolean: boolean`

Non-zero is true, NaN included

- `'true'.to_boolean` → `true`

</StdlibFn>

<StdlibFn types={"any, string, timestamp, null"}>

`T.to_date: date`

Cast to the SQL date type

- `'2024-03-15'.to_date` → `2024-03-15`
- `'2024-03-15 10:30:45'.to_timestamp.to_date` → `2024-03-15`

</StdlibFn>

<StdlibFn types={"any, string, null"}>

`T.to_timestamp: timestamp`

Cast to the SQL timestamp type

- `'2024-03-15 10:30:00'.to_timestamp` → `2024-03-15 10:30:00`

</StdlibFn>

<StdlibFn>

`any.type_of: string`

Name of the runtime type of this value

- `'2024-03-15'.type_of` → `'string'`

</StdlibFn>

<StdlibFn engines={"duckdb, trino, bigquery"}>

`string.to_timestamp(format: string): timestamp`

Parse the string as a timestamp with strftime codes (e.g. '%Y-%m-%d %H:%M:%S'); the whole string must match. try_to_timestamp returns NULL where to_timestamp fails

- `'2024/03/15 10:30'.to_timestamp('%Y/%m/%d %H:%M')` → `2024-03-15 10:30:00`

</StdlibFn>

## Comparison and Null Handling {#comparison}

Range and set membership tests, and functions that handle null values.

<StdlibFn>

`any.is_null: boolean`

True if this value is null

- `from [[1], [null]] as t(x) select x.is_null` → `false, true`

</StdlibFn>

<StdlibFn>

`any.is_not_null: boolean`

- `from [[1], [null]] as t(x) select x.is_not_null` → `true, false`

</StdlibFn>

<StdlibFn types={"any, int, long, float, real, double, decimal, boolean, string, date, timestamp"}>

`T.or_else(other: T): T`

Return the other value if this value is null

- `from [[1], [null]] as t(x) select x.or_else(0)` → `1, 0`
- `from [['a'], [null]] as t(s) select s.or_else('-')` → `'a', '-'`

</StdlibFn>

<StdlibFn>

`any.null_if(v: any): any`

Return null if this value equals the given value

- `from [[0], [5]] as t(x) select x.null_if(0)` → `null, 5`

</StdlibFn>

<StdlibFn types={"numeric, string"}>

`T.in(v: any*): boolean`

- `2.in(1, 2, 3)` → `true`
- `'b'.in('a', 'b', 'c')` → `true`

</StdlibFn>

<StdlibFn>

`numeric.not_in(v: any*): boolean`

- `5.not_in(1, 2, 3)` → `true`
- `'d'.not_in('a', 'b', 'c')` → `true`

</StdlibFn>

<StdlibFn types={"int, long, float, real, double, decimal, date, timestamp"}>

`T.between(l: T, r: T): boolean`

- `5.between(1, 10)` → `true`
- `'2024-03-15'.to_date.between('2024-01-01'.to_date, '2024-12-31'.to_date)` → `true`

</StdlibFn>

## Aggregate {#aggregate}

Aggregate the values of a column after `group by`, or of the whole table with `agg`.

<StdlibFn>

`array.count: int`

The values that are not NULL. `_.count` counts rows

- `from [[1], [2], [null]] as t(x) agg x.count` → `2`

</StdlibFn>

<StdlibFn>

`array.count_distinct: int`

- `from [[1], [2], [2]] as t(x) agg x.count_distinct` → `2`

</StdlibFn>

<StdlibFn>

`array.count_if(cond: boolean): int`

- `from [[1], [2], [3]] as t(x) agg x.count_if(x > 1)` → `2`

</StdlibFn>

<StdlibFn engines={"trino, duckdb, snowflake, bigquery"}>

`array.count_approx_distinct: int`

Fast and memory-efficient approximate counting of distinct elements

- `from [[1], [2], [2]] as t(x) agg x.count_approx_distinct` → `2`

</StdlibFn>

<StdlibFn>

`array.arbitrary: A`

- `from [[7], [7]] as t(x) agg x.arbitrary` → `7`

</StdlibFn>

<StdlibFn>

`array.any: A`

- `from [[7], [7]] as t(x) agg x.any` → `7`

</StdlibFn>

<StdlibFn>

`array.min: A`

- `from [[3], [1], [2]] as t(x) agg x.min` → `1`

</StdlibFn>

<StdlibFn>

`array.max: A`

- `from [[3], [1], [2]] as t(x) agg x.max` → `3`

</StdlibFn>

<StdlibFn>

`array.min_by(expr: sql): A`

- `from [['a', 3], ['b', 1]] as t(name, score) agg name.min_by(score)` → `'b'`

</StdlibFn>

<StdlibFn>

`array.max_by(expr: sql): A`

- `from [['a', 3], ['b', 1]] as t(name, score) agg name.max_by(score)` → `'a'`

</StdlibFn>

<StdlibFn engines={"duckdb, trino"}>

`array.map_agg(value: sql): map[A,any]`

Map each grouped key (this column) to the value of the same row, e.g. key.map_agg(value). Rows with a NULL key are skipped; NULL values are kept; a group with no key gives NULL. Keys must be unique: a duplicate is an error on DuckDB and the engine, while Trino keeps one value. Use a column as the key: DuckDB's variant repeats the key expression

- `from [['a', 1], ['b', 2]] as t(k, v) agg k.map_agg(v)` → `{'a': 1, 'b': 2}`

</StdlibFn>

<StdlibFn>

`array.to_array: array[A]`

Collect the values in ascending order of the given key, e.g. item.to_array(ts). Rows with equal keys may come in any order

- `from [['a', 1], ['a', 2], ['b', 3]] as t(g, x) group by g agg x.to_array order by g` → `('a', [1, 2]), ('b', [3])`

</StdlibFn>

<StdlibFn engines={"duckdb, trino, snowflake, bigquery"}>

`array.to_array(order_by: sql): array[A]`

Collect the values in ascending order of the given key, e.g. item.to_array(ts). Rows with equal keys may come in any order

- `from [['b', 2], ['a', 1]] as t(s, k) agg s.to_array(k)` → `['a', 'b']`

</StdlibFn>

<StdlibFn>

`array.bool_and: boolean`

Aggregate boolean values of a grouped column

- `from [[true], [false]] as t(b) agg b.bool_and` → `false`

</StdlibFn>

<StdlibFn>

`array.bool_or: boolean`

- `from [[true], [false]] as t(b) agg b.bool_or` → `true`

</StdlibFn>

<StdlibFn engines={"duckdb, trino, hive, snowflake, bigquery"}>

`array.string_agg(separator: string): string`

Concatenate grouped string values with the separator

- `from [['a'], ['b']] as t(s) agg s.string_agg(',')` → `'a,b'`

</StdlibFn>

<StdlibFn>

`array.sum: A`

- `from [[1], [2], [3]] as t(x) agg x.sum` → `6`

</StdlibFn>

<StdlibFn>

`array.avg: A`

- `from [[1], [2], [3], [4]] as t(x) agg x.avg` → `2.5`

</StdlibFn>

<StdlibFn>

`array.median: A`

- `from [[1], [2], [10]] as t(x) agg x.median` → `2.0`

</StdlibFn>

<StdlibFn engines={"duckdb, trino, snowflake, bigquery"}>

`array.bit_and: A`

Bitwise AND / OR / XOR of the integer values

- `from [[12], [10]] as t(x) agg x.bit_and` → `8`

</StdlibFn>

<StdlibFn engines={"duckdb, trino, snowflake, bigquery"}>

`array.bit_or: A`

- `from [[12], [10]] as t(x) agg x.bit_or` → `14`

</StdlibFn>

<StdlibFn engines={"duckdb, trino, snowflake, bigquery"}>

`array.bit_xor: A`

- `from [[12], [10]] as t(x) agg x.bit_xor` → `6`

</StdlibFn>

<StdlibFn engines={"trino, duckdb, hive, snowflake, bigquery"}>

`array.approx_quantile(pos: double): A`

- `from [[1], [2], [3], [4], [5]] as t(x) agg x.approx_quantile(0.5)` → `3`

</StdlibFn>

## Statistical Aggregate {#statistical-aggregate}

Variance, correlation, and regression of a column's values, used like other aggregates.

<StdlibFn>

`array.variance: A`

- `from [[1], [2], [3], [4]] as t(x) agg x.variance` → `1.666667`

</StdlibFn>

<StdlibFn>

`array.stddev: A`

- `from [[1], [2], [3], [4]] as t(x) agg x.stddev` → `1.290994`

</StdlibFn>

<StdlibFn>

`array.stddev_pop: A`

- `from [[1], [2], [3], [4]] as t(x) agg x.stddev_pop` → `1.118034`

</StdlibFn>

<StdlibFn>

`array.stddev_samp: A`

- `from [[1], [2], [3], [4]] as t(x) agg x.stddev_samp` → `1.290994`

</StdlibFn>

<StdlibFn>

`array.var_pop: A`

- `from [[1], [2], [3], [4]] as t(x) agg x.var_pop` → `1.25`

</StdlibFn>

<StdlibFn>

`array.var_samp: A`

- `from [[1], [2], [3], [4]] as t(x) agg x.var_samp` → `1.666667`

</StdlibFn>

<StdlibFn>

`array.corr(x: sql): double`

Correlation and covariance of (this, x) pairs, skipping pairs with a NULL

- `from [[1, 2], [2, 4], [3, 7]] as t(x, y) agg y.corr(x)` → `0.993399`

</StdlibFn>

<StdlibFn>

`array.covar_pop(x: sql): double`

- `from [[1, 2], [2, 4], [3, 7]] as t(x, y) agg y.covar_pop(x)` → `1.666667`

</StdlibFn>

<StdlibFn>

`array.covar_samp(x: sql): double`

- `from [[1, 2], [2, 4], [3, 7]] as t(x, y) agg y.covar_samp(x)` → `2.5`

</StdlibFn>

<StdlibFn engines={"duckdb, trino, hive, snowflake"}>

`array.regr_slope(x: sql): double`

Least-squares line of this (dependent) over x (independent), skipping pairs with a NULL

- `from [[1, 2], [2, 4], [3, 6]] as t(x, y) agg y.regr_slope(x)` → `2.0`

</StdlibFn>

<StdlibFn engines={"duckdb, trino, hive, snowflake"}>

`array.regr_intercept(x: sql): double`

- `from [[1, 3], [2, 5], [3, 7]] as t(x, y) agg y.regr_intercept(x)` → `1.0`

</StdlibFn>

<StdlibFn engines={"duckdb, hive, snowflake"}>

`array.regr_r2(x: sql): double`

Coefficient of determination of the line, and the number of non-NULL pairs

- `from [[1, 2], [2, 4], [3, 7]] as t(x, y) agg y.regr_r2(x)` → `0.986842`

</StdlibFn>

<StdlibFn engines={"duckdb, hive, snowflake"}>

`array.regr_count(x: sql): long`

- `from [[1, 2], [2, null], [3, 7]] as t(x, y) agg y.regr_count(x)` → `2`

</StdlibFn>

<StdlibFn engines={"duckdb, trino, snowflake"}>

`array.kurtosis: double`

Sample excess kurtosis (NULL for fewer than 4 values) and sample skewness (fewer than 3)

- `from [[1], [2], [3], [10]] as t(x) agg x.kurtosis` → `3.228`

</StdlibFn>

<StdlibFn engines={"duckdb, trino, snowflake"}>

`array.skewness: double`

Trino's skewness is the population form: apply the sample correction

- `from [[1], [2], [3], [10]] as t(x) agg x.skewness` → `1.763633`

</StdlibFn>

## Window {#window}

Ranking and offset functions, used with an `over(...)` clause.

<StdlibFn>

`array.lag: A`<br/>`array.lag(offset: int): A`<br/>`array.lag(offset: int, default: any): A`

Value of the column at a preceding row of the window

- `from [[10], [20], [30]] as t(x) select x.lag over (order by x)` → `null, 10, 20`
- `from [[10], [20], [30]] as t(x) select x.lag(2) over (order by x)` → `null, null, 10`
- `from [[10], [20], [30]] as t(x) select x.lag(1, 0) over (order by x)` → `0, 10, 20`

</StdlibFn>

<StdlibFn>

`array.lead: A`<br/>`array.lead(offset: int): A`<br/>`array.lead(offset: int, default: any): A`

Value of the column at a following row of the window

- `from [[10], [20], [30]] as t(x) select x.lead over (order by x)` → `20, 30, null`
- `from [[10], [20], [30]] as t(x) select x.lead(2) over (order by x)` → `30, null, null`
- `from [[10], [20], [30]] as t(x) select x.lead(1, 0) over (order by x)` → `20, 30, 0`

</StdlibFn>

<StdlibFn>

`array.first_value: A`

First value of the window

- `from [[10], [20], [30]] as t(x) select x.first_value over (order by x)` → `10, 10, 10`

</StdlibFn>

<StdlibFn>

`array.last_value: A`

Last value of the window

- `from [[10], [20], [30]] as t(x) select x.last_value over (order by x rows [,])` → `30, 30, 30`

</StdlibFn>

<StdlibFn>

`array.nth_value(n: int): A`

Value at the n-th row (1-origin) of the window

- `from [[10], [20], [30]] as t(x) select x.nth_value(2) over (order by x)` → `null, 20, 20`

</StdlibFn>

<StdlibFn>

`row_number: long`

Sequential row number within the window (1, 2, 3, ...)

- `from [['a'], ['b'], ['c']] as t(x) select row_number() over (order by x)` → `1, 2, 3`

</StdlibFn>

<StdlibFn>

`rank: long`

Rank with gaps after ties (1, 1, 3, ...)

- `from [[10], [10], [20]] as t(x) select rank() over (order by x)` → `1, 1, 3`

</StdlibFn>

<StdlibFn>

`dense_rank: long`

Rank without gaps after ties (1, 1, 2, ...)

- `from [[10], [10], [20]] as t(x) select dense_rank() over (order by x)` → `1, 1, 2`

</StdlibFn>

<StdlibFn>

`percent_rank: double`

Relative rank in [0, 1]: (rank - 1) / (rows - 1)

- `from [[10], [20], [30]] as t(x) select percent_rank() over (order by x)` → `0.0, 0.5, 1.0`

</StdlibFn>

<StdlibFn>

`cume_dist: double`

Cumulative distribution in (0, 1]: rows preceding or peer / rows

- `from [[10], [20], [20], [30]] as t(x) select cume_dist() over (order by x)` → `0.25, 0.75, 0.75, 1.0`

</StdlibFn>

<StdlibFn>

`ntile(n: int): long`

Bucket number when the window is divided into n groups

- `from [[1], [2], [3], [4]] as t(x) select ntile(2) over (order by x)` → `1, 1, 2, 2`

</StdlibFn>

## Array {#array}

Functions of array values.

<StdlibFn engines={"duckdb, trino, hive, snowflake, bigquery"}>

`array.length: int`

- `[1, 2, 3].length` → `3`

</StdlibFn>

<StdlibFn engines={"duckdb, trino, hive, snowflake, bigquery"}>

`array.size: int`

- `[1, 2, 3].size` → `3`

</StdlibFn>

<StdlibFn>

`array.get(index: int): A`

Hive and Snowflake arrays are 0-indexed, so shift the 1-origin index

- `['a', 'b', 'c'].get(2)` → `'b'`

</StdlibFn>

<StdlibFn engines={"duckdb, trino"}>

`array.exclude(arr: sql): array[A]`

- `[1, 2, 3, 4].exclude([2, 4])` → `[1, 3]`

</StdlibFn>

<StdlibFn>

`array.exists: boolean`

True if the lambda is true for some element, e.g. [1, 5].exists(x -> x > 3). False for an empty array. When no element gives true and some give NULL, the result is NULL, as SQL `or`

</StdlibFn>

<StdlibFn>

`array.not_exists: boolean`

</StdlibFn>

<StdlibFn>

`array.contains(elem: A): boolean`

True if the array contains the given element

- `[1, 2, 3].contains(2)` → `true`

</StdlibFn>

<StdlibFn engines={"duckdb, trino, hive, snowflake, bigquery"}>

`array.mk_string: string`

Concatenate the array elements into a string without a separator

- `['a', 'b', 'c'].mk_string` → `'abc'`

</StdlibFn>

<StdlibFn engines={"duckdb, trino, hive, snowflake, bigquery"}>

`array.mk_string(separator: string): string`

Concatenate the array elements into a string with the separator

- `['a', 'b', 'c'].mk_string(', ')` → `'a, b, c'`

</StdlibFn>

<StdlibFn>

`array.distinct: array[A]`

Remove duplicate elements

- `[3, 1, 3, 2].distinct.sort` → `[1, 2, 3]`

</StdlibFn>

<StdlibFn>

`array.flatten: array[A]`

Flatten an array of arrays into a single array

</StdlibFn>

<StdlibFn engines={"duckdb, trino, hive, snowflake"}>

`array.sort: array[A]`

- `[3, 1, 2].sort` → `[1, 2, 3]`

</StdlibFn>

<StdlibFn engines={"duckdb, trino, snowflake, bigquery"}>

`array.reverse: array[A]`

- `[1, 2, 3].reverse` → `[3, 2, 1]`

</StdlibFn>

<StdlibFn engines={"duckdb, trino, snowflake"}>

`array.index_of(elem: A): int`

1-origin position of the first occurrence of the element (0 if not found)

- `['a', 'b', 'c'].index_of('b')` → `2`

</StdlibFn>

<StdlibFn engines={"duckdb, trino, snowflake, bigquery"}>

`array.concat(other: any): array[A]`

- `[1, 2].concat([3, 4])` → `[1, 2, 3, 4]`

</StdlibFn>

<StdlibFn engines={"duckdb, trino"}>

`array.transform(f: sql): array[any]`

Apply the lambda to each element

- `[1, 2, 3].transform(x -> x * 10)` → `[10, 20, 30]`

</StdlibFn>

<StdlibFn engines={"duckdb, trino"}>

`array.filter(f: sql): array[A]`

Keep the elements for which the lambda returns true

- `[1, 2, 3, 4].filter(x -> x % 2 = 0)` → `[2, 4]`

</StdlibFn>

<StdlibFn engines={"duckdb, trino"}>

`array.reduce(f: sql): A`

Fold the elements from the first one with a two-argument lambda (acc, x) -> ..., e.g. [1, 2, 3].reduce((a, b) -> a + b) = 6. An empty array is an error

- `[1, 2, 3, 4].reduce((a, b) -> a + b)` → `10`

</StdlibFn>

<StdlibFn engines={"duckdb, trino"}>

`array.reduce(init: any, f: sql): any`

Fold the elements from an initial value with (acc, x) -> ..., e.g. [1, 2, 3].reduce(10, (acc, x) -> acc + x) = 16. An empty array gives the initial value

- `[1, 2, 3].reduce(100, (acc, x) -> acc + x)` → `106`

</StdlibFn>

<StdlibFn engines={"duckdb, trino"}>

`array.exists(f: sql): boolean`

True if the lambda is true for some element, e.g. [1, 5].exists(x -> x > 3). False for an empty array. When no element gives true and some give NULL, the result is NULL, as SQL `or`

- `[1, 2, 3].exists(x -> x > 2)` → `true`

</StdlibFn>

<StdlibFn engines={"duckdb, trino"}>

`array.forall(f: sql): boolean`

True if the lambda is true for every element, e.g. [1, 5].forall(x -> x > 0). True for an empty array. When no element gives false and some give NULL, the result is NULL, as SQL `and`

- `[1, 2, 3].forall(x -> x > 0)` → `true`

</StdlibFn>

<StdlibFn engines={"duckdb, trino, wvlet"}>

`array.zip_with(other: any, f: sql): array[any]`

Combine the elements at the same position with a two-argument lambda, e.g. [1, 2].zip_with([10, 20], (x, y) -> x + y) = [11, 22]. The shorter array is padded with NULL, and a NULL array gives NULL

- `[1, 2].zip_with([10, 20], (a, b) -> a + b)` → `[11, 22]`

</StdlibFn>

<StdlibFn engines={"duckdb, trino"}>

`range(start: long, stop: long): array[long]`

Integers from start (inclusive) to stop (exclusive), e.g. range(1, 4) = [1, 2, 3]. An empty array when stop \<= start. Trino limits a range to 10000 elements

- `range(1, 5)` → `[1, 2, 3, 4]`

</StdlibFn>

<StdlibFn engines={"duckdb, trino"}>

`range(start: long, stop: long, step: long): array[long]`

Integers from start (inclusive) to stop (exclusive) in increments of step, e.g. range(0, 10, 3) = [0, 3, 6, 9] and range(3, 0, -1) = [3, 2, 1]. A step of 0 is an error on DuckDB and yields an empty array on Trino

- `range(0, 10, 3)` → `[0, 3, 6, 9]`

</StdlibFn>

## Map {#map}

Functions of map values.

<StdlibFn>

`map.size: int`

Number of entries in the map

- `map {"a": 1, "b": 2}.size` → `2`

</StdlibFn>

<StdlibFn>

`map.keys: array[K]`

- `map {"a": 1, "b": 2}.keys` → `['a', 'b']`

</StdlibFn>

<StdlibFn>

`map.values: array[V]`

- `map {"a": 1, "b": 2}.values` → `[1, 2]`

</StdlibFn>

<StdlibFn>

`map.contains_key(key: K): boolean`

True if the map contains the given key

- `map {"a": 1, "b": 2}.contains_key("a")` → `true`

</StdlibFn>

<StdlibFn engines={"duckdb, trino, hive, snowflake"}>

`map.get(key: K): V`

The value for the given key, or null if the key is absent

- `map {"a": 1, "b": 2}.get("b")` → `2`

</StdlibFn>

## JSON {#json}

Read values from JSON text and convert values to JSON.

<StdlibFn engines={"duckdb, trino"}>

`any.to_json: json`

</StdlibFn>

<StdlibFn engines={"string: duckdb, trino, hive, snowflake, bigquery"}>

`string.json_extract(path: string): json`

Extract the JSON value at the JSONPath expression (e.g. '$.store.book')

- `from [['{"a": {"b": 1}}']] as t(j) select j.json_extract('$.a')` → `'{"b":1}'`
- `from [['{"a": [1, 2]}']] as t(j) select j.json_extract('$.a').json_extract('$[1]')` → `'2'`

</StdlibFn>

<StdlibFn engines={"string: duckdb, trino, hive, snowflake, bigquery; json: duckdb, trino"}>

`string.json_extract_string(path: string): string`

Extract the value at the JSONPath expression as a plain string

- `'{"name": "Ada", "age": 36}'.json_extract_string('$.name')` → `'Ada'`
- `from [['{"a": {"b": "x"}}']] as t(j) select j.json_extract('$.a').json_extract_string('$.b')` → `'x'`

</StdlibFn>

## Hashing, Encoding, and IDs {#encoding}

Hash and encode values, and generate unique identifiers.

<StdlibFn engines={"duckdb, trino, hive, snowflake, bigquery"}>

`string.md5: string`

Hex-encoded digest strings

- `'ada@example.com'.md5` → `'3e3417d7ef77d5932a6734b916515ed5'`

</StdlibFn>

<StdlibFn engines={"duckdb, trino, hive, snowflake, bigquery"}>

`string.sha256: string`

- `'ada@example.com'.sha256` → `'b5fc85e55755f9e0d030a10ab4429b6b2944855f9a0d60077fe832becbc41d72'`

</StdlibFn>

<StdlibFn engines={"duckdb, trino, hive, snowflake, bigquery"}>

`string.sha1: string`

- `'ada@example.com'.sha1` → `'3ca93ad87e0bb737e653b66ad67731e86bbc050f'`

</StdlibFn>

<StdlibFn engines={"duckdb, trino, hive, snowflake, bigquery"}>

`string.to_base64: string`

Base64 and lowercase hex encodings of the string's UTF-8 bytes, and their inverses

- `'ada:secret'.to_base64` → `'YWRhOnNlY3JldA=='`

</StdlibFn>

<StdlibFn engines={"duckdb, trino, hive, snowflake, bigquery"}>

`string.from_base64: string`

- `'SGVsbG8='.from_base64` → `'Hello'`

</StdlibFn>

<StdlibFn engines={"duckdb, trino, hive, snowflake, bigquery"}>

`string.to_hex: string`

- `'Hello'.to_hex` → `'48656c6c6f'`

</StdlibFn>

<StdlibFn engines={"duckdb, trino, hive, snowflake, bigquery"}>

`string.from_hex: string`

- `'48656C6C6F'.from_hex` → `'Hello'`

</StdlibFn>

<StdlibFn engines={"duckdb, trino, wvlet"}>

`string.to_uuid: uuid`

The string as a UUID in lowercase text. An invalid UUID is an error

- `'019078E5-3F6A-7B1C-8D4E-2F9A0B1C3D5E'.to_uuid` → `'019078e5-3f6a-7b1c-8d4e-2f9a0b1c3d5e'`

</StdlibFn>

<StdlibFn engines={"duckdb, trino"}>

`string.url_encode: string`

Percent-encode the UTF-8 bytes except A-Z a-z 0-9 - _ . ~ (a space becomes %20), and decode it

- `'a b&c'.url_encode` → `'a%20b%26c'`

</StdlibFn>

<StdlibFn engines={"duckdb, trino"}>

`string.url_decode: string`

- `'a%20b%26c'.url_decode` → `'a b&c'`

</StdlibFn>

<StdlibFn engines={"wvlet"}>

`string.from_base62: uuid`

The UUID of a 22-character Base62 text made by uuid.to_base62

- `'7n42DGM5Tflk9n8mt7Fhc7'.from_base62` → `'ffffffff-ffff-ffff-ffff-ffffffffffff'`

</StdlibFn>

<StdlibFn engines={"wvlet"}>

`uuid.to_base62: string`

A 22-character Base62 text (0-9 A-Z a-z) of the UUID. It is URL-safe and sorts as the UUID does, so ids of uuidv7 stay in time order

- `'019078e5-3f6a-7b1c-8d4e-2f9a0b1c3d5e'.to_uuid.to_base62` → `'02x10lcwnYZPsMW6pk8mK6'`

</StdlibFn>

<StdlibFn>

`ulid_string: string`

Generate a new ULID

</StdlibFn>

<StdlibFn engines={"duckdb, trino, snowflake, bigquery"}>

`uuid: uuid`

uuid(): a random version-4 UUID as a lowercase string, e.g. 'f47ac10b-58cc-4372-a567-0e02b2c3d479'. A new value for every row

</StdlibFn>

<StdlibFn engines={"duckdb"}>

`uuidv7: uuid`

A time-ordered version-7 UUID (RFC 9562) as a lowercase string. A new value for every row, and ids sort by their creation time

</StdlibFn>

<StdlibFn engines={"wvlet"}>

`nanoid: string`<br/>`nanoid(size: int): string`<br/>`nanoid(size: int, alphabet: string): string`

A random, URL-safe id from A-Z a-z 0-9 _ - with 21 characters, or with the given size and alphabet. A new value for every row

</StdlibFn>
