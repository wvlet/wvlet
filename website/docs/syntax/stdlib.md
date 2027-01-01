---
sidebar_label: Standard Library
title: Standard Library
description: "Every function of the Wvlet standard library by category, with signatures, the engines each runs on, and examples with their results; and how to call functions, use time zones and units, and add engine-specific variants."
---

import MovedAnchors from '@site/src/components/MovedAnchors';
import {stdlibAnchors} from '@site/src/components/MovedAnchors/stdlibAnchors';
import HighlightInlineCode from '@site/src/components/HighlightInlineCode';
import StdlibFn, {StdlibIndex, StdlibMeta} from '@site/src/components/StdlibFn';

<MovedAnchors to="/docs/syntax/stdlib" anchors={stdlibAnchors} />

# Standard Library

<!-- Generated from website/docs/syntax/_stdlib-intro.md and wvlet-stdlib/module/standard/*.wv.
     DO NOT EDIT. Edit those files, then regenerate with: ./sbt "engineJVM/Test/runMain wvlet.lang.engine.StdLibDocGenerator" -->

<HighlightInlineCode>

Wvlet has a standard library of functions that you call with dot syntax on column values, such as `name.upper` or `price.round(2)`. They run on the [Wvlet engine](../engines/wvlet-engine.md#functions). When you compile a query for a database such as DuckDB, Trino, Hive, Snowflake, or BigQuery, Wvlet writes each function in that database's SQL, so the same query runs on each of them.

This page first explains how to call functions, then lists every function by category. To try functions as you read, open the [function list in the playground](pathname:///playground/#functions): it has the same functions with a search box, and runs each example in your browser so you can edit it.

## Call a function on a value

A function belongs to the type of the value you call it on: `upper` works on strings, `year` on dates and timestamps, and `round` on numbers. A function without arguments needs no parentheses.

```wvlet run
from orders
select
  o_clerk.lower as clerk,
  o_orderdate.year as order_year,
  o_totalprice.round(0) as amount
```

Functions can be chained:

```wvlet
from logs
select message.trim.lower.replace('error', 'warning') as normalized
```

## Dates, times, and time zones

Stdlib timestamps are UTC wall-clock times. `ts.to_time_zone(zone)` converts one to the wall-clock time in an IANA zone, such as `'Asia/Tokyo'`, and `ts.from_time_zone(zone)` converts the zone's wall-clock time back to UTC. A wall-clock time skipped by a daylight-saving transition uses the offset before it, and a repeated one the offset after it.

`current_date` and `current_timestamp`, written without parentheses, give today's date and the current time in UTC. `now()` is the same time as `current_timestamp`.

```wvlet
from events
where event_time.between('2024-01-01'.to_timestamp, '2024-12-31'.to_timestamp)
select
  event_time.truncate_to('month') as month,
  event_time.format('%Y-%m-%d') as day
```

## Data sizes, elapsed times, and counts

A unit on a number says what the number is, `pretty` shows it as readable text, and `to_*` converts it or reads it from text. See [Units](#units) for every function.

A data size is a number of bytes in the results, exact up to 2^53 bytes. An elapsed time is a `duration`, the same type as `'7 days':duration` and SQL INTERVAL columns, with microsecond precision (milliseconds on Trino). Compare durations with durations (`elapsed > 1.seconds`), and add them to timestamps. Calculate first, then add the unit: `min`, `max`, and `avg` keep the unit, but DuckDB doesn't sum intervals, so write `elapsed_ms.sum.millis`, or `elapsed.to_seconds.sum` for durations:

```wvlet
from requests
group by path
agg
  response_bytes.sum.bytes.pretty as traffic,
  elapsed_ms.max.millis.pretty as slowest,
  _.count.pretty_count as requests
```

These functions run on the Wvlet engine, DuckDB, and Trino. Elapsed times don't work on Snowflake or Hive yet: Snowflake's INTERVAL column type is still a preview feature, and Hive can't turn an interval back into a number.

## Aggregate and window functions

After `group by`, a column reference represents the group's values, and the [aggregate functions](#aggregate) apply to it (see also [Aggregation](aggregation.md)):

```wvlet run
from orders
group by o_custkey
agg
  _.count as order_count,
  o_totalprice.sum as total,
  o_totalprice.approx_quantile(0.95) as p95,
  o_orderpriority.string_agg(',') as priorities
order by total desc
limit 10
```

[Window functions](#window) compute a value over a set of rows related to the current row, selected with an `over(...)` clause. Aggregate functions (`sum`, `avg`, `count`, ...) also accept an `over(...)` clause. The window clause supports `partition by`, `order by`, and row frames (`rows[-1, 0]`); see [Window Functions](window.md):

```wvlet run
from orders
select
  o_custkey,
  o_orderdate,
  row_number() over (partition by o_custkey order by o_orderdate) as nth_order,
  o_totalprice.lag over (partition by o_custkey order by o_orderdate) as prev_amount,
  o_totalprice.sum over (partition by o_custkey) as customer_total
order by o_custkey, o_orderdate
```

## Engine-specific functions

Wvlet translates each function for every engine, except where a function's entry says "Only on". To add your own function, define it with `def`. To give it a different body on one engine, add a variant with `in <engine>`:

```wvlet run
-- The Wvlet engine, DuckDB, and every engine without its own variant
def edit_distance(a: string, b: string): long = sql"levenshtein(${a}, ${b})"
-- Trino
def edit_distance(a: string, b: string) in trino: long = sql"levenshtein_distance(${a}, ${b})"

select edit_distance('kitten', 'sitting') as d
```

The engine that runs the query, or the database you compile it for, picks the variant. The contexts are `wvlet`, `duckdb`, `trino`, `hive`, `snowflake`, and `bigquery`. The Wvlet engine uses an `in wvlet` variant first, then an `in duckdb` variant, then the definition without a context. Inside `sql"..."`, write the function names of the engine that the variant is for. On the Wvlet engine, use DuckDB's names.

Pattern strings stay engine-specific even when Wvlet maps the function name:

- `format` of a date or a timestamp takes a strftime-style pattern (`'%Y-%m-%d %H:%M'`) on the Wvlet engine, DuckDB, BigQuery, Trino, and Hive, and a SQL format model on Snowflake (`'YYYY-MM-DD'`). The Wvlet engine and DuckDB know the same codes and fail for others; `%g` is the milliseconds there, and `%n` the nanoseconds. On Trino and Hive, use only these codes: `%Y %y %m %d %H %I %M %S %f %j %p %B %b %A %a`. Others may give other text there. *Not released yet: newer than 2026.12.3 (for Trino and Hive; in 2026.12.3, write the pattern of that engine).*
- Snowflake's JSON paths omit the leading `$.`.
- `a.div(b)` divides two integers and drops the remainder, on every engine. *Not released yet: newer than 2026.12.3.*

These methods give the same text on Trino and Hive as on DuckDB and the Wvlet engine. *Not released yet: newer than 2026.12.3.* Check flows for Trino and Hive that rely on the results before:

- `to_string` of a timestamp keeps the fraction of a second, without its trailing zeros (`2026-01-31 10:30:00.12`). Trino dropped it.
- `to_string` of a double gives `1.5`, where Trino gave `1.5E0`, and Hive gave `1.0E7` for `10000000.0`. A cast (`x::string`) still gives the text of the engine.
- `trim`, `ltrim`, and `rtrim` remove spaces, also non-breaking and full-width ones, but not tabs and line breaks. Trino removed those too.
- The replacement of `regexp_replace` writes a group of the pattern as `\1`, and `$` is an ordinary character. Trino and Hive took `$1`.

On the Wvlet engine, a call must name a standard library function or a function that the engine implements. Any other name fails with `FUNCTION_NOT_FOUND` when the query compiles. When you compile for DuckDB or Trino, their own functions are bundled with the standard library, so calls such as `bit_count(x)` type-check offline and pass through to the generated SQL. For other databases, or for user-defined functions of a database, import its function catalog with [`wvlet catalog import`](../usage/catalog-import.md).

</HighlightInlineCode>

## All functions

The functions below are generated from the library sources and grouped by purpose. Each
function shows the types it is called on; when there are several, its signature writes the
receiver as `T` (`abs: T` on T: int, long, ...). Example results are computed by running
each example on the [Wvlet engine](../engines/wvlet-engine.md). A function marked
"Only on" is specialized for those engines only; the others have a single dialect-neutral
definition that serves every supported engine (DuckDB, Trino, Hive, Snowflake, and
BigQuery).

| Category | Functions |
|----------|-----------|
| [Text](#text) | 34 |
| [Pattern Matching](#pattern-matching) | 10 |
| [Numeric](#numeric) | 40 |
| [Date and Time](#date-time) | 40 |
| [Units](#units) | 34 |
| [Type Conversion](#conversion) | 10 |
| [Comparison and Null Handling](#comparison) | 7 |
| [Aggregate](#aggregate) | 25 |
| [Statistical Aggregate](#statistical-aggregate) | 15 |
| [Window](#window) | 15 |
| [Array](#array) | 28 |
| [Map](#map) | 5 |
| [JSON](#json) | 3 |
| [Hashing, Encoding, and IDs](#encoding) | 30 |

## Text {#text}

Functions of string values.

<StdlibIndex items={[["text-length", "length"], ["text-upper", "upper"], ["text-lower", "lower"], ["text-trim", "trim"], ["text-ltrim", "ltrim"], ["text-rtrim", "rtrim"], ["text-reverse", "reverse"], ["text-concat", "concat(other)"], ["text-replace", "replace(search, replacement)"], ["text-lpad", "lpad(length, pad)"], ["text-rpad", "rpad(length, pad)"], ["text-strpos", "strpos(substr)"], ["text-substring", "substring(start)"], ["text-substring", "substring(start, length)"], ["text-translate", "translate(source, target)"], ["text-contains", "contains(substr)"], ["text-split", "split(separator)"], ["text-octet_length", "octet_length"], ["text-normalize", "normalize"], ["text-hamming_distance", "hamming_distance(other)"], ["text-jaro_winkler_similarity", "jaro_winkler_similarity(other)"], ["text-levenshtein", "levenshtein(other)"], ["text-format", "format(a)"], ["text-format", "format(a, b)"], ["text-format", "format(a, b, c)"], ["text-format", "format(a, b, c, d)"], ["text-format", "format(a, b, c, d, e)"], ["text-highlight", "highlight(query)"], ["text-highlight", "highlight(query, open, close)"], ["text-highlight", "highlight(query, open, close, tokenizer)"], ["text-snippet", "snippet(query)"], ["text-snippet", "snippet(query, words)"], ["text-snippet", "snippet(query, words, open, close)"], ["text-snippet", "snippet(query, words, open, close, tokenizer)"]]} />

<StdlibFn id={"text-length"}>

`length: int`

Number of characters in the string

<StdlibMeta on={"string"} />

- `'San Francisco'.length` → `13`

</StdlibFn>

<StdlibFn id={"text-upper"}>

`upper: string`

Convert to upper case

<StdlibMeta on={"string"} />

- `'tokyo'.upper` → `'TOKYO'`

</StdlibFn>

<StdlibFn id={"text-lower"}>

`lower: string`

Convert to lower case

<StdlibMeta on={"string"} />

- `'Ada.Lovelace@Example.com'.lower` → `'ada.lovelace@example.com'`

</StdlibFn>

<StdlibFn id={"text-trim"}>

`trim: string`

Remove spaces from both ends, but not tabs or line breaks

<StdlibMeta on={"string"} />

- `'  blue whale  '.trim` → `'blue whale'`

</StdlibFn>

<StdlibFn id={"text-ltrim"}>

`ltrim: string`

Remove spaces from the start, but not tabs or line breaks

<StdlibMeta on={"string"} />

- `'   42.50'.ltrim` → `'42.50'`

</StdlibFn>

<StdlibFn id={"text-rtrim"}>

`rtrim: string`

Remove spaces from the end, but not tabs or line breaks

<StdlibMeta on={"string"} />

- `'Dear Grace,  '.rtrim` → `'Dear Grace,'`

</StdlibFn>

<StdlibFn id={"text-reverse"}>

`reverse: string`

Reverse the characters

<StdlibMeta on={"string"} />

- `'stressed'.reverse` → `'desserts'`

</StdlibFn>

<StdlibFn id={"text-concat"}>

`concat(other: string): string`

Concatenate the given string after this string (SQL ||)

<StdlibMeta on={"string"} />

- `'sun'.concat('flower')` → `'sunflower'`

</StdlibFn>

<StdlibFn id={"text-replace"}>

`replace(search: string, replacement: string): string`

Replace all occurrences of the search string with the replacement string

<StdlibMeta on={"string"} />

- `'a-b-c'.replace('-', '/')` → `'a/b/c'`

</StdlibFn>

<StdlibFn id={"text-lpad"}>

`lpad(length: int, pad: string): string`

Pad the string to the given length by prepending the pad string

<StdlibMeta on={"string"} />

- `'42'.lpad(5, '0')` → `'00042'`

</StdlibFn>

<StdlibFn id={"text-rpad"}>

`rpad(length: int, pad: string): string`

Pad the string to the given length by appending the pad string

<StdlibMeta on={"string"} />

- `'ab'.rpad(5, '.')` → `'ab...'`

</StdlibFn>

<StdlibFn id={"text-strpos"}>

`strpos(substr: string): int`

1-origin position of the first occurrence of the substring (0 if not found)

<StdlibMeta on={"string"} />

- `'ada@example.com'.strpos('@')` → `4`

</StdlibFn>

<StdlibFn id={"text-substring"}>

`substring(start: int): string`<br/>`substring(start: int, length: int): string`

Substring from the 1-origin start position (to the end, or of the given length)

<StdlibMeta on={"string"} />

- `'ORD-20417'.substring(5)` → `'20417'`
- `'2024-03-15'.substring(6, 2)` → `'03'`

</StdlibFn>

<StdlibFn id={"text-translate"}>

`translate(source: string, target: string): string`

Replace each character of `source` with the character at the same position in `target`; characters of `source` with no counterpart in `target` are removed

<StdlibMeta on={"string"} />

- `'2024-03-15'.translate('-', '/')` → `'2024/03/15'`

</StdlibFn>

<StdlibFn id={"text-contains"}>

`contains(substr: string): boolean`

True if the string contains the substring

<StdlibMeta on={"string"} engines={"duckdb, trino, hive, snowflake, bigquery"} />

- `'dark chocolate cake'.contains('chocolate')` → `true`

</StdlibFn>

<StdlibFn id={"text-split"}>

`split(separator: string): array[string]`

Split the string by the separator into an array of strings

<StdlibMeta on={"string"} engines={"duckdb, trino, hive, snowflake, bigquery"} />

- `'a,b,c'.split(',')` → `['a', 'b', 'c']`

</StdlibFn>

<StdlibFn id={"text-octet_length"}>

`octet_length: int`

Number of bytes in the UTF-8 encoding of the string

<StdlibMeta on={"string"} engines={"duckdb, trino, hive, snowflake, bigquery"} />

- `'é'.octet_length` → `2`

</StdlibFn>

<StdlibFn id={"text-normalize"}>

`normalize: string`

Unicode NFC normalization

<StdlibMeta on={"string"} engines={"duckdb, trino, bigquery"} />

- `'Café'.normalize.length` → `4`

</StdlibFn>

<StdlibFn id={"text-hamming_distance"}>

`hamming_distance(other: string): int`

Number of positions with different characters; the strings must have the same length

<StdlibMeta on={"string"} engines={"duckdb, trino"} />

- `'karolin'.hamming_distance('kathrin')` → `3`

</StdlibFn>

<StdlibFn id={"text-jaro_winkler_similarity"}>

`jaro_winkler_similarity(other: string): double`

Jaro-Winkler similarity from 0 (different) to 1 (equal); case-sensitive

<StdlibMeta on={"string"} engines={"duckdb"} />

- `'martha'.jaro_winkler_similarity('marhta')` → `0.961111`

</StdlibFn>

<StdlibFn id={"text-levenshtein"}>

`levenshtein(other: string): int`

Edit distance between two strings

<StdlibMeta on={"string"} engines={"duckdb, trino, hive, snowflake, bigquery"} />

- `'kitten'.levenshtein('sitting')` → `3`

</StdlibFn>

<StdlibFn id={"text-format"}>

`format(a: any): string`<br/>`format(a: any, b: any): string`<br/>`format(a: any, b: any, c: any): string`<br/>`format(a: any, b: any, c: any, d: any): string`<br/>`format(a: any, b: any, c: any, d: any, e: any): string`

printf-style formatting with this string as the format. Each specifier takes the next argument: %s text, %d an int or long, %f a double or decimal; %% is a literal %. Use %-10s or %10s to pad, %05d to zero-pad, %+d for a sign, and %.2f for decimal places. Rounding of %f differs slightly by engine, and other specifiers are engine-specific. A NULL argument gives NULL. Up to 5 arguments

<StdlibMeta on={"string"} engines={"duckdb, trino, hive, bigquery"} />

- `'Hello, %s!'.format('Ada')` → `'Hello, Ada!'`
- `'%05d'.format(42)` → `'00042'`
- `'%.2f'.format(3.14159)` → `'3.14'`
- `'%s=%d'.format('x', 3)` → `'x=3'`
- `'%05d %.2f'.format(42, 3.14159)` → `'00042 3.14'`
- `'%s, %s, %s'.format('Kyoto', 'Osaka', 'Nara')` → `'Kyoto, Osaka, Nara'`
- `'%s ordered %d x %s at $%.2f'.format('Ada', 3, 'tea', 4.5)` → `'Ada ordered 3 x tea at $4.50'`
- `'%d-%02d-%02d %02d:%02d'.format(2024, 3, 15, 9, 5)` → `'2024-03-15 09:05'`

</StdlibFn>

<StdlibFn id={"text-highlight"}>

`highlight(query: string): string`<br/>`highlight(query: string, open: string, close: string): string`<br/>`highlight(query: string, open: string, close: string, tokenizer: string): string`

The text with the words that a full-text search query finds in it between \<b> and \</b>, or the given marks. The query and the tokenizer are those of the search operator. The text isn't escaped for HTML

<StdlibMeta on={"string"} engines={"wvlet"} />

- `'A columnar engine reads columns'.highlight('colum*')` → `'A <b>columnar</b> engine reads <b>columns</b>'`
- `'東京都港区にある'.highlight('港区', '[', ']')` → `'東京都[港区]にある'`
- `'She reads a book'.highlight('reading', '[', ']', 'words+porter')` → `'She [reads] a book'`

</StdlibFn>

<StdlibFn id={"text-snippet"}>

`snippet(query: string): string`<br/>`snippet(query: string, words: int): string`<br/>`snippet(query: string, words: int, open: string, close: string): string`<br/>`snippet(query: string, words: int, open: string, close: string, tokenizer: string): string`

The part of the text with the most words of a full-text search query, of at most 20 or the given number of words, marked as by highlight. Text that is left out becomes …. A Chinese, Japanese, or Korean character counts as a word, and so does every character with trigrams

<StdlibMeta on={"string"} engines={"wvlet"} />

- `'The quick brown fox jumps over the lazy dog'.snippet('fox', 5)` → `'…quick brown <b>fox</b> jumps over…'`
- `'The quick brown fox jumps over the lazy dog'.snippet('fox', 5, '[', ']')` → `'…quick brown [fox] jumps over…'`

</StdlibFn>

## Pattern Matching {#pattern-matching}

Match strings against `like` patterns, prefixes, and regular expressions.

<StdlibIndex items={[["pattern-matching-like", "like(pattern)"], ["pattern-matching-regexp_extract", "regexp_extract(pattern)"], ["pattern-matching-regexp_extract", "regexp_extract(pattern, group_index)"], ["pattern-matching-starts_with", "starts_with(prefix)"], ["pattern-matching-regexp_like", "regexp_like(pattern)"], ["pattern-matching-regexp_replace", "regexp_replace(pattern, replacement)"], ["pattern-matching-ends_with", "ends_with(suffix)"], ["pattern-matching-regexp_extract_all", "regexp_extract_all(pattern)"], ["pattern-matching-regexp_extract_all", "regexp_extract_all(pattern, group_index)"], ["pattern-matching-regexp_split", "regexp_split(pattern)"]]} />

<StdlibFn id={"pattern-matching-like"}>

`like(pattern: string): boolean`

True if the string matches the SQL LIKE pattern

<StdlibMeta on={"string"} />

- `'report-2024.csv'.like('report-%.csv')` → `true`

</StdlibFn>

<StdlibFn id={"pattern-matching-regexp_extract"}>

`regexp_extract(pattern: string): string`<br/>`regexp_extract(pattern: string, group_index: int): string`

Extract the first substring matching the regular expression (the whole match, or the given capture group). NULL when the pattern does not match; an empty match is ''

<StdlibMeta on={"string"} />

- `from [['order-123']] as t(s) select s.regexp_extract('[0-9]+')` → `'123'`
- `from [['key=value']] as t(s) select s.regexp_extract('([a-z]+)=([a-z]+)', 2)` → `'value'`

</StdlibFn>

<StdlibFn id={"pattern-matching-starts_with"}>

`starts_with(prefix: string): boolean`

True if the string starts with the prefix

<StdlibMeta on={"string"} />

- `'https://example.com'.starts_with('https://')` → `true`

</StdlibFn>

<StdlibFn id={"pattern-matching-regexp_like"}>

`regexp_like(pattern: string): boolean`

True if the regular expression matches the string or a part of it

<StdlibMeta on={"string"} engines={"duckdb, trino, hive, snowflake, bigquery"} />

- `'abc123'.regexp_like('^[a-z]+[0-9]+$')` → `true`

</StdlibFn>

<StdlibFn id={"pattern-matching-regexp_replace"}>

`regexp_replace(pattern: string, replacement: string): string`

Replace every substring matching the regular expression with the replacement. In it, a backslash and a digit stand for a group of the pattern, and a backslash and 0 for the whole match

<StdlibMeta on={"string"} engines={"duckdb, trino, hive, snowflake, bigquery"} />

- `'a1b22c333'.regexp_replace('[0-9]+', '#')` → `'a#b#c#'`

</StdlibFn>

<StdlibFn id={"pattern-matching-ends_with"}>

`ends_with(suffix: string): boolean`

True if the string ends with the suffix

<StdlibMeta on={"string"} engines={"duckdb, trino, hive, snowflake, bigquery"} />

- `'holiday.jpg'.ends_with('.jpg')` → `true`

</StdlibFn>

<StdlibFn id={"pattern-matching-regexp_extract_all"}>

`regexp_extract_all(pattern: string): array[string]`<br/>`regexp_extract_all(pattern: string, group_index: int): array[string]`

All matches of the regular expression (the whole match, or the given capture group)

<StdlibMeta on={"string"} engines={"duckdb, trino, snowflake"} />

- `'a1b22c333'.regexp_extract_all('[0-9]+')` → `['1', '22', '333']`
- `'a=1, b=2'.regexp_extract_all('([a-z])=([0-9])', 1)` → `['a', 'b']`

</StdlibFn>

<StdlibFn id={"pattern-matching-regexp_split"}>

`regexp_split(pattern: string): array[string]`

Split the string around matches of the regular expression, keeping empty strings

<StdlibMeta on={"string"} engines={"duckdb, trino, hive"} />

- `'a1b22c'.regexp_split('[0-9]+')` → `['a', 'b', 'c']`

</StdlibFn>

## Numeric {#numeric}

Arithmetic, rounding, and math functions of numeric values (int, long, float, double, decimal).

<StdlibIndex items={[["numeric-round", "round(decimal)"], ["numeric-sqrt", "sqrt"], ["numeric-cbrt", "cbrt"], ["numeric-exp", "exp"], ["numeric-ln", "ln"], ["numeric-log10", "log10"], ["numeric-log2", "log2"], ["numeric-power", "power(exponent)"], ["numeric-sign", "sign"], ["numeric-sinh", "sinh"], ["numeric-cosh", "cosh"], ["numeric-tanh", "tanh"], ["numeric-asinh", "asinh"], ["numeric-acosh", "acosh"], ["numeric-atanh", "atanh"], ["numeric-cot", "cot"], ["numeric-round_half_even", "round_half_even"], ["numeric-round_half_even", "round_half_even(decimal)"], ["numeric-abs", "abs"], ["numeric-ceil", "ceil"], ["numeric-floor", "floor"], ["numeric-mod", "mod(divisor)"], ["numeric-div", "div(divisor)"], ["numeric-gcd", "gcd(other)"], ["numeric-lcm", "lcm(other)"], ["numeric-factorial", "factorial"], ["numeric-xor", "xor(other)"], ["numeric-is_nan", "is_nan"], ["numeric-is_finite", "is_finite"], ["numeric-is_infinite", "is_infinite"], ["numeric-degrees", "degrees"], ["numeric-radians", "radians"], ["numeric-sin", "sin"], ["numeric-cos", "cos"], ["numeric-tan", "tan"], ["numeric-asin", "asin"], ["numeric-acos", "acos"], ["numeric-atan", "atan"], ["numeric-truncate", "truncate"], ["numeric-bitwise_xor", "bitwise_xor(a, b)"]]} />

<StdlibFn id={"numeric-round"}>

`round(decimal: int): double`

Round to the given number of decimal places (0 by default), rounding ties away from zero

<StdlibMeta on={"numeric"} />

- `3.14159.round(2)` → `3.14`

</StdlibFn>

<StdlibFn id={"numeric-sqrt"}>

`sqrt: double`

Square root

<StdlibMeta on={"numeric"} />

- `16.sqrt` → `4.0`

</StdlibFn>

<StdlibFn id={"numeric-cbrt"}>

`cbrt: double`

Cube root

<StdlibMeta on={"numeric"} />

- `27.cbrt` → `3.0`

</StdlibFn>

<StdlibFn id={"numeric-exp"}>

`exp: double`

e raised to the power of this value

<StdlibMeta on={"numeric"} />

- `1.exp` → `2.718282`

</StdlibFn>

<StdlibFn id={"numeric-ln"}>

`ln: double`

Natural logarithm

<StdlibMeta on={"numeric"} />

- `1.ln` → `0.0`

</StdlibFn>

<StdlibFn id={"numeric-log10"}>

`log10: double`

Base-10 logarithm

<StdlibMeta on={"numeric"} />

- `1000.log10` → `3.0`

</StdlibFn>

<StdlibFn id={"numeric-log2"}>

`log2: double`

Base-2 logarithm

<StdlibMeta on={"numeric"} />

- `8.log2` → `3.0`

</StdlibFn>

<StdlibFn id={"numeric-power"}>

`power(exponent: double): double`

This value raised to the given exponent

<StdlibMeta on={"numeric"} />

- `2.power(10)` → `1024.0`

</StdlibFn>

<StdlibFn id={"numeric-sign"}>

`sign: int`

-1, 0, or 1 for a negative, zero, or positive value

<StdlibMeta on={"numeric"} />

- `(-5).sign` → `-1`

</StdlibFn>

<StdlibFn id={"numeric-sinh"}>

`sinh: double`

Hyperbolic sine

<StdlibMeta on={"numeric"} />

- `1.0.sinh` → `1.175201`

</StdlibFn>

<StdlibFn id={"numeric-cosh"}>

`cosh: double`

Hyperbolic cosine

<StdlibMeta on={"numeric"} />

- `1.0.cosh` → `1.543081`

</StdlibFn>

<StdlibFn id={"numeric-tanh"}>

`tanh: double`

Hyperbolic tangent

<StdlibMeta on={"numeric"} />

- `1.0.tanh` → `0.761594`

</StdlibFn>

<StdlibFn id={"numeric-asinh"}>

`asinh: double`

Inverse hyperbolic sine

<StdlibMeta on={"numeric"} />

- `1.0.asinh` → `0.881374`

</StdlibFn>

<StdlibFn id={"numeric-acosh"}>

`acosh: double`

Inverse hyperbolic cosine (NaN below 1)

<StdlibMeta on={"numeric"} engines={"duckdb, trino, snowflake, bigquery, hive"} />

- `2.0.acosh` → `1.316958`

</StdlibFn>

<StdlibFn id={"numeric-atanh"}>

`atanh: double`

Inverse hyperbolic tangent (NaN outside -1..1, infinite at -1 and 1)

<StdlibMeta on={"numeric"} engines={"duckdb, trino, snowflake, bigquery, hive"} />

- `0.5.atanh` → `0.549306`

</StdlibFn>

<StdlibFn id={"numeric-cot"}>

`cot: double`

Cotangent (1 / tan)

<StdlibMeta on={"numeric"} />

- `1.0.cot` → `0.642093`

</StdlibFn>

<StdlibFn id={"numeric-round_half_even"}>

`round_half_even: double`<br/>`round_half_even(decimal: int): double`

Round to an integer, or to the given number of decimal places, rounding ties to the even neighbor (banker's rounding: 2.5 -> 2, 3.5 -> 4)

<StdlibMeta on={"numeric"} engines={"duckdb, hive"} />

- `2.5.round_half_even` → `2`
- `2.345.round_half_even(2)` → `2.34`

</StdlibFn>

<StdlibFn id={"numeric-abs"}>

`abs: T`

Absolute value

<StdlibMeta on={"T: int, long, float, real, double, decimal"} />

- `from [[-5]] as t(x) select x.abs` → `5`
- `(-3.5).abs` → `3.5`

</StdlibFn>

<StdlibFn id={"numeric-ceil"}>

`ceil: T`

Round up to the nearest integer

<StdlibMeta on={"T: int, long, float, real, double, decimal"} />

- `3.2.ceil` → `4`

</StdlibFn>

<StdlibFn id={"numeric-floor"}>

`floor: T`

Round down to the nearest integer

<StdlibMeta on={"T: int, long, float, real, double, decimal"} />

- `3.8.floor` → `3`

</StdlibFn>

<StdlibFn id={"numeric-mod"}>

`mod(divisor: T): T`

Remainder of dividing this value by the divisor (SQL mod)

<StdlibMeta on={"T: int, long, double, decimal"} />

- `17.mod(5)` → `2`
- `7.5.to_double.mod(2)` → `1.5`
- `10.5.mod(3)` → `1.5`

</StdlibFn>

<StdlibFn id={"numeric-div"}>

`div(divisor: T): T`

Quotient of dividing this value by the divisor, without the remainder (rounded toward zero: (-7).div(2) is -3). Division by zero is null or an error, depending on the engine

<StdlibMeta on={"T: int, long"} />

- `17.div(5)` → `3`
- `(-7).div(2)` → `-3`

</StdlibFn>

<StdlibFn id={"numeric-gcd"}>

`gcd(other: long): long`

Greatest common divisor (non-negative; 0 when both are 0)

<StdlibMeta on={"int, long"} engines={"int: duckdb; long: duckdb"} />

- `12.gcd(18)` → `6`

</StdlibFn>

<StdlibFn id={"numeric-lcm"}>

`lcm(other: long): long`

Least common multiple (non-negative; 0 when either is 0)

<StdlibMeta on={"int, long"} engines={"int: duckdb; long: duckdb"} />

- `4.lcm(6)` → `12`

</StdlibFn>

<StdlibFn id={"numeric-factorial"}>

`factorial: long`

n! for n in 0..20 (an error for negative n or when the result exceeds a long)

<StdlibMeta on={"int, long"} engines={"int: duckdb; long: duckdb"} />

- `5.factorial` → `120`

</StdlibFn>

<StdlibFn id={"numeric-xor"}>

`xor(other: long): long`

Bitwise exclusive OR of the two longs

<StdlibMeta on={"long"} />

- `12.xor(10)` → `6`

</StdlibFn>

<StdlibFn id={"numeric-is_nan"}>

`is_nan: boolean`

True if this value is NaN (not a number)

<StdlibMeta on={"float, real, double"} engines={"float: duckdb, trino, bigquery, hive; real: duckdb, trino, bigquery, hive; double: duckdb, trino, bigquery, hive"} />

- `0.0.to_double.is_nan` → `false`

</StdlibFn>

<StdlibFn id={"numeric-is_finite"}>

`is_finite: boolean`

True if this value is neither NaN nor infinite

<StdlibMeta on={"float, real, double"} engines={"float: duckdb, trino, bigquery, hive; real: duckdb, trino, bigquery, hive; double: duckdb, trino, bigquery, hive"} />

- `1.0.to_double.is_finite` → `true`

</StdlibFn>

<StdlibFn id={"numeric-is_infinite"}>

`is_infinite: boolean`

True if this value is positive or negative infinity

<StdlibMeta on={"float, real, double"} engines={"float: duckdb, trino, bigquery, hive; real: duckdb, trino, bigquery, hive; double: duckdb, trino, bigquery, hive"} />

- `1.0.to_double.is_infinite` → `false`

</StdlibFn>

<StdlibFn id={"numeric-degrees"}>

`degrees: double`

Convert this angle from radians to degrees

<StdlibMeta on={"double"} />

- `3.141592653589793.to_double.degrees` → `180.0`

</StdlibFn>

<StdlibFn id={"numeric-radians"}>

`radians: double`

Convert this angle from degrees to radians

<StdlibMeta on={"double"} />

- `180.0.to_double.radians` → `3.141593`

</StdlibFn>

<StdlibFn id={"numeric-sin"}>

`sin: double`

Sine of this angle in radians

<StdlibMeta on={"double"} />

- `0.0.to_double.sin` → `0.0`

</StdlibFn>

<StdlibFn id={"numeric-cos"}>

`cos: double`

Cosine of this angle in radians

<StdlibMeta on={"double"} />

- `0.0.to_double.cos` → `1.0`

</StdlibFn>

<StdlibFn id={"numeric-tan"}>

`tan: double`

Tangent of this angle in radians

<StdlibMeta on={"double"} />

- `0.0.to_double.tan` → `0.0`

</StdlibFn>

<StdlibFn id={"numeric-asin"}>

`asin: double`

Arcsine, in radians

<StdlibMeta on={"double"} />

- `1.0.to_double.asin` → `1.570796`

</StdlibFn>

<StdlibFn id={"numeric-acos"}>

`acos: double`

Arccosine, in radians

<StdlibMeta on={"double"} />

- `1.0.to_double.acos` → `0.0`

</StdlibFn>

<StdlibFn id={"numeric-atan"}>

`atan: double`

Arctangent, in radians

<StdlibMeta on={"double"} />

- `1.0.to_double.atan` → `0.785398`

</StdlibFn>

<StdlibFn id={"numeric-truncate"}>

`truncate: T`

Drop the fractional part of this value

<StdlibMeta on={"T: double, decimal"} engines={"double: duckdb, trino, hive, snowflake, bigquery; decimal: duckdb, trino, hive, snowflake, bigquery"} />

- `(-3.7).truncate` → `-3`

</StdlibFn>

<StdlibFn id={"numeric-bitwise_xor"}>

`bitwise_xor(a: long, b: long): long`

Bitwise exclusive OR of two longs

- `bitwise_xor(12, 10)` → `6`

</StdlibFn>

## Date and Time {#date-time}

Extract parts of dates and timestamps, shift and truncate them, and format them as text.

<StdlibIndex items={[["date-time-from_unixtime", "from_unixtime"], ["date-time-within", "within(duration)"], ["date-time-td_time_string", "td_time_string(format)"], ["date-time-td_interval", "td_interval(duration)"], ["date-time-try_to_timestamp", "try_to_timestamp(format)"], ["date-time-extract", "extract(field)"], ["date-time-year", "year"], ["date-time-month", "month"], ["date-time-day", "day"], ["date-time-quarter", "quarter"], ["date-time-week", "week"], ["date-time-truncate_to", "truncate_to(unit)"], ["date-time-diff_days", "diff_days(other)"], ["date-time-diff_months", "diff_months(other)"], ["date-time-diff_years", "diff_years(other)"], ["date-time-day_of_week", "day_of_week"], ["date-time-day_of_year", "day_of_year"], ["date-time-add_days", "add_days(n)"], ["date-time-add_months", "add_months(n)"], ["date-time-add_years", "add_years(n)"], ["date-time-format", "format(pattern)"], ["date-time-last_day", "last_day"], ["date-time-day_name", "day_name"], ["date-time-month_name", "month_name"], ["date-time-iso_year", "iso_year"], ["date-time-hour", "hour"], ["date-time-minute", "minute"], ["date-time-second", "second"], ["date-time-diff_seconds", "diff_seconds(other)"], ["date-time-diff_minutes", "diff_minutes(other)"], ["date-time-diff_hours", "diff_hours(other)"], ["date-time-add_seconds", "add_seconds(n)"], ["date-time-add_minutes", "add_minutes(n)"], ["date-time-add_hours", "add_hours(n)"], ["date-time-to_unixtime", "to_unixtime"], ["date-time-to_time_zone", "to_time_zone(zone)"], ["date-time-from_time_zone", "from_time_zone(zone)"], ["date-time-current_date", "current_date"], ["date-time-current_timestamp", "current_timestamp"], ["date-time-now", "now"]]} />

<StdlibFn id={"date-time-from_unixtime"}>

`from_unixtime: timestamp`

Interpret this value as unix epoch seconds (in UTC), keeping the fraction to the microsecond (to the millisecond on Trino, whose from_unixtime(double) is a timestamp(3))

<StdlibMeta on={"numeric, int, long"} engines={"numeric: duckdb, trino, snowflake, bigquery; int: duckdb, trino, hive, snowflake, bigquery; long: duckdb, trino, hive, snowflake, bigquery"} />

- `1710498645.from_unixtime` → `2024-03-15 10:30:45`

</StdlibFn>

<StdlibFn id={"date-time-within"}>

`within(duration: string): boolean`

<StdlibMeta on={"long"} engines={"td_trino"} />

</StdlibFn>

<StdlibFn id={"date-time-td_time_string"}>

`td_time_string(format: string): string`

<StdlibMeta on={"long"} engines={"td_trino, td_hive"} />

</StdlibFn>

<StdlibFn id={"date-time-td_interval"}>

`td_interval(duration: string): boolean`

<StdlibMeta on={"long"} engines={"td_hive"} />

</StdlibFn>

<StdlibFn id={"date-time-try_to_timestamp"}>

`try_to_timestamp(format: string): timestamp`

Parse the string as a timestamp with strftime codes, as to_timestamp(format) does, but return NULL where parsing fails

<StdlibMeta on={"string"} engines={"duckdb, trino, bigquery"} />

- `'2024/03/15'.try_to_timestamp('%Y/%m/%d')` → `2024-03-15 00:00:00`

</StdlibFn>

<StdlibFn id={"date-time-extract"}>

`extract(field: string): int`

The given field, such as 'year' or 'dow', as a number

<StdlibMeta on={"date, timestamp"} />

- `'2024-03-15'.to_date.extract('dow')` → `5`
- `'2024-03-15 10:30:45'.to_timestamp.extract('hour')` → `10`

</StdlibFn>

<StdlibFn id={"date-time-year"}>

`year: int`

Year

<StdlibMeta on={"date, timestamp"} />

- `'2024-03-15'.to_date.year` → `2024`
- `'2024-03-15 10:30:45'.to_timestamp.year` → `2024`

</StdlibFn>

<StdlibFn id={"date-time-month"}>

`month: int`

Month of the year (1-12)

<StdlibMeta on={"date, timestamp"} />

- `'2024-03-15'.to_date.month` → `3`

</StdlibFn>

<StdlibFn id={"date-time-day"}>

`day: int`

Day of the month (1-31)

<StdlibMeta on={"date, timestamp"} />

- `'2024-03-15'.to_date.day` → `15`

</StdlibFn>

<StdlibFn id={"date-time-quarter"}>

`quarter: int`

Quarter of the year (1-4)

<StdlibMeta on={"date, timestamp"} />

- `'2024-03-15'.to_date.quarter` → `1`

</StdlibFn>

<StdlibFn id={"date-time-week"}>

`week: int`

ISO week of the year (1-53)

<StdlibMeta on={"date, timestamp"} />

- `'2024-03-15'.to_date.week` → `11`

</StdlibFn>

<StdlibFn id={"date-time-truncate_to"}>

`truncate_to(unit: string): T`

Truncate to the given unit ('year', 'quarter', 'month', 'week', 'day')

<StdlibMeta on={"T: date, timestamp"} />

- `'2024-03-15'.to_date.truncate_to('month')` → `2024-03-01`
- `'2024-03-15 10:30:45'.to_timestamp.truncate_to('hour')` → `2024-03-15 10:00:00`

</StdlibFn>

<StdlibFn id={"date-time-diff_days"}>

`diff_days(other: T): long`

Difference between this and the other date, in days

<StdlibMeta on={"T: date, timestamp"} />

- `'2024-03-15'.to_date.diff_days('2024-03-25'.to_date)` → `10`
- `'2024-03-15 10:00:00'.to_timestamp.diff_days('2024-03-18 09:00:00'.to_timestamp)` → `3`

</StdlibFn>

<StdlibFn id={"date-time-diff_months"}>

`diff_months(other: date): long`

Difference between this and the other date, in months

<StdlibMeta on={"date"} />

- `'2024-03-15'.to_date.diff_months('2024-06-15'.to_date)` → `3`

</StdlibFn>

<StdlibFn id={"date-time-diff_years"}>

`diff_years(other: date): long`

Difference between this and the other date, in years

<StdlibMeta on={"date"} />

- `'2020-03-15'.to_date.diff_years('2024-03-15'.to_date)` → `4`

</StdlibFn>

<StdlibFn id={"date-time-day_of_week"}>

`day_of_week: int`

ISO day of week (1 = Monday, 7 = Sunday)

<StdlibMeta on={"date, timestamp"} engines={"date: duckdb, trino, hive, snowflake, bigquery; timestamp: duckdb, trino, hive, snowflake, bigquery"} />

- `'2024-03-15'.to_date.day_of_week` → `5`

</StdlibFn>

<StdlibFn id={"date-time-day_of_year"}>

`day_of_year: int`

Day of the year (1-366)

<StdlibMeta on={"date, timestamp"} engines={"date: duckdb, trino, hive, snowflake, bigquery; timestamp: duckdb, trino, hive, snowflake, bigquery"} />

- `'2024-03-15'.to_date.day_of_year` → `75`

</StdlibFn>

<StdlibFn id={"date-time-add_days"}>

`add_days(n: int): T`

Add n days (n can be negative)

<StdlibMeta on={"T: date, timestamp"} engines={"date: duckdb, trino, hive, snowflake, bigquery; timestamp: duckdb, trino, hive, snowflake, bigquery"} />

- `'2024-03-15'.to_date.add_days(20)` → `2024-04-04`
- `'2024-03-15 10:30:45'.to_timestamp.add_days(1)` → `2024-03-16 10:30:45`

</StdlibFn>

<StdlibFn id={"date-time-add_months"}>

`add_months(n: int): T`

Add n months (n can be negative)

<StdlibMeta on={"T: date, timestamp"} engines={"date: duckdb, trino, hive, snowflake, bigquery; timestamp: duckdb, trino, hive, snowflake"} />

- `'2024-01-31'.to_date.add_months(1)` → `2024-02-29`
- `'2024-03-15 10:30:45'.to_timestamp.add_months(1)` → `2024-04-15 10:30:45`

</StdlibFn>

<StdlibFn id={"date-time-add_years"}>

`add_years(n: int): T`

Add n years (n can be negative)

<StdlibMeta on={"T: date, timestamp"} engines={"date: duckdb, trino, hive, snowflake, bigquery; timestamp: duckdb, trino, hive, snowflake"} />

- `'2024-02-29'.to_date.add_years(1)` → `2025-02-28`
- `'2024-03-15 10:30:45'.to_timestamp.add_years(1)` → `2025-03-15 10:30:45`

</StdlibFn>

<StdlibFn id={"date-time-format"}>

`format(pattern: string): string`

Format the date with a strftime-style pattern (e.g. '%Y-%m-%d')

<StdlibMeta on={"date, timestamp"} engines={"date: duckdb, trino, hive, snowflake, bigquery; timestamp: duckdb, trino, hive, snowflake, bigquery"} />

- `'2024-03-15'.to_date.format('%Y/%m/%d')` → `'2024/03/15'`
- `'2024-03-15 10:30:45'.to_timestamp.format('%Y-%m-%d %H:%M')` → `'2024-03-15 10:30'`

</StdlibFn>

<StdlibFn id={"date-time-last_day"}>

`last_day: date`

The last day of the month of this date

<StdlibMeta on={"date"} engines={"duckdb, trino, hive, snowflake, bigquery"} />

- `'2024-02-10'.to_date.last_day` → `2024-02-29`

</StdlibFn>

<StdlibFn id={"date-time-day_name"}>

`day_name: string`

Full English day name, such as 'Monday'

<StdlibMeta on={"date, timestamp"} engines={"date: duckdb, trino, hive, bigquery; timestamp: duckdb, trino, hive, bigquery"} />

- `'2024-03-15'.to_date.day_name` → `'Friday'`
- `'2024-03-15 10:30:45'.to_timestamp.day_name` → `'Friday'`

</StdlibFn>

<StdlibFn id={"date-time-month_name"}>

`month_name: string`

Full English month name, such as 'January'

<StdlibMeta on={"date, timestamp"} engines={"date: duckdb, trino, hive, bigquery; timestamp: duckdb, trino, hive, bigquery"} />

- `'2024-03-15'.to_date.month_name` → `'March'`

</StdlibFn>

<StdlibFn id={"date-time-iso_year"}>

`iso_year: int`

ISO-8601 week-numbering year: the year of the Thursday of this date's ISO week

<StdlibMeta on={"date, timestamp"} engines={"date: duckdb, trino, hive, snowflake, bigquery; timestamp: duckdb, trino, hive, snowflake, bigquery"} />

- `'2024-12-30'.to_date.iso_year` → `2025`

</StdlibFn>

<StdlibFn id={"date-time-hour"}>

`hour: int`

Hour of the day (0-23)

<StdlibMeta on={"timestamp"} />

- `'2024-03-15 10:30:45'.to_timestamp.hour` → `10`

</StdlibFn>

<StdlibFn id={"date-time-minute"}>

`minute: int`

Minute of the hour (0-59)

<StdlibMeta on={"timestamp"} />

- `'2024-03-15 10:30:45'.to_timestamp.minute` → `30`

</StdlibFn>

<StdlibFn id={"date-time-second"}>

`second: int`

Second of the minute (0-59)

<StdlibMeta on={"timestamp"} />

- `'2024-03-15 10:30:45'.to_timestamp.second` → `45`

</StdlibFn>

<StdlibFn id={"date-time-diff_seconds"}>

`diff_seconds(other: timestamp): long`

Difference between this and the other timestamp, in seconds

<StdlibMeta on={"timestamp"} />

- `'2024-03-15 10:30:00'.to_timestamp.diff_seconds('2024-03-15 10:31:30'.to_timestamp)` → `90`

</StdlibFn>

<StdlibFn id={"date-time-diff_minutes"}>

`diff_minutes(other: timestamp): long`

Difference between this and the other timestamp, in minutes

<StdlibMeta on={"timestamp"} />

- `'2024-03-15 10:30:00'.to_timestamp.diff_minutes('2024-03-15 12:00:00'.to_timestamp)` → `90`

</StdlibFn>

<StdlibFn id={"date-time-diff_hours"}>

`diff_hours(other: timestamp): long`

Difference between this and the other timestamp, in hours

<StdlibMeta on={"timestamp"} />

- `'2024-03-15 10:30:45'.to_timestamp.diff_hours('2024-03-15 13:30:45'.to_timestamp)` → `3`

</StdlibFn>

<StdlibFn id={"date-time-add_seconds"}>

`add_seconds(n: int): timestamp`

Add n seconds (n can be negative)

<StdlibMeta on={"timestamp"} engines={"duckdb, trino, hive, snowflake, bigquery"} />

- `'2024-03-15 10:30:45'.to_timestamp.add_seconds(30)` → `2024-03-15 10:31:15`

</StdlibFn>

<StdlibFn id={"date-time-add_minutes"}>

`add_minutes(n: int): timestamp`

Add n minutes (n can be negative)

<StdlibMeta on={"timestamp"} engines={"duckdb, trino, hive, snowflake, bigquery"} />

- `'2024-03-15 10:30:45'.to_timestamp.add_minutes(45)` → `2024-03-15 11:15:45`

</StdlibFn>

<StdlibFn id={"date-time-add_hours"}>

`add_hours(n: int): timestamp`

Add n hours (n can be negative)

<StdlibMeta on={"timestamp"} engines={"duckdb, trino, hive, snowflake, bigquery"} />

- `'2024-03-15 10:30:45'.to_timestamp.add_hours(3)` → `2024-03-15 13:30:45`

</StdlibFn>

<StdlibFn id={"date-time-to_unixtime"}>

`to_unixtime: long`

Unix epoch seconds of this timestamp, floored to a whole second

<StdlibMeta on={"timestamp"} engines={"duckdb, trino, hive, snowflake, bigquery"} />

- `'2024-03-15 10:30:45'.to_timestamp.to_unixtime` → `1710498645`

</StdlibFn>

<StdlibFn id={"date-time-to_time_zone"}>

`to_time_zone(zone: string): timestamp`

This UTC wall-clock time as the wall-clock time in an IANA zone, such as 'Asia/Tokyo'

<StdlibMeta on={"timestamp"} engines={"duckdb, trino, hive, snowflake, bigquery"} />

- `'2024-03-15 10:00:00'.to_timestamp.to_time_zone('Asia/Tokyo')` → `2024-03-15 19:00:00`

</StdlibFn>

<StdlibFn id={"date-time-from_time_zone"}>

`from_time_zone(zone: string): timestamp`

This wall-clock time in an IANA zone, such as 'Asia/Tokyo', as UTC wall-clock time. A time skipped by a daylight-saving transition uses the offset before it, and a repeated time the offset after it

<StdlibMeta on={"timestamp"} engines={"duckdb, trino, hive, snowflake, bigquery"} />

- `'2024-03-15 19:00:00'.to_timestamp.from_time_zone('Asia/Tokyo')` → `2024-03-15 10:00:00`

</StdlibFn>

<StdlibFn id={"date-time-current_date"}>

`current_date: date`

current_date / current_timestamp: today's date and the current time, in UTC (stdlib timestamps are UTC wall-clock times). Written without parentheses

<StdlibMeta engines={"duckdb, trino, snowflake, hive, bigquery"} />

</StdlibFn>

<StdlibFn id={"date-time-current_timestamp"}>

`current_timestamp: timestamp`

<StdlibMeta engines={"duckdb, trino, snowflake, hive, bigquery"} />

</StdlibFn>

<StdlibFn id={"date-time-now"}>

`now: timestamp`

now(): the current time as a UTC wall-clock timestamp, the same as current_timestamp

</StdlibFn>

## Units {#units}

Data sizes, elapsed times, and counts: give a number a unit, show it as readable text, convert it, and read it from text.

<StdlibIndex items={[["units-bytes", "bytes"], ["units-kilobytes", "kilobytes"], ["units-megabytes", "megabytes"], ["units-gigabytes", "gigabytes"], ["units-terabytes", "terabytes"], ["units-petabytes", "petabytes"], ["units-nanos", "nanos"], ["units-micros", "micros"], ["units-millis", "millis"], ["units-seconds", "seconds"], ["units-minutes", "minutes"], ["units-hours", "hours"], ["units-days", "days"], ["units-pretty_count", "pretty_count"], ["units-to_data_size", "to_data_size"], ["units-try_to_data_size", "try_to_data_size"], ["units-to_duration", "to_duration"], ["units-try_to_duration", "try_to_duration"], ["units-to_count", "to_count"], ["units-try_to_count", "try_to_count"], ["units-to_bytes", "to_bytes"], ["units-to_kilobytes", "to_kilobytes"], ["units-to_megabytes", "to_megabytes"], ["units-to_gigabytes", "to_gigabytes"], ["units-to_terabytes", "to_terabytes"], ["units-to_petabytes", "to_petabytes"], ["units-to_nanos", "to_nanos"], ["units-to_micros", "to_micros"], ["units-to_millis", "to_millis"], ["units-to_seconds", "to_seconds"], ["units-to_minutes", "to_minutes"], ["units-to_hours", "to_hours"], ["units-to_days", "to_days"], ["units-pretty", "pretty"]]} />

<StdlibFn id={"units-bytes"}>

`bytes: data_size`

Read this number as a data size in bytes

<StdlibMeta on={"numeric"} />

- `1073741824.bytes.pretty` → `'1GB'`

</StdlibFn>

<StdlibFn id={"units-kilobytes"}>

`kilobytes: data_size`

Read this number as a data size in kilobytes (1kB is 1024 bytes)

<StdlibMeta on={"numeric"} />

</StdlibFn>

<StdlibFn id={"units-megabytes"}>

`megabytes: data_size`

Read this number as a data size in megabytes (1MB is 1024 kB)

<StdlibMeta on={"numeric"} />

</StdlibFn>

<StdlibFn id={"units-gigabytes"}>

`gigabytes: data_size`

Read this number as a data size in gigabytes (1GB is 1024 MB)

<StdlibMeta on={"numeric"} />

</StdlibFn>

<StdlibFn id={"units-terabytes"}>

`terabytes: data_size`

Read this number as a data size in terabytes (1TB is 1024 GB)

<StdlibMeta on={"numeric"} />

</StdlibFn>

<StdlibFn id={"units-petabytes"}>

`petabytes: data_size`

Read this number as a data size in petabytes (1PB is 1024 TB)

<StdlibMeta on={"numeric"} />

</StdlibFn>

<StdlibFn id={"units-nanos"}>

`nanos: duration`

Read this number as an elapsed time in nanoseconds

<StdlibMeta on={"numeric"} />

</StdlibFn>

<StdlibFn id={"units-micros"}>

`micros: duration`

Read this number as an elapsed time in microseconds

<StdlibMeta on={"numeric"} />

</StdlibFn>

<StdlibFn id={"units-millis"}>

`millis: duration`

Read this number as an elapsed time in milliseconds

<StdlibMeta on={"numeric"} />

</StdlibFn>

<StdlibFn id={"units-seconds"}>

`seconds: duration`

Read this number as an elapsed time in seconds

<StdlibMeta on={"numeric"} />

- `5400.seconds.pretty` → `'1.50h'`

</StdlibFn>

<StdlibFn id={"units-minutes"}>

`minutes: duration`

Read this number as an elapsed time in minutes

<StdlibMeta on={"numeric"} />

</StdlibFn>

<StdlibFn id={"units-hours"}>

`hours: duration`

Read this number as an elapsed time in hours

<StdlibMeta on={"numeric"} />

</StdlibFn>

<StdlibFn id={"units-days"}>

`days: duration`

Read this number as an elapsed time in days

<StdlibMeta on={"numeric"} />

</StdlibFn>

<StdlibFn id={"units-pretty_count"}>

`pretty_count: string`

Human-readable text of a count in thousands (K), millions (M), billions (B), trillions (T), or quadrillions (Q), with two decimals unless the value is whole

<StdlibMeta on={"numeric"} engines={"duckdb, trino"} />

- `1500000.pretty_count` → `'1.50M'`

</StdlibFn>

<StdlibFn id={"units-to_data_size"}>

`to_data_size: data_size`

Read text such as 2.5GB or 10 kB as a data size, and text without a unit as bytes. Units are case-sensitive. Other text is an error, and NULL in the try_ form

<StdlibMeta on={"string"} engines={"duckdb, trino"} />

- `'2.5GB'.to_data_size.to_megabytes` → `2560.0`

</StdlibFn>

<StdlibFn id={"units-try_to_data_size"}>

`try_to_data_size: data_size`

The same as to_data_size, but NULL for text that is not a data size

<StdlibMeta on={"string"} engines={"duckdb, trino"} />

- `'5 apples'.try_to_data_size` → `null`

</StdlibFn>

<StdlibFn id={"units-to_duration"}>

`to_duration: duration`

Read text such as 2.5h or 10 ms as an elapsed time; the unit is required and case-sensitive. Other text is an error, and NULL in the try_ form

<StdlibMeta on={"string"} engines={"duckdb, trino"} />

- `'1.5h'.to_duration.to_minutes` → `90.0`

</StdlibFn>

<StdlibFn id={"units-try_to_duration"}>

`try_to_duration: duration`

The same as to_duration, but NULL for text that is not an elapsed time

<StdlibMeta on={"string"} engines={"duckdb, trino"} />

- `'5 apples'.try_to_duration` → `null`

</StdlibFn>

<StdlibFn id={"units-to_count"}>

`to_count: long`

Read text such as 1.5M or 1,234 as a number, rounding to an integer. Suffixes are case-sensitive (K, M, B, T, Q). Other text is an error, and NULL in the try_ form

<StdlibMeta on={"string"} engines={"duckdb, trino"} />

- `'1.5M'.to_count` → `1500000`

</StdlibFn>

<StdlibFn id={"units-try_to_count"}>

`try_to_count: long`

The same as to_count, but NULL for text that is not a count

<StdlibMeta on={"string"} engines={"duckdb, trino"} />

- `'5 apples'.try_to_count` → `null`

</StdlibFn>

<StdlibFn id={"units-to_bytes"}>

`to_bytes: long`

Convert this size to a number of bytes, dropping a fraction

<StdlibMeta on={"data_size"} />

- `'2.5GB'.to_data_size.to_bytes` → `2684354560`

</StdlibFn>

<StdlibFn id={"units-to_kilobytes"}>

`to_kilobytes: double`

Convert this size to a number of kilobytes (1kB is 1024 bytes)

<StdlibMeta on={"data_size"} />

</StdlibFn>

<StdlibFn id={"units-to_megabytes"}>

`to_megabytes: double`

Convert this size to a number of megabytes (1MB is 1024 kB)

<StdlibMeta on={"data_size"} />

</StdlibFn>

<StdlibFn id={"units-to_gigabytes"}>

`to_gigabytes: double`

Convert this size to a number of gigabytes (1GB is 1024 MB)

<StdlibMeta on={"data_size"} />

- `2560.megabytes.to_gigabytes` → `2.5`

</StdlibFn>

<StdlibFn id={"units-to_terabytes"}>

`to_terabytes: double`

Convert this size to a number of terabytes (1TB is 1024 GB)

<StdlibMeta on={"data_size"} />

</StdlibFn>

<StdlibFn id={"units-to_petabytes"}>

`to_petabytes: double`

Convert this size to a number of petabytes (1PB is 1024 TB)

<StdlibMeta on={"data_size"} />

</StdlibFn>

<StdlibFn id={"units-to_nanos"}>

`to_nanos: double`

Convert this elapsed time to a number of nanoseconds

<StdlibMeta on={"duration"} />

</StdlibFn>

<StdlibFn id={"units-to_micros"}>

`to_micros: double`

Convert this elapsed time to a number of microseconds

<StdlibMeta on={"duration"} />

</StdlibFn>

<StdlibFn id={"units-to_millis"}>

`to_millis: double`

Convert this elapsed time to a number of milliseconds

<StdlibMeta on={"duration"} />

- `1.5.seconds.to_millis` → `1500.0`

</StdlibFn>

<StdlibFn id={"units-to_seconds"}>

`to_seconds: double`

Convert this elapsed time to a number of seconds

<StdlibMeta on={"duration"} />

</StdlibFn>

<StdlibFn id={"units-to_minutes"}>

`to_minutes: double`

Convert this elapsed time to a number of minutes

<StdlibMeta on={"duration"} />

- `'2.5h'.to_duration.to_minutes` → `150.0`

</StdlibFn>

<StdlibFn id={"units-to_hours"}>

`to_hours: double`

Convert this elapsed time to a number of hours

<StdlibMeta on={"duration"} />

</StdlibFn>

<StdlibFn id={"units-to_days"}>

`to_days: double`

Convert this elapsed time to a number of days

<StdlibMeta on={"duration"} />

</StdlibFn>

<StdlibFn id={"units-pretty"}>

`pretty: string`

Human-readable text in the largest unit that fits (B, kB, MB, GB, TB, PB; 1kB is 1024 bytes), with two decimals unless the value is whole

<StdlibMeta on={"data_size, duration"} engines={"data_size: duckdb, trino; duration: duckdb, trino"} />

- `1536000.bytes.pretty` → `'1.46MB'`
- `1500.millis.pretty` → `'1.50s'`

</StdlibFn>

## Type Conversion {#conversion}

Cast a value to another type.

<StdlibIndex items={[["conversion-to_string", "to_string"], ["conversion-to_int", "to_int"], ["conversion-to_long", "to_long"], ["conversion-to_float", "to_float"], ["conversion-to_double", "to_double"], ["conversion-to_boolean", "to_boolean"], ["conversion-to_date", "to_date"], ["conversion-to_timestamp", "to_timestamp"], ["conversion-type_of", "type_of"], ["conversion-to_timestamp-2", "to_timestamp(format)"]]} />

<StdlibFn id={"conversion-to_string"}>

`to_string: string`

Cast to a string

<StdlibMeta on={"any, int, long, float, real, double, decimal, boolean, timestamp, null"} engines={"timestamp: duckdb, trino, hive, snowflake, bigquery"} />

- `42.to_string` → `'42'`
- `3.5.to_string` → `'3.5'`
- `true.to_string` → `'true'`
- `'2024-03-15 10:30:45'.to_timestamp.to_string` → `'2024-03-15 10:30:45'`

</StdlibFn>

<StdlibFn id={"conversion-to_int"}>

`to_int: int`

Cast to a 64-bit integer. A fraction is truncated toward zero (2.5 -> 2, -2.5 -> -2), except for a column of an unknown type, which each engine casts its own way. Use round to round

<StdlibMeta on={"any, int, long, float, real, double, decimal, boolean, string, null"} />

- `'42'.to_int` → `42`
- `3.7.to_int` → `3`
- `true.to_int` → `1`

</StdlibFn>

<StdlibFn id={"conversion-to_long"}>

`to_long: long`

Cast to a 64-bit integer. A fraction is truncated toward zero (2.5 -> 2, -2.5 -> -2), except for a column of an unknown type, which each engine casts its own way. Use round to round

<StdlibMeta on={"any, int, long, float, real, double, decimal, boolean, string, null"} />

- `'42'.to_long` → `42`

</StdlibFn>

<StdlibFn id={"conversion-to_float"}>

`to_float: float`

Cast to a 64-bit floating-point number

<StdlibMeta on={"any, int, long, float, real, double, decimal, string, null"} />

- `'1.5'.to_float` → `1.5`

</StdlibFn>

<StdlibFn id={"conversion-to_double"}>

`to_double: double`

Cast to a 64-bit floating-point number

<StdlibMeta on={"any, int, long, float, real, double, decimal, string, null"} />

- `42.to_double` → `42.0`
- `'3.14'.to_double` → `3.14`

</StdlibFn>

<StdlibFn id={"conversion-to_boolean"}>

`to_boolean: boolean`

Cast to boolean. A number is true when it is non-zero, NaN included

<StdlibMeta on={"any, int, long, float, real, double, decimal, string, null"} />

- `'true'.to_boolean` → `true`

</StdlibFn>

<StdlibFn id={"conversion-to_date"}>

`to_date: date`

Cast to the SQL date type

<StdlibMeta on={"any, string, timestamp, null"} />

- `'2024-03-15'.to_date` → `2024-03-15`
- `'2024-03-15 10:30:45'.to_timestamp.to_date` → `2024-03-15`

</StdlibFn>

<StdlibFn id={"conversion-to_timestamp"}>

`to_timestamp: timestamp`

Cast to the SQL timestamp type

<StdlibMeta on={"any, string, null"} />

- `'2024-03-15 10:30:00'.to_timestamp` → `2024-03-15 10:30:00`

</StdlibFn>

<StdlibFn id={"conversion-type_of"}>

`type_of: string`

Name of the runtime type of this value

<StdlibMeta on={"any"} />

- `'2024-03-15'.type_of` → `'VARCHAR'`

</StdlibFn>

<StdlibFn id={"conversion-to_timestamp-2"}>

`to_timestamp(format: string): timestamp`

Parse the string as a timestamp with strftime codes (e.g. '%Y-%m-%d %H:%M:%S'); the whole string must match. try_to_timestamp returns NULL where to_timestamp fails

<StdlibMeta on={"string"} engines={"duckdb, trino, bigquery"} />

- `'2024/03/15 10:30'.to_timestamp('%Y/%m/%d %H:%M')` → `2024-03-15 10:30:00`

</StdlibFn>

## Comparison and Null Handling {#comparison}

Range and set membership tests, and functions that handle null values.

<StdlibIndex items={[["comparison-is_null", "is_null"], ["comparison-is_not_null", "is_not_null"], ["comparison-or_else", "or_else(other)"], ["comparison-null_if", "null_if(v)"], ["comparison-in", "in(v)"], ["comparison-not_in", "not_in(v)"], ["comparison-between", "between(l, r)"]]} />

<StdlibFn id={"comparison-is_null"}>

`is_null: boolean`

True if this value is null

<StdlibMeta on={"any"} />

- `from [[1], [null]] as t(x) select x.is_null` → `false, true`

</StdlibFn>

<StdlibFn id={"comparison-is_not_null"}>

`is_not_null: boolean`

True if this value is not null

<StdlibMeta on={"any"} />

- `from [[1], [null]] as t(x) select x.is_not_null` → `true, false`

</StdlibFn>

<StdlibFn id={"comparison-or_else"}>

`or_else(other: T): T`

Return the other value if this value is null (SQL coalesce)

<StdlibMeta on={"T: any, int, long, float, real, double, decimal, boolean, string, date, timestamp"} />

- `from [[1], [null]] as t(x) select x.or_else(0)` → `1, 0`
- `from [['a'], [null]] as t(s) select s.or_else('-')` → `'a', '-'`

</StdlibFn>

<StdlibFn id={"comparison-null_if"}>

`null_if(v: any): any`

Return null if this value equals the given value (SQL nullif)

<StdlibMeta on={"any, int, long, float, real, double, decimal, boolean, string, date, timestamp"} />

- `from [[0], [5]] as t(x) select x.null_if(0)` → `null, 5`

</StdlibFn>

<StdlibFn id={"comparison-in"}>

`in(v: any*): boolean`

True if this value equals one of the given values (SQL in)

<StdlibMeta on={"numeric, string"} />

- `2.in(1, 2, 3)` → `true`
- `'b'.in('a', 'b', 'c')` → `true`

</StdlibFn>

<StdlibFn id={"comparison-not_in"}>

`not_in(v: any*): boolean`

True if this value equals none of the given values (SQL not in)

<StdlibMeta on={"numeric, string"} />

- `5.not_in(1, 2, 3)` → `true`
- `'d'.not_in('a', 'b', 'c')` → `true`

</StdlibFn>

<StdlibFn id={"comparison-between"}>

`between(l: T, r: T): boolean`

True if this value is between l and r, both inclusive (SQL between)

<StdlibMeta on={"T: int, long, float, real, double, decimal, date, timestamp"} />

- `5.between(1, 10)` → `true`
- `'2024-03-15'.to_date.between('2024-01-01'.to_date, '2024-12-31'.to_date)` → `true`

</StdlibFn>

## Aggregate {#aggregate}

Aggregate the values of a column after `group by`, or of the whole table with `agg`.

<StdlibIndex items={[["aggregate-count", "count"], ["aggregate-count_distinct", "count_distinct"], ["aggregate-count_if", "count_if(cond)"], ["aggregate-count_approx_distinct", "count_approx_distinct"], ["aggregate-arbitrary", "arbitrary"], ["aggregate-any", "any"], ["aggregate-first", "first"], ["aggregate-last", "last"], ["aggregate-min", "min"], ["aggregate-max", "max"], ["aggregate-min_by", "min_by(expr)"], ["aggregate-max_by", "max_by(expr)"], ["aggregate-map_agg", "map_agg(value)"], ["aggregate-to_array", "to_array"], ["aggregate-to_array-2", "to_array(order_by)"], ["aggregate-bool_and", "bool_and"], ["aggregate-bool_or", "bool_or"], ["aggregate-string_agg", "string_agg(separator)"], ["aggregate-sum", "sum"], ["aggregate-avg", "avg"], ["aggregate-median", "median"], ["aggregate-bit_and", "bit_and"], ["aggregate-bit_or", "bit_or"], ["aggregate-bit_xor", "bit_xor"], ["aggregate-approx_quantile", "approx_quantile(pos)"]]} />

<StdlibFn id={"aggregate-count"}>

`count: int`

Number of values that are not NULL; `_.count` counts rows

<StdlibMeta on={"array"} />

- `from [[1], [2], [null]] as t(x) agg x.count` → `2`

</StdlibFn>

<StdlibFn id={"aggregate-count_distinct"}>

`count_distinct: int`

Number of distinct values that are not NULL

<StdlibMeta on={"array"} />

- `from [[1], [2], [2]] as t(x) agg x.count_distinct` → `2`

</StdlibFn>

<StdlibFn id={"aggregate-count_if"}>

`count_if(cond: boolean): int`

Number of rows where the condition is true

<StdlibMeta on={"array"} />

- `from [[1], [2], [3]] as t(x) agg x.count_if(x > 1)` → `2`

</StdlibFn>

<StdlibFn id={"aggregate-count_approx_distinct"}>

`count_approx_distinct: int`

Fast and memory-efficient approximate counting of distinct elements

<StdlibMeta on={"array"} engines={"trino, duckdb, snowflake, bigquery, hive"} />

- `from [[1], [2], [2]] as t(x) agg x.count_approx_distinct` → `2`

</StdlibFn>

<StdlibFn id={"aggregate-arbitrary"}>

`arbitrary: A`

Any non-NULL value of the group, or NULL when all are NULL

<StdlibMeta on={"array"} />

- `from [[7], [7]] as t(x) agg x.arbitrary` → `7`

</StdlibFn>

<StdlibFn id={"aggregate-any"}>

`any: A`

Any non-NULL value of the group, or NULL when all are NULL

<StdlibMeta on={"array"} />

- `from [[7], [7]] as t(x) agg x.any` → `7`

</StdlibFn>

<StdlibFn id={"aggregate-first"}>

`first: A`

Value of the first row of the group, which may be NULL. The rows are in the order of an `order by` before the `group by`, and otherwise in any order

<StdlibMeta on={"array"} engines={"duckdb, trino"} />

- `from [['b', 2], ['a', 1]] as t(s, n) order by n agg s.first` → `'a'`

</StdlibFn>

<StdlibFn id={"aggregate-last"}>

`last: A`

Value of the last row of the group, which may be NULL. The rows are in the order of an `order by` before the `group by`, and otherwise in any order

<StdlibMeta on={"array"} engines={"duckdb, trino"} />

- `from [['b', 2], ['a', 1]] as t(s, n) order by n agg s.last` → `'b'`

</StdlibFn>

<StdlibFn id={"aggregate-min"}>

`min: A`

Smallest value

<StdlibMeta on={"array"} />

- `from [[3], [1], [2]] as t(x) agg x.min` → `1`

</StdlibFn>

<StdlibFn id={"aggregate-max"}>

`max: A`

Largest value

<StdlibMeta on={"array"} />

- `from [[3], [1], [2]] as t(x) agg x.max` → `3`

</StdlibFn>

<StdlibFn id={"aggregate-min_by"}>

`min_by(expr: sql): A`

Value of this column at the row where the given expression is smallest, skipping rows where either is NULL. Trino skips only NULLs of the expression

<StdlibMeta on={"array"} />

- `from [['a', 3], ['b', 1]] as t(name, score) agg name.min_by(score)` → `'b'`

</StdlibFn>

<StdlibFn id={"aggregate-max_by"}>

`max_by(expr: sql): A`

Value of this column at the row where the given expression is largest, skipping rows where either is NULL. Trino skips only NULLs of the expression

<StdlibMeta on={"array"} />

- `from [['a', 3], ['b', 1]] as t(name, score) agg name.max_by(score)` → `'a'`

</StdlibFn>

<StdlibFn id={"aggregate-map_agg"}>

`map_agg(value: sql): map[A,any]`

Map each grouped key (this column) to the value of the same row, e.g. key.map_agg(value). Rows with a NULL key are skipped; NULL values are kept; a group with no key gives NULL. Keys must be unique: a duplicate is an error on DuckDB and the engine, while Trino keeps one value. Use a column as the key: DuckDB's variant repeats the key expression

<StdlibMeta on={"array"} engines={"duckdb, trino"} />

- `from [['a', 1], ['b', 2]] as t(k, v) agg k.map_agg(v)` → `{'a': 1, 'b': 2}`

</StdlibFn>

<StdlibFn id={"aggregate-to_array"}>

`to_array: array[A]`

Collect the values of the group into an array. Hive skips NULLs

<StdlibMeta on={"array"} />

- `from [['a', 1], ['a', 2], ['b', 3]] as t(g, x) group by g agg x.to_array order by g` → `('a', [1, 2]), ('b', [3])`

</StdlibFn>

<StdlibFn id={"aggregate-to_array-2"}>

`to_array(order_by: sql): array[A]`

Collect the values in ascending order of the given key, e.g. item.to_array(ts). Rows with equal keys may come in any order

<StdlibMeta on={"array"} engines={"duckdb, trino, snowflake, bigquery"} />

- `from [['b', 2], ['a', 1]] as t(s, k) agg s.to_array(k)` → `['a', 'b']`

</StdlibFn>

<StdlibFn id={"aggregate-bool_and"}>

`bool_and: boolean`

True if every value of the group is true

<StdlibMeta on={"array"} />

- `from [[true], [false]] as t(b) agg b.bool_and` → `false`

</StdlibFn>

<StdlibFn id={"aggregate-bool_or"}>

`bool_or: boolean`

True if any value of the group is true

<StdlibMeta on={"array"} />

- `from [[true], [false]] as t(b) agg b.bool_or` → `true`

</StdlibFn>

<StdlibFn id={"aggregate-string_agg"}>

`string_agg(separator: string): string`

Concatenate grouped string values with the separator, skipping NULLs. NULL when all are NULL

<StdlibMeta on={"array"} engines={"duckdb, trino, hive, snowflake, bigquery"} />

- `from [['a'], ['b']] as t(s) agg s.string_agg(',')` → `'a,b'`

</StdlibFn>

<StdlibFn id={"aggregate-sum"}>

`sum: A`

Sum of the values

<StdlibMeta on={"array"} />

- `from [[1], [2], [3]] as t(x) agg x.sum` → `6`

</StdlibFn>

<StdlibFn id={"aggregate-avg"}>

`avg: A`

Average of the values

<StdlibMeta on={"array"} />

- `from [[1], [2], [3], [4]] as t(x) agg x.avg` → `2.5`

</StdlibFn>

<StdlibFn id={"aggregate-median"}>

`median: A`

Median of the values (approximate on Trino and BigQuery)

<StdlibMeta on={"array"} />

- `from [[1], [2], [10]] as t(x) agg x.median` → `2.0`

</StdlibFn>

<StdlibFn id={"aggregate-bit_and"}>

`bit_and: A`

Bitwise AND of the integer values

<StdlibMeta on={"array"} engines={"duckdb, trino, snowflake, bigquery"} />

- `from [[12], [10]] as t(x) agg x.bit_and` → `8`

</StdlibFn>

<StdlibFn id={"aggregate-bit_or"}>

`bit_or: A`

Bitwise OR of the integer values

<StdlibMeta on={"array"} engines={"duckdb, trino, snowflake, bigquery"} />

- `from [[12], [10]] as t(x) agg x.bit_or` → `14`

</StdlibFn>

<StdlibFn id={"aggregate-bit_xor"}>

`bit_xor: A`

Bitwise XOR of the integer values

<StdlibMeta on={"array"} engines={"duckdb, trino, snowflake, bigquery"} />

- `from [[12], [10]] as t(x) agg x.bit_xor` → `6`

</StdlibFn>

<StdlibFn id={"aggregate-approx_quantile"}>

`approx_quantile(pos: double): A`

Approximate value at the given quantile position from 0 to 1, such as 0.95 for the 95th percentile

<StdlibMeta on={"array"} engines={"trino, duckdb, hive, snowflake, bigquery"} />

- `from [[1], [2], [3], [4], [5]] as t(x) agg x.approx_quantile(0.5)` → `3`

</StdlibFn>

## Statistical Aggregate {#statistical-aggregate}

Variance, correlation, and regression of a column's values, used like other aggregates.

<StdlibIndex items={[["statistical-aggregate-variance", "variance"], ["statistical-aggregate-stddev", "stddev"], ["statistical-aggregate-stddev_pop", "stddev_pop"], ["statistical-aggregate-stddev_samp", "stddev_samp"], ["statistical-aggregate-var_pop", "var_pop"], ["statistical-aggregate-var_samp", "var_samp"], ["statistical-aggregate-corr", "corr(x)"], ["statistical-aggregate-covar_pop", "covar_pop(x)"], ["statistical-aggregate-covar_samp", "covar_samp(x)"], ["statistical-aggregate-regr_slope", "regr_slope(x)"], ["statistical-aggregate-regr_intercept", "regr_intercept(x)"], ["statistical-aggregate-regr_r2", "regr_r2(x)"], ["statistical-aggregate-regr_count", "regr_count(x)"], ["statistical-aggregate-kurtosis", "kurtosis"], ["statistical-aggregate-skewness", "skewness"]]} />

<StdlibFn id={"statistical-aggregate-variance"}>

`variance: A`

Sample variance

<StdlibMeta on={"array"} />

- `from [[1], [2], [3], [4]] as t(x) agg x.variance` → `1.666667`

</StdlibFn>

<StdlibFn id={"statistical-aggregate-stddev"}>

`stddev: A`

Sample standard deviation

<StdlibMeta on={"array"} />

- `from [[1], [2], [3], [4]] as t(x) agg x.stddev` → `1.290994`

</StdlibFn>

<StdlibFn id={"statistical-aggregate-stddev_pop"}>

`stddev_pop: A`

Population standard deviation

<StdlibMeta on={"array"} />

- `from [[1], [2], [3], [4]] as t(x) agg x.stddev_pop` → `1.118034`

</StdlibFn>

<StdlibFn id={"statistical-aggregate-stddev_samp"}>

`stddev_samp: A`

Sample standard deviation

<StdlibMeta on={"array"} />

- `from [[1], [2], [3], [4]] as t(x) agg x.stddev_samp` → `1.290994`

</StdlibFn>

<StdlibFn id={"statistical-aggregate-var_pop"}>

`var_pop: A`

Population variance

<StdlibMeta on={"array"} />

- `from [[1], [2], [3], [4]] as t(x) agg x.var_pop` → `1.25`

</StdlibFn>

<StdlibFn id={"statistical-aggregate-var_samp"}>

`var_samp: A`

Sample variance

<StdlibMeta on={"array"} />

- `from [[1], [2], [3], [4]] as t(x) agg x.var_samp` → `1.666667`

</StdlibFn>

<StdlibFn id={"statistical-aggregate-corr"}>

`corr(x: sql): double`

Correlation coefficient of (this, x) pairs, skipping pairs with a NULL

<StdlibMeta on={"array"} />

- `from [[1, 2], [2, 4], [3, 7]] as t(x, y) agg y.corr(x)` → `0.993399`

</StdlibFn>

<StdlibFn id={"statistical-aggregate-covar_pop"}>

`covar_pop(x: sql): double`

Population covariance of (this, x) pairs, skipping pairs with a NULL

<StdlibMeta on={"array"} />

- `from [[1, 2], [2, 4], [3, 7]] as t(x, y) agg y.covar_pop(x)` → `1.666667`

</StdlibFn>

<StdlibFn id={"statistical-aggregate-covar_samp"}>

`covar_samp(x: sql): double`

Sample covariance of (this, x) pairs, skipping pairs with a NULL

<StdlibMeta on={"array"} />

- `from [[1, 2], [2, 4], [3, 7]] as t(x, y) agg y.covar_samp(x)` → `2.5`

</StdlibFn>

<StdlibFn id={"statistical-aggregate-regr_slope"}>

`regr_slope(x: sql): double`

Slope of the least-squares line of this (dependent) over x (independent), skipping pairs with a NULL

<StdlibMeta on={"array"} engines={"duckdb, trino, hive, snowflake"} />

- `from [[1, 2], [2, 4], [3, 6]] as t(x, y) agg y.regr_slope(x)` → `2.0`

</StdlibFn>

<StdlibFn id={"statistical-aggregate-regr_intercept"}>

`regr_intercept(x: sql): double`

Intercept of the least-squares line of this (dependent) over x (independent), skipping pairs with a NULL

<StdlibMeta on={"array"} engines={"duckdb, trino, hive, snowflake"} />

- `from [[1, 3], [2, 5], [3, 7]] as t(x, y) agg y.regr_intercept(x)` → `1.0`

</StdlibFn>

<StdlibFn id={"statistical-aggregate-regr_r2"}>

`regr_r2(x: sql): double`

Coefficient of determination of the least-squares line of this over x

<StdlibMeta on={"array"} engines={"duckdb, hive, snowflake"} />

- `from [[1, 2], [2, 4], [3, 7]] as t(x, y) agg y.regr_r2(x)` → `0.986842`

</StdlibFn>

<StdlibFn id={"statistical-aggregate-regr_count"}>

`regr_count(x: sql): long`

Number of (this, x) pairs with no NULL

<StdlibMeta on={"array"} engines={"duckdb, trino, hive, snowflake"} />

- `from [[1, 2], [2, null], [3, 7]] as t(x, y) agg y.regr_count(x)` → `2`

</StdlibFn>

<StdlibFn id={"statistical-aggregate-kurtosis"}>

`kurtosis: double`

Sample excess kurtosis (NULL for fewer than 4 values)

<StdlibMeta on={"array"} engines={"duckdb, trino, snowflake"} />

- `from [[1], [2], [3], [10]] as t(x) agg x.kurtosis` → `3.228`

</StdlibFn>

<StdlibFn id={"statistical-aggregate-skewness"}>

`skewness: double`

Sample skewness (NULL for fewer than 3 values)

<StdlibMeta on={"array"} engines={"duckdb, trino, snowflake"} />

- `from [[1], [2], [3], [10]] as t(x) agg x.skewness` → `1.763633`

</StdlibFn>

## Window {#window}

Ranking and offset functions, used with an `over(...)` clause.

<StdlibIndex items={[["window-lag", "lag"], ["window-lag", "lag(offset)"], ["window-lag", "lag(offset, default)"], ["window-lead", "lead"], ["window-lead", "lead(offset)"], ["window-lead", "lead(offset, default)"], ["window-first_value", "first_value"], ["window-last_value", "last_value"], ["window-nth_value", "nth_value(n)"], ["window-row_number", "row_number"], ["window-rank", "rank"], ["window-dense_rank", "dense_rank"], ["window-percent_rank", "percent_rank"], ["window-cume_dist", "cume_dist"], ["window-ntile", "ntile(n)"]]} />

<StdlibFn id={"window-lag"}>

`lag: A`<br/>`lag(offset: int): A`<br/>`lag(offset: int, default: any): A`

Value of the column at a preceding row of the window

<StdlibMeta on={"array"} />

- `from [[10], [20], [30]] as t(x) select x.lag over (order by x)` → `null, 10, 20`
- `from [[10], [20], [30]] as t(x) select x.lag(2) over (order by x)` → `null, null, 10`
- `from [[10], [20], [30]] as t(x) select x.lag(1, 0) over (order by x)` → `0, 10, 20`

</StdlibFn>

<StdlibFn id={"window-lead"}>

`lead: A`<br/>`lead(offset: int): A`<br/>`lead(offset: int, default: any): A`

Value of the column at a following row of the window

<StdlibMeta on={"array"} />

- `from [[10], [20], [30]] as t(x) select x.lead over (order by x)` → `20, 30, null`
- `from [[10], [20], [30]] as t(x) select x.lead(2) over (order by x)` → `30, null, null`
- `from [[10], [20], [30]] as t(x) select x.lead(1, 0) over (order by x)` → `20, 30, 0`

</StdlibFn>

<StdlibFn id={"window-first_value"}>

`first_value: A`

First value of the window

<StdlibMeta on={"array"} />

- `from [[10], [20], [30]] as t(x) select x.first_value over (order by x)` → `10, 10, 10`

</StdlibFn>

<StdlibFn id={"window-last_value"}>

`last_value: A`

Last value of the window

<StdlibMeta on={"array"} />

- `from [[10], [20], [30]] as t(x) select x.last_value over (order by x rows [,])` → `30, 30, 30`

</StdlibFn>

<StdlibFn id={"window-nth_value"}>

`nth_value(n: int): A`

Value at the n-th row (1-origin) of the window

<StdlibMeta on={"array"} />

- `from [[10], [20], [30]] as t(x) select x.nth_value(2) over (order by x)` → `null, 20, 20`

</StdlibFn>

<StdlibFn id={"window-row_number"}>

`row_number: long`

Sequential row number within the window (1, 2, 3, ...)

- `from [['a'], ['b'], ['c']] as t(x) select row_number() over (order by x)` → `1, 2, 3`

</StdlibFn>

<StdlibFn id={"window-rank"}>

`rank: long`

Rank with gaps after ties (1, 1, 3, ...)

- `from [[10], [10], [20]] as t(x) select rank() over (order by x)` → `1, 1, 3`

</StdlibFn>

<StdlibFn id={"window-dense_rank"}>

`dense_rank: long`

Rank without gaps after ties (1, 1, 2, ...)

- `from [[10], [10], [20]] as t(x) select dense_rank() over (order by x)` → `1, 1, 2`

</StdlibFn>

<StdlibFn id={"window-percent_rank"}>

`percent_rank: double`

Relative rank in [0, 1]: (rank - 1) / (rows - 1)

- `from [[10], [20], [30]] as t(x) select percent_rank() over (order by x)` → `0.0, 0.5, 1.0`

</StdlibFn>

<StdlibFn id={"window-cume_dist"}>

`cume_dist: double`

Cumulative distribution in (0, 1]: rows preceding or peer / rows

- `from [[10], [20], [20], [30]] as t(x) select cume_dist() over (order by x)` → `0.25, 0.75, 0.75, 1.0`

</StdlibFn>

<StdlibFn id={"window-ntile"}>

`ntile(n: int): long`

Bucket number when the window is divided into n groups

- `from [[1], [2], [3], [4]] as t(x) select ntile(2) over (order by x)` → `1, 1, 2, 2`

</StdlibFn>

## Array {#array}

Functions of array values.

<StdlibIndex items={[["array-length", "length"], ["array-size", "size"], ["array-get", "get(index)"], ["array-exclude", "exclude(arr)"], ["array-exists", "exists"], ["array-not_exists", "not_exists"], ["array-contains", "contains(elem)"], ["array-mk_string", "mk_string"], ["array-mk_string-2", "mk_string(separator)"], ["array-distinct", "distinct"], ["array-flatten", "flatten"], ["array-sort", "sort"], ["array-reverse", "reverse"], ["array-index_of", "index_of(elem)"], ["array-concat", "concat(other)"], ["array-transform", "transform(f)"], ["array-filter", "filter(f)"], ["array-reduce", "reduce(f)"], ["array-reduce-2", "reduce(init, f)"], ["array-exists-2", "exists(f)"], ["array-forall", "forall(f)"], ["array-zip_with", "zip_with(other, f)"], ["array-euclidean_distance", "euclidean_distance(other)"], ["array-inner_product", "inner_product(other)"], ["array-cosine_similarity", "cosine_similarity(other)"], ["array-cosine_distance", "cosine_distance(other)"], ["array-range", "range(start, stop)"], ["array-range-2", "range(start, stop, step)"]]} />

<StdlibFn id={"array-length"}>

`length: int`

Number of elements

<StdlibMeta on={"array"} engines={"duckdb, trino, hive, snowflake, bigquery"} />

- `[1, 2, 3].length` → `3`

</StdlibFn>

<StdlibFn id={"array-size"}>

`size: int`

Number of elements

<StdlibMeta on={"array"} engines={"duckdb, trino, hive, snowflake, bigquery"} />

- `[1, 2, 3].size` → `3`

</StdlibFn>

<StdlibFn id={"array-get"}>

`get(index: int): A`

Element at the 1-origin index, the same as a[index]

<StdlibMeta on={"array"} />

- `['a', 'b', 'c'].get(2)` → `'b'`

</StdlibFn>

<StdlibFn id={"array-exclude"}>

`exclude(arr: sql): array[A]`

The elements that are not in the given array, without NULLs. Duplicates stay. Hive keeps NULLs and removes duplicates

<StdlibMeta on={"array"} />

- `[1, 2, 3, 4].exclude([2, 4])` → `[1, 3]`

</StdlibFn>

<StdlibFn id={"array-exists"}>

`exists: boolean`

True if the lambda is true for some element, e.g. [1, 5].exists(x -> x > 3). False for an empty array. When no element gives true and some give NULL, the result is NULL, as SQL `or`

<StdlibMeta on={"array"} />

</StdlibFn>

<StdlibFn id={"array-not_exists"}>

`not_exists: boolean`

<StdlibMeta on={"array"} />

</StdlibFn>

<StdlibFn id={"array-contains"}>

`contains(elem: A): boolean`

True if the array contains the given element

<StdlibMeta on={"array"} />

- `[1, 2, 3].contains(2)` → `true`

</StdlibFn>

<StdlibFn id={"array-mk_string"}>

`mk_string: string`

Concatenate the array elements into a string without a separator

<StdlibMeta on={"array"} engines={"duckdb, trino, hive, snowflake, bigquery"} />

- `['a', 'b', 'c'].mk_string` → `'abc'`

</StdlibFn>

<StdlibFn id={"array-mk_string-2"}>

`mk_string(separator: string): string`

Concatenate the array elements into a string with the separator

<StdlibMeta on={"array"} engines={"duckdb, trino, hive, snowflake, bigquery"} />

- `['a', 'b', 'c'].mk_string(', ')` → `'a, b, c'`

</StdlibFn>

<StdlibFn id={"array-distinct"}>

`distinct: array[A]`

Remove duplicate elements and NULLs. Hive keeps one NULL

<StdlibMeta on={"array"} />

- `[3, 1, 3, 2].distinct.sort` → `[1, 2, 3]`

</StdlibFn>

<StdlibFn id={"array-flatten"}>

`flatten: A`

Flatten an array of arrays into a single array

<StdlibMeta on={"array"} />

</StdlibFn>

<StdlibFn id={"array-sort"}>

`sort: array[A]`

Sort the elements in ascending order. NULLs come last, and first on Hive

<StdlibMeta on={"array"} engines={"duckdb, trino, hive, snowflake"} />

- `[3, 1, 2].sort` → `[1, 2, 3]`

</StdlibFn>

<StdlibFn id={"array-reverse"}>

`reverse: array[A]`

Reverse the order of the elements

<StdlibMeta on={"array"} engines={"duckdb, trino, snowflake, bigquery"} />

- `[1, 2, 3].reverse` → `[3, 2, 1]`

</StdlibFn>

<StdlibFn id={"array-index_of"}>

`index_of(elem: A): int`

1-origin position of the first occurrence of the element (0 if not found), and NULL for a NULL array or element

<StdlibMeta on={"array"} engines={"duckdb, trino, snowflake"} />

- `['a', 'b', 'c'].index_of('b')` → `2`

</StdlibFn>

<StdlibFn id={"array-concat"}>

`concat(other: any): array[A]`

Concatenate the other array after this array

<StdlibMeta on={"array"} engines={"duckdb, trino, snowflake, bigquery"} />

- `[1, 2].concat([3, 4])` → `[1, 2, 3, 4]`

</StdlibFn>

<StdlibFn id={"array-transform"}>

`transform(f: sql): array[any]`

Apply the lambda to each element

<StdlibMeta on={"array"} engines={"duckdb, trino"} />

- `[1, 2, 3].transform(x -> x * 10)` → `[10, 20, 30]`

</StdlibFn>

<StdlibFn id={"array-filter"}>

`filter(f: sql): array[A]`

Keep the elements for which the lambda returns true

<StdlibMeta on={"array"} engines={"duckdb, trino"} />

- `[1, 2, 3, 4].filter(x -> x % 2 = 0)` → `[2, 4]`

</StdlibFn>

<StdlibFn id={"array-reduce"}>

`reduce(f: sql): A`

Fold the elements from the first one with a two-argument lambda (acc, x) -> ..., e.g. [1, 2, 3].reduce((a, b) -> a + b) = 6. An empty array is an error

<StdlibMeta on={"array"} engines={"duckdb, trino"} />

- `[1, 2, 3, 4].reduce((a, b) -> a + b)` → `10`

</StdlibFn>

<StdlibFn id={"array-reduce-2"}>

`reduce(init: any, f: sql): any`

Fold the elements from an initial value with (acc, x) -> ..., e.g. [1, 2, 3].reduce(10, (acc, x) -> acc + x) = 16. An empty array gives the initial value

<StdlibMeta on={"array"} engines={"duckdb, trino"} />

- `[1, 2, 3].reduce(100, (acc, x) -> acc + x)` → `106`

</StdlibFn>

<StdlibFn id={"array-exists-2"}>

`exists(f: sql): boolean`

True if the lambda is true for some element, e.g. [1, 5].exists(x -> x > 3). False for an empty array. When no element gives true and some give NULL, the result is NULL, as SQL `or`

<StdlibMeta on={"array"} engines={"duckdb, trino"} />

- `[1, 2, 3].exists(x -> x > 2)` → `true`

</StdlibFn>

<StdlibFn id={"array-forall"}>

`forall(f: sql): boolean`

True if the lambda is true for every element, e.g. [1, 5].forall(x -> x > 0). True for an empty array. When no element gives false and some give NULL, the result is NULL, as SQL `and`

<StdlibMeta on={"array"} engines={"duckdb, trino"} />

- `[1, 2, 3].forall(x -> x > 0)` → `true`

</StdlibFn>

<StdlibFn id={"array-zip_with"}>

`zip_with(other: any, f: sql): array[any]`

Combine the elements at the same position with a two-argument lambda, e.g. [1, 2].zip_with([10, 20], (x, y) -> x + y) = [11, 22]. The shorter array is padded with NULL, and a NULL array gives NULL

<StdlibMeta on={"array"} engines={"duckdb, trino, wvlet"} />

- `[1, 2].zip_with([10, 20], (a, b) -> a + b)` → `[11, 22]`

</StdlibFn>

<StdlibFn id={"array-euclidean_distance"}>

`euclidean_distance(other: any): double`

Euclidean (L2) distance to the other vector

<StdlibMeta on={"array"} engines={"duckdb, wvlet, trino"} />

- `[1.0, 2.0].euclidean_distance([4.0, 6.0])` → `5.0`

</StdlibFn>

<StdlibFn id={"array-inner_product"}>

`inner_product(other: any): double`

Inner (dot) product with the other vector. A larger one means nearer

<StdlibMeta on={"array"} engines={"duckdb, wvlet, trino"} />

- `[1.0, 2.0].inner_product([3.0, 4.0])` → `11.0`

</StdlibFn>

<StdlibFn id={"array-cosine_similarity"}>

`cosine_similarity(other: any): double`

Cosine similarity to the other vector: 1 for the same direction, 0 for orthogonal vectors, and -1 for opposite ones. NaN when a vector is all zeros (an error on Trino)

<StdlibMeta on={"array"} engines={"duckdb, wvlet, trino"} />

- `[1.0, 0.0].cosine_similarity([1.0, 1.0]).round(4)` → `0.7071`

</StdlibFn>

<StdlibFn id={"array-cosine_distance"}>

`cosine_distance(other: any): double`

Cosine distance to the other vector, 1 - cosine_similarity: 0 for the same direction, up to 2. NaN when a vector is all zeros (an error on Trino)

<StdlibMeta on={"array"} engines={"duckdb, wvlet, trino"} />

- `[1.0, 0.0].cosine_distance([0.0, 1.0])` → `1.0`

</StdlibFn>

<StdlibFn id={"array-range"}>

`range(start: long, stop: long): array[long]`

Integers from start (inclusive) to stop (exclusive), e.g. range(1, 4) = [1, 2, 3]. An empty array when stop \<= start. Trino limits a range to 10000 elements

<StdlibMeta engines={"duckdb, trino"} />

- `range(1, 5)` → `[1, 2, 3, 4]`

</StdlibFn>

<StdlibFn id={"array-range-2"}>

`range(start: long, stop: long, step: long): array[long]`

Integers from start (inclusive) to stop (exclusive) in increments of step, e.g. range(0, 10, 3) = [0, 3, 6, 9] and range(3, 0, -1) = [3, 2, 1]. A step of 0 is an error on DuckDB and yields an empty array on Trino

<StdlibMeta engines={"duckdb, trino"} />

- `range(0, 10, 3)` → `[0, 3, 6, 9]`

</StdlibFn>

## Map {#map}

Functions of map values.

<StdlibIndex items={[["map-size", "size"], ["map-keys", "keys"], ["map-values", "values"], ["map-contains_key", "contains_key(key)"], ["map-get", "get(key)"]]} />

<StdlibFn id={"map-size"}>

`size: int`

Number of entries in the map

<StdlibMeta on={"map"} />

- `map {"a": 1, "b": 2}.size` → `2`

</StdlibFn>

<StdlibFn id={"map-keys"}>

`keys: array[K]`

Keys of the map as an array

<StdlibMeta on={"map"} />

- `map {"a": 1, "b": 2}.keys` → `['a', 'b']`

</StdlibFn>

<StdlibFn id={"map-values"}>

`values: array[V]`

Values of the map as an array

<StdlibMeta on={"map"} />

- `map {"a": 1, "b": 2}.values` → `[1, 2]`

</StdlibFn>

<StdlibFn id={"map-contains_key"}>

`contains_key(key: K): boolean`

True if the map contains the given key

<StdlibMeta on={"map"} />

- `map {"a": 1, "b": 2}.contains_key("a")` → `true`

</StdlibFn>

<StdlibFn id={"map-get"}>

`get(key: K): V`

The value for the given key, or null if the key is absent

<StdlibMeta on={"map"} engines={"duckdb, trino, hive, snowflake"} />

- `map {"a": 1, "b": 2}.get("b")` → `2`

</StdlibFn>

## JSON {#json}

Read values from JSON text and convert values to JSON.

<StdlibIndex items={[["json-to_json", "to_json"], ["json-json_extract", "json_extract(path)"], ["json-json_extract_string", "json_extract_string(path)"]]} />

<StdlibFn id={"json-to_json"}>

`to_json: json`

Convert to a JSON value. Engines write the text of a timestamp in their own way

<StdlibMeta on={"any"} engines={"duckdb, trino"} />

- `42.to_json` → `'42'`
- `'blue whale'.to_json` → `'"blue whale"'`
- `[1, 2, 3].to_json` → `'[1,2,3]'`

</StdlibFn>

<StdlibFn id={"json-json_extract"}>

`json_extract(path: string): json`

Extract the JSON value at the JSONPath expression (e.g. '$.store.book')

<StdlibMeta on={"string, json"} engines={"string: duckdb, trino, hive, snowflake, bigquery"} />

- `from [['{"a": {"b": 1}}']] as t(j) select j.json_extract('$.a')` → `'{"b":1}'`
- `from [['{"a": [1, 2]}']] as t(j) select j.json_extract('$.a').json_extract('$[1]')` → `'2'`

</StdlibFn>

<StdlibFn id={"json-json_extract_string"}>

`json_extract_string(path: string): string`

Extract the value at the JSONPath expression as a plain string

<StdlibMeta on={"string, json"} engines={"string: duckdb, trino, hive, snowflake, bigquery; json: duckdb, trino, bigquery, hive"} />

- `'{"name": "Ada", "age": 36}'.json_extract_string('$.name')` → `'Ada'`
- `from [['{"a": {"b": "x"}}']] as t(j) select j.json_extract('$.a').json_extract_string('$.b')` → `'x'`

</StdlibFn>

## Hashing, Encoding, and IDs {#encoding}

Hash and encode values, and generate unique identifiers.

<StdlibIndex items={[["encoding-to_big_endian_64", "to_big_endian_64"], ["encoding-md5", "md5"], ["encoding-sha256", "sha256"], ["encoding-sha1", "sha1"], ["encoding-to_base64", "to_base64"], ["encoding-from_base64", "from_base64"], ["encoding-to_hex", "to_hex"], ["encoding-from_hex", "from_hex"], ["encoding-to_uuid", "to_uuid"], ["encoding-url_encode", "url_encode"], ["encoding-url_decode", "url_decode"], ["encoding-to_utf8", "to_utf8"], ["encoding-from_base62", "from_base62"], ["encoding-length", "length"], ["encoding-substring", "substring(start, length)"], ["encoding-to_base64url", "to_base64url"], ["encoding-from_big_endian_64", "from_big_endian_64"], ["encoding-to_utf8_string", "to_utf8_string"], ["encoding-to_base62", "to_base62"], ["encoding-to_utf8-2", "to_utf8(s)"], ["encoding-from_hex-2", "from_hex(s)"], ["encoding-from_big_endian_64-2", "from_big_endian_64(b)"], ["encoding-to_big_endian_64-2", "to_big_endian_64(n)"], ["encoding-to_base64url-2", "to_base64url(b)"], ["encoding-ulid_string", "ulid_string"], ["encoding-uuid", "uuid"], ["encoding-uuidv7", "uuidv7"], ["encoding-nanoid", "nanoid"], ["encoding-nanoid", "nanoid(size)"], ["encoding-nanoid", "nanoid(size, alphabet)"]]} />

<StdlibFn id={"encoding-to_big_endian_64"}>

`to_big_endian_64: binary`

The 8 bytes of the long, most significant byte first

<StdlibMeta on={"long"} />

- `255.to_long.to_big_endian_64.to_hex` → `'00000000000000ff'`

</StdlibFn>

<StdlibFn id={"encoding-md5"}>

`md5: T`

The MD5 digest of the bytes: 16 bytes

<StdlibMeta on={"T: string, binary"} engines={"string: duckdb, trino, hive, snowflake, bigquery"} />

- `'ada@example.com'.md5` → `'3e3417d7ef77d5932a6734b916515ed5'`
- `'abc'.to_utf8.md5.to_hex` → `'900150983cd24fb0d6963f7d28e17f72'`

</StdlibFn>

<StdlibFn id={"encoding-sha256"}>

`sha256: T`

The SHA-256 digest of the bytes: 32 bytes

<StdlibMeta on={"T: string, binary"} engines={"string: duckdb, trino, hive, snowflake, bigquery"} />

- `'ada@example.com'.sha256` → `'b5fc85e55755f9e0d030a10ab4429b6b2944855f9a0d60077fe832becbc41d72'`
- `'abc'.to_utf8.sha256.to_hex` → `'ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad'`

</StdlibFn>

<StdlibFn id={"encoding-sha1"}>

`sha1: string`

Lowercase hex SHA-1 digest of the string's UTF-8 bytes

<StdlibMeta on={"string"} engines={"duckdb, trino, hive, snowflake, bigquery"} />

- `'ada@example.com'.sha1` → `'3ca93ad87e0bb737e653b66ad67731e86bbc050f'`

</StdlibFn>

<StdlibFn id={"encoding-to_base64"}>

`to_base64: string`

Base64 text of the bytes

<StdlibMeta on={"string, binary"} engines={"string: duckdb, trino, hive, snowflake, bigquery"} />

- `'ada:secret'.to_base64` → `'YWRhOnNlY3JldA=='`
- `'Hello'.to_utf8.to_base64` → `'SGVsbG8='`

</StdlibFn>

<StdlibFn id={"encoding-from_base64"}>

`from_base64: string`

Decode Base64 text into a UTF-8 string, the inverse of to_base64

<StdlibMeta on={"string"} engines={"duckdb, trino, hive, snowflake, bigquery"} />

- `'SGVsbG8='.from_base64` → `'Hello'`

</StdlibFn>

<StdlibFn id={"encoding-to_hex"}>

`to_hex: string`

Lowercase hex text of the bytes

<StdlibMeta on={"string, binary"} engines={"string: duckdb, trino, hive, snowflake, bigquery"} />

- `'Hello'.to_hex` → `'48656c6c6f'`
- `'Hello'.to_utf8.to_hex` → `'48656c6c6f'`

</StdlibFn>

<StdlibFn id={"encoding-from_hex"}>

`from_hex: string`

Decode hex text, in either case, into a UTF-8 string, the inverse of to_hex

<StdlibMeta on={"string"} engines={"duckdb, trino, hive, snowflake, bigquery"} />

- `'48656C6C6F'.from_hex` → `'Hello'`

</StdlibFn>

<StdlibFn id={"encoding-to_uuid"}>

`to_uuid: uuid`

The string as a UUID in lowercase text. An invalid UUID is an error

<StdlibMeta on={"string"} engines={"duckdb, trino, wvlet"} />

- `'019078E5-3F6A-7B1C-8D4E-2F9A0B1C3D5E'.to_uuid` → `'019078e5-3f6a-7b1c-8d4e-2f9a0b1c3d5e'`

</StdlibFn>

<StdlibFn id={"encoding-url_encode"}>

`url_encode: string`

Percent-encode the UTF-8 bytes except A-Z a-z 0-9 - _ . ~ (a space becomes %20)

<StdlibMeta on={"string"} engines={"duckdb, trino"} />

- `'a b&c'.url_encode` → `'a%20b%26c'`

</StdlibFn>

<StdlibFn id={"encoding-url_decode"}>

`url_decode: string`

Decode percent-encoded text, the inverse of url_encode

<StdlibMeta on={"string"} engines={"duckdb, trino"} />

- `'a%20b%26c'.url_decode` → `'a b&c'`

</StdlibFn>

<StdlibFn id={"encoding-to_utf8"}>

`to_utf8: binary`

The UTF-8 bytes of the string, as a binary value

<StdlibMeta on={"string"} engines={"hive, duckdb, trino"} />

- `'Hello'.to_utf8.to_hex` → `'48656c6c6f'`

</StdlibFn>

<StdlibFn id={"encoding-from_base62"}>

`from_base62: uuid`

The UUID of a 22-character Base62 text made by uuid.to_base62

<StdlibMeta on={"string"} engines={"wvlet"} />

- `'7n42DGM5Tflk9n8mt7Fhc7'.from_base62` → `'ffffffff-ffff-ffff-ffff-ffffffffffff'`

</StdlibFn>

<StdlibFn id={"encoding-length"}>

`length: long`

The number of bytes

<StdlibMeta on={"binary"} />

- `'é'.to_utf8.length` → `2`

</StdlibFn>

<StdlibFn id={"encoding-substring"}>

`substring(start: long, length: long): binary`

The bytes from position start (1-based) for length bytes. A negative start counts from the end

<StdlibMeta on={"binary"} />

- `'Hello'.to_utf8.substring(2, 3).to_hex` → `'656c6c'`

</StdlibFn>

<StdlibFn id={"encoding-to_base64url"}>

`to_base64url: string`

URL-safe Base64 text of the bytes: - and _ in place of + and /, with = padding

<StdlibMeta on={"binary"} />

- `from_hex('fbff').to_base64url` → `'-_8='`

</StdlibFn>

<StdlibFn id={"encoding-from_big_endian_64"}>

`from_big_endian_64: long`

The signed 64-bit integer of exactly 8 bytes, most significant byte first. Use it with sha256 and substring(1, 8) for a 64-bit hash id

<StdlibMeta on={"binary"} />

- `'abc'.to_utf8.sha256.substring(1, 8).from_big_endian_64` → `-5010229573455851542`

</StdlibFn>

<StdlibFn id={"encoding-to_utf8_string"}>

`to_utf8_string: string`

The UTF-8 text of the bytes. Invalid UTF-8 is an error in DuckDB and the Wvlet engine, and becomes U+FFFD in Trino

<StdlibMeta on={"binary"} />

- `'Hello'.to_utf8.to_utf8_string` → `'Hello'`

</StdlibFn>

<StdlibFn id={"encoding-to_base62"}>

`to_base62: string`

A 22-character Base62 text (0-9 A-Z a-z) of the UUID. It is URL-safe and sorts as the UUID does, so ids of uuidv7 stay in time order. Call to_uuid on a string column first

<StdlibMeta on={"uuid"} engines={"wvlet"} />

- `'019078e5-3f6a-7b1c-8d4e-2f9a0b1c3d5e'.to_uuid.to_base62` → `'02x10lcwnYZPsMW6pk8mK6'`

</StdlibFn>

<StdlibFn id={"encoding-to_utf8-2"}>

`to_utf8(s: string): binary`

The UTF-8 bytes of the string

- `to_utf8('Hello').to_hex` → `'48656c6c6f'`

</StdlibFn>

<StdlibFn id={"encoding-from_hex-2"}>

`from_hex(s: string): binary`

The bytes of hex text, in either case

- `from_hex('48656C6C6F').to_utf8_string` → `'Hello'`

</StdlibFn>

<StdlibFn id={"encoding-from_big_endian_64-2"}>

`from_big_endian_64(b: binary): long`

The signed 64-bit integer of exactly 8 bytes, most significant byte first

- `from_big_endian_64(from_hex('00000000000000ff'))` → `255`

</StdlibFn>

<StdlibFn id={"encoding-to_big_endian_64-2"}>

`to_big_endian_64(n: long): binary`

The 8 bytes of the long, most significant byte first

- `to_big_endian_64(255).to_hex` → `'00000000000000ff'`

</StdlibFn>

<StdlibFn id={"encoding-to_base64url-2"}>

`to_base64url(b: binary): string`

URL-safe Base64 text of the bytes, with = padding

- `to_base64url(from_hex('fbff'))` → `'-_8='`

</StdlibFn>

<StdlibFn id={"encoding-ulid_string"}>

`ulid_string: string`

Generate a new ULID

</StdlibFn>

<StdlibFn id={"encoding-uuid"}>

`uuid: uuid`

A random version-4 UUID as a lowercase string, e.g. 'f47ac10b-58cc-4372-a567-0e02b2c3d479'. A new value for every row. Write uuid or uuid()

<StdlibMeta engines={"duckdb, trino, snowflake, hive, bigquery"} />

</StdlibFn>

<StdlibFn id={"encoding-uuidv7"}>

`uuidv7: uuid`

A time-ordered version-7 UUID (RFC 9562) as a lowercase string. A new value for every row, and ids sort by their creation time

<StdlibMeta engines={"duckdb"} />

</StdlibFn>

<StdlibFn id={"encoding-nanoid"}>

`nanoid: string`<br/>`nanoid(size: int): string`<br/>`nanoid(size: int, alphabet: string): string`

A random, URL-safe id from A-Z a-z 0-9 _ - with 21 characters, or with the given size (up to 1024) and alphabet. A new value for every row

<StdlibMeta engines={"wvlet"} />

</StdlibFn>
