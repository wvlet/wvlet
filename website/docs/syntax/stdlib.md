import HighlightInlineCode from '@site/src/components/HighlightInlineCode';

# Standard Library Functions

<HighlightInlineCode>

Wvlet has a standard library of functions that you call with dot syntax on column values, such as `name.upper` or `price.round(2)`. They run on the [Wvlet engine](../engines/wvlet-engine.md#functions). When you compile a query for a database such as DuckDB, Trino, Hive, Snowflake, or BigQuery, Wvlet writes each function in that database's SQL, so the same query runs on each of them.

This page is a guided tour of the most common functions. For the complete listing generated from the library sources, see the [Standard Library Reference](stdlib-reference.md). To try functions as you read, open the [function list in the playground](pathname:///playground/#functions): it lists every function by category with a search box, and runs each example in your browser so you can edit it.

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

## Type Conversions

Available on all values:

| Function | Description |
|----------|-------------|
| `x.to_string` | Cast to string |
| `x.to_int` / `x.to_long` | Cast to a 64-bit integer; fractional values truncate toward zero (2.5 → 2, -2.5 → -2) |
| `x.to_float` / `x.to_double` | Cast to a 64-bit floating point number |
| `x.to_boolean` | Cast to boolean; a number is true when non-zero |
| `x.to_date` | Cast to date |
| `x.to_timestamp` | Cast to timestamp |

## Null Handling

Available on all values:

| Function | Description |
|----------|-------------|
| `x.is_null` | True if the value is null |
| `x.is_not_null` | True if the value is not null |
| `x.or_else(default)` | Return `default` if the value is null (SQL `coalesce`) |
| `x.null_if(v)` | Return null if the value equals `v` (SQL `nullif`) |

## String Functions

| Function | Description |
|----------|-------------|
| `s.length` | Number of characters |
| `s.upper` / `s.lower` | Change case |
| `s.trim` / `s.ltrim` / `s.rtrim` | Remove surrounding whitespace |
| `s.reverse` | Reverse the characters |
| `s.concat(other)` | Concatenate strings (`\|\|`) |
| `s.substring(start)` | Substring from a 1-origin position |
| `s.substring(start, length)` | Substring of the given length |
| `s.replace(search, replacement)` | Replace all occurrences |
| `s.lpad(length, pad)` / `s.rpad(length, pad)` | Pad to the given length |
| `s.strpos(substr)` | 1-origin position of a substring (0 if absent) |
| `s.contains(substr)` | True if the string contains the substring |
| `s.starts_with(prefix)` / `s.ends_with(suffix)` | Prefix/suffix test |
| `s.like(pattern)` | SQL LIKE match |
| `s.regexp_like(pattern)` | True if the regex matches |
| `s.regexp_extract(pattern)` | First substring matching the regex, or NULL when nothing matches |
| `s.regexp_extract(pattern, group)` | Regex capture group |
| `s.regexp_replace(pattern, replacement)` | Replace every regex match |
| `fmt.format(a, ...)` | printf-style, up to 5 arguments: `%s` takes text, `%d` an int or long, `%f` a double or decimal, and `%%` is `%`: `'%05d %.2f'.format(42, 3.14159)` is `00042 3.14`. A width and `-` work with all three, `0` and `+` with numbers, and a precision with `%f`. Other specifiers are engine-specific; a `%f` tie can round differently per engine. A NULL argument gives NULL. Not on Snowflake |
| `s.split(separator)` | Split into an `array[string]` |
| `s.levenshtein(other)` | Edit distance |
| `s.hamming_distance(other)` | Number of positions with different characters (same length required) |
| `s.jaro_winkler_similarity(other)` | Jaro-Winkler similarity from 0 to 1, case-sensitive (DuckDB) |
| `s.translate(source, target)` | Replace characters of `source` with those of `target` at the same position; remove the rest |
| `s.normalize` | Unicode NFC normalization |
| `s.octet_length` | Number of bytes in UTF-8 |
| `s.regexp_extract_all(pattern)` / `(pattern, group)` | Every regex match (or capture group) as an `array[string]` |
| `s.regexp_split(pattern)` | Split around regex matches, keeping empty strings |
| `s.url_encode` / `s.url_decode` | Percent-encoding of UTF-8 bytes (a space is `%20`), and its inverse |
| `s.md5` / `s.sha1` / `s.sha256` | Lowercase hex digest of the UTF-8 bytes |
| `s.to_base64` / `s.from_base64` | Base64 encoding of the UTF-8 bytes, and its inverse |
| `s.to_hex` / `s.from_hex` | Lowercase hex of the UTF-8 bytes, and its inverse (either case) |
| `uuid` | A random version-4 UUID string, new for every row (not on Hive); `uuid()` works too |
| `uuidv7` | A time-ordered version-7 UUID string, new for every row (DuckDB and the Wvlet engine) |
| `s.to_uuid` | A string as a `uuid` in lowercase text; an invalid UUID is an error (DuckDB, Trino, and the Wvlet engine) |
| `id.to_base62` / `s.from_base62` | A `uuid` as a 22-character, URL-safe Base62 text that sorts as the UUID does, and its inverse, as in `uuidv7.to_base62`. Call `to_uuid` on a string column first (Wvlet engine) |
| `nanoid` / `nanoid(size)` / `nanoid(size, alphabet)` | A random URL-safe id, new for every row: 21 characters of `A-Za-z0-9_-` by default, up to 1024 (Wvlet engine) |
| `s.to_timestamp(format)` / `s.try_to_timestamp(format)` | Parse with strftime codes (`'%Y-%m-%d %H:%M:%S'`); the whole string must match, and the `try_` form returns NULL instead of failing (DuckDB, Trino, BigQuery) |
| `s.json_extract(path)` | Extract a JSON value with a JSONPath, such as `'$.a.b'` |
| `s.json_extract_string(path)` | Extract a JSON value as a plain string |

## Math Functions

Available on numeric values (int, long, float, double, decimal):

| Function | Description |
|----------|-------------|
| `x.abs` | Absolute value |
| `x.ceil` / `x.floor` | Round up / down |
| `x.round(digits)` | Round to the given number of digits (ties away from zero) |
| `x.round_half_even` / `x.round_half_even(digits)` | Round ties to the even neighbor (banker's rounding: 2.5 → 2, 3.5 → 4); DuckDB, Hive, and the Wvlet engine |
| `x.truncate` | Drop the fractional part |
| `x.sqrt` / `x.cbrt` | Square/cube root |
| `x.exp` / `x.ln` / `x.log10` / `x.log2` | Exponential and logarithms |
| `x.power(exponent)` | Raise to a power |
| `x.mod(divisor)` | Modulo |
| `x.sign` | -1, 0, or 1 |
| `x.sinh` / `x.cosh` / `x.tanh` | Hyperbolic functions |
| `x.asinh` / `x.acosh` / `x.atanh` | Inverse hyperbolic functions (NaN outside their domain); `acosh` and `atanh` are not available on Hive |
| `x.cot` | Cotangent |
| `x.between(low, high)` | Range test |
| `x.in(v1, v2, ...)` / `x.not_in(...)` | Set membership |

On float/double values: `x.is_nan`, `x.is_finite`, `x.is_infinite`, and trigonometric functions (`sin`, `cos`, `tan`, `asin`, `acos`, `atan`, `degrees`, `radians`).

On numeric values: `x.from_unixtime` interprets the number as unix epoch seconds in UTC and returns a timestamp; a fractional value keeps its fraction to the microsecond (not on Hive).

On integer values: `x.gcd(y)` / `x.lcm(y)` give the greatest common divisor and least common multiple, and `n.factorial` gives n! for n from 0 to 20; these three are available on DuckDB and the Wvlet engine.

## Date and Timestamp Functions

On `date` and `timestamp` values:

| Function | Description |
|----------|-------------|
| `d.year` / `d.month` / `d.day` | Calendar fields |
| `d.quarter` / `d.week` | Quarter and ISO week of year |
| `d.day_of_week` | ISO day of week (1 = Monday, 7 = Sunday) |
| `d.day_of_year` | Day of year |
| `d.truncate_to(unit)` | Truncate to `'year'`, `'month'`, `'day'`, ... |
| `d.add_days(n)` / `d.add_months(n)` / `d.add_years(n)` | Date arithmetic |
| `d.diff_days(other)` / `d.diff_months(other)` / `d.diff_years(other)` | Difference in the given unit |
| `d.format(pattern)` | Format with a `'%Y-%m-%d'`-style pattern |
| `d.last_day` | Last day of the month |
| `d.extract(field)` | Extract an arbitrary field |
| `d.day_name` / `d.month_name` | Full English names (`'Monday'`, `'January'`); not on Snowflake |
| `d.iso_year` | ISO-8601 week-numbering year (the year of the week's Thursday); not on Hive |

Additionally on timestamps: `hour`, `minute`, `second`, `add_seconds(n)`, `add_minutes(n)`, `add_hours(n)`, `diff_seconds(other)`, `diff_minutes(other)`, `diff_hours(other)`, `to_unixtime` (epoch seconds, floored to a whole second), and `to_date`.

Stdlib timestamps are UTC wall-clock times. `ts.to_time_zone(zone)` converts one to the wall-clock time in an IANA zone, such as `'Asia/Tokyo'`,, and `ts.from_time_zone(zone)` converts the zone's wall-clock time back to UTC. A wall-clock time skipped by a daylight-saving transition uses the offset before it, and a repeated one the offset after it.

`current_date` and `current_timestamp`, written without parentheses, give today's date and the current time in UTC.

```wvlet
from events
where event_time.between('2024-01-01'.to_timestamp, '2024-12-31'.to_timestamp)
select
  event_time.truncate_to('month') as month,
  event_time.format('%Y-%m-%d') as day
```

## Units: Data Sizes, Elapsed Times, and Counts

A unit on a number says what the number is, `pretty` shows it as readable text, and `to_*` converts it or reads it from text:

| Function | Description |
|----------|-------------|
| `n.bytes`, `n.kilobytes`, ... `n.petabytes` | A data size. Units are powers of 1024 |
| `t.nanos`, `t.micros`, `t.millis`, `t.seconds`, `t.minutes`, `t.hours`, `t.days` | An elapsed time, a `duration` (SQL's INTERVAL) |
| `x.pretty` | Text in the largest unit that fits: `1536000.bytes.pretty` → `1.46MB`, `1500.millis.pretty` → `1.50s` |
| `n.pretty_count` | Text of a count: `1500000.pretty_count` → `1.50M` (K, M, B, T, Q; powers of 1000) |
| `x.to_bytes`, ... / `x.to_millis`, ... | Convert to a number in a unit: `2560.megabytes.to_gigabytes` → `2.5` |
| `s.to_data_size`, `s.to_duration`, `s.to_count` | Read text: `'2.5GB'.to_data_size.to_bytes`, `'2.5h'.to_duration.to_minutes`, `'1.5M'.to_count`. Units are case-sensitive (`kB`, `ms`, `K`). Other text is an error |
| `s.try_to_data_size`, `s.try_to_duration`, `s.try_to_count` | The same, with NULL for other text |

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

## Array Functions

On array values, such as the results of `split`, array literals, and `array_agg`:

| Function | Description |
|----------|-------------|
| `a.size` / `a.length` | Number of elements |
| `a.get(index)` | Element at a 1-origin index (same as `a[index]`) |
| `a.contains(elem)` | True if the array contains the element |
| `a.index_of(elem)` | 1-origin position of an element (0 if absent) |
| `a.sort` | Sort ascending |
| `a.reverse` | Reverse the order |
| `a.distinct` | Remove duplicates |
| `a.concat(other)` | Concatenate arrays |
| `a.flatten` | Flatten an array of arrays |
| `a.mk_string` / `a.mk_string(separator)` | Join elements into a string |

## Map Functions

On map values, such as `map {"a": 1, "b": 2}`:

| Function | Description |
|----------|-------------|
| `m.size` | Number of entries |
| `m.keys` / `m.values` | Keys or values as an array |
| `m.contains_key(key)` | True if the key is present |
| `m.get(key)` | Value for the key, or null |

## Aggregation Functions

After `group by`, a column reference represents the group's values, and these
aggregation functions apply (see also [Aggregation](aggregation.md)):

| Function | Description |
|----------|-------------|
| `_.count` | Count rows |
| `c.count` / `c.count_distinct` | Count values / distinct values that are not NULL |
| `c.count_if(cond)` | Count rows matching a condition |
| `c.count_approx_distinct` | Fast approximate distinct count |
| `c.min` / `c.max` / `c.sum` / `c.avg` | Basic aggregates |
| `c.min_by(expr)` / `c.max_by(expr)` | Value at the row minimizing/maximizing `expr` |
| `c.arbitrary` | Any value of the group |
| `c.to_array` | Collect values into an array |
| `c.to_array(key)` | Collect values in ascending order of `key` (not on Hive) |
| `key.map_agg(value)` | Map each key to its row's value; NULL keys are skipped, keys must be unique (DuckDB, Trino) |
| `c.string_agg(separator)` | Concatenate strings with a separator |
| `c.bool_and` / `c.bool_or` | Boolean aggregates |
| `c.median` | Median value |
| `c.stddev` / `c.variance` | Sample standard deviation / variance |
| `c.stddev_pop` / `c.stddev_samp` / `c.var_pop` / `c.var_samp` | Population/sample variants |
| `c.approx_quantile(pos)` | Approximate quantile, such as `0.95` |
| `y.corr(x)` / `y.covar_pop(x)` / `y.covar_samp(x)` | Correlation and covariance of (y, x) pairs |
| `y.regr_slope(x)` / `y.regr_intercept(x)` | Least-squares line of y over x |
| `y.regr_r2(x)` / `y.regr_count(x)` | Coefficient of determination / number of non-NULL pairs |
| `c.kurtosis` / `c.skewness` | Sample excess kurtosis / sample skewness |
| `c.bit_and` / `c.bit_or` / `c.bit_xor` | Bitwise aggregates of integers |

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

## Window Functions

Window (analytic) functions compute a value over a set of rows related to the current row, selected with an `over(...)` clause:

| Function | Description |
|----------|-------------|
| `row_number()` | Sequential row number within the window (1, 2, 3, ...) |
| `rank()` / `dense_rank()` | Rank with / without gaps after ties |
| `percent_rank()` / `cume_dist()` | Relative rank / cumulative distribution |
| `ntile(n)` | Bucket number when the window is divided into `n` groups |
| `c.lag` / `c.lag(offset)` / `c.lag(offset, default)` | Value from a preceding row |
| `c.lead` / `c.lead(offset)` / `c.lead(offset, default)` | Value from a following row |
| `c.first_value` / `c.last_value` / `c.nth_value(n)` | Value at a window position |

Aggregation functions (`sum`, `avg`, `count`, ...) also accept an `over(...)` clause. The window clause supports `partition by`, `order by`, and row frames (`rows[-1, 0]`):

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

## Engine-Specific Functions

Wvlet translates the functions above for each engine, except where a row names the engines it runs on. To add your own function, define it with `def`. To give it a different body on one engine, add a variant with `in <engine>`:

```wvlet run
-- The Wvlet engine, DuckDB, and every engine without its own variant
def edit_distance(a: string, b: string): long = sql"levenshtein(${a}, ${b})"
-- Trino
def edit_distance(a: string, b: string) in trino: long = sql"levenshtein_distance(${a}, ${b})"

select edit_distance('kitten', 'sitting') as d
```

The engine that runs the query, or the database you compile it for, picks the variant. The contexts are `wvlet`, `duckdb`, `trino`, `hive`, `snowflake`, and `bigquery`. The Wvlet engine uses an `in wvlet` variant first, then an `in duckdb` variant, then the definition without a context. Inside `sql"..."`, write the function names of the engine that the variant is for. On the Wvlet engine, use DuckDB's names.

Pattern strings stay engine-specific even when Wvlet maps the function name:

- `format` takes a strftime-style pattern on the Wvlet engine, DuckDB, and BigQuery (`'%Y-%m-%d'`), a MySQL-style pattern on Trino (`'%Y-%m-%d'` with `%i` for minutes), a Java SimpleDateFormat pattern on Hive (`'yyyy-MM-dd'`), and a SQL format model on Snowflake (`'YYYY-MM-DD'`).
- Hive's `split` treats the separator as a regular expression.
- Snowflake's JSON paths omit the leading `$.`.

On the Wvlet engine, a call must name a standard library function or a function that the engine implements. Any other name fails with `FUNCTION_NOT_FOUND` when the query compiles. When you compile for DuckDB or Trino, their own functions are bundled with the standard library, so calls such as `bit_count(x)` type-check offline and pass through to the generated SQL. For other databases, or for user-defined functions of a database, import its function catalog with [`wvlet catalog import`](../usage/catalog-import.md).

</HighlightInlineCode>
