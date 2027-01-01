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
