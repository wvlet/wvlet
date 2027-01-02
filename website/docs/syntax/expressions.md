---
description: "Wvlet expressions: string and name quoting, typed literals and casts, NULL, conditions, if and case, string concatenation, arrays, maps, structs, lambdas, function calls with dots, and durations."
sidebar_label: Expressions and Types
---

# Expressions and types

Operators decide which rows and columns a query keeps. Expressions compute the values inside them: the condition of a `where`, the new column of an `add`, the key of a `group by`. This page covers how to write values, names, and types, and how conditions, strings, arrays, and structs behave.

```wvlet run
from nation
add
  n_name.lower as name,
  if n_regionkey = 1 then 'America' else 'Other' as region,
  n_name.length > 6 as long_name
select name, region, long_name
limit 5
```

## Quote values with quotes and names with backquotes

Single and double quotes both write a string value. Backquotes write a name, such as a column or table name that contains a space or a special character:

```wvlet run
from nation
select n_name as `nation name`
limit 3
```

SQL uses single quotes for strings and double quotes for names, so `"name"` means one thing in SQL and another in a string-heavy language. Wvlet keeps the two apart by character: any quote is a value, a backquote is a name.

| Syntax | Meaning |
| --- | --- |
| `'single quote'` | String literal for string values and file names |
| `"double quote"` | Same as single quote strings |
| `"""triple quote string"""` | Multi-line strings |
| `` `back quote` `` | Column or table name, which requires quotations |
| `s"... ${expr} ..."` | Interpolated string with expressions. Write `\${` for a literal `${` |
| `s"""... ${expr} ..."""` | Interpolated string over several lines. `"` and `\` need no escape; only `\${` is one. `sql"""` and `json"""` interpolate the same way |
| ``s`... ${expr} ...` `` | Interpolated backquote string: a table name built from expressions, such as ``from s`events_${d}` ``. A column needs its table in front: ``t.s`col_${i}` `` |
| `sql"sql expr"` | SQL expression used for inline expansion |
| `sql" ... ${expr} ..."` | Interpolated SQL expression with embedded expressions |

A backslash in a quoted string is a plain character, on every database: `'\n'` is a backslash and an `n`, not a line break. Wvlet escapes it for databases that read backslash sequences, such as Snowflake and BigQuery. For a line break, use a triple-quoted string.

## Write types with `:` and cast with `::`

A single colon gives a type to something you declare. A double colon converts a value at run time:

- `:` is a **type annotation**, in declarations such as `param: int` and `val name: string`. After a string literal, it makes a typed literal: `'2025-01-01':date` is a date, and `'7 days':duration` is a duration.
- `::` is a **type cast**. `expr::type` converts a value to the target type, the same as `cast(expr as type)` in SQL: `'2025-01-01'::date`, `price::int`. The SQL forms `cast(expr as type)` and `try_cast(expr as type)` also work; `try_cast` returns NULL when the value can't be converted. On DuckDB and the Wvlet engine, `'infinity'::date` and `'-infinity'::timestamp` are later and earlier than every other value. *Not released yet: newer than 2026.12.3 (on the Wvlet engine).*

`hugeint` holds 64 bits in Wvlet, as `bigint` does, and a cast of a larger number to it fails. Use a decimal for whole numbers of up to 38 digits: `99999999999999999999::decimal[38,0]`.

```wvlet run
select
  '2025-01-01':date as d,
  '3'::int + 1 as n,
  1::string as s
```

To convert with a function call, use the conversion functions such as `x.to_string` and `x.to_int`; see [Type Conversion](./stdlib.md#conversion) in the standard library.

## Call functions with a dot

Most functions are called on a value with a dot, and calls chain from left to right, in the order they run:

```wvlet run
from nation
select n_name.lower.substring(1, 3) as prefix
limit 3
```

A function called with a dot belongs to the type of the value, so `name.upper` works on strings and `price.round(2)` on numbers. SQL-style calls such as `count(*)` and `substring(n_name, 1, 3)` also work. The [Standard Library Functions](./stdlib.md) page is a tour of the common functions.

## NULL and comparisons

`= null` and `!= null` test for NULL in Wvlet. In SQL, `x = NULL` is never true, a common source of empty results, so Wvlet reads `x = null` as `x is null`:

```wvlet run
from [[1, null], [2, 3]] as t(a, b)
where b = null
```

String concatenation treats NULL as an empty string; see [Concatenate strings](#concatenate-strings).

## Conditions

These operators return a boolean, for `where`, `if`, and join conditions:

| Operator | Description |
| --- | --- |
| `expr and expr` | Logical AND |
| `expr or expr` | Logical OR |
| `not expr`, `!expr` | Logical NOT |
| `expr is expr`, `expr = expr` | Equality check |
| `expr is not expr`, `expr != expr` | Inequality check |
| `expr is null`, `expr = null` | True if the expression is null |
| `expr is not null`, `expr != null` | True if the expression is not null |
| `expr in (v1, v2, ...)` | True if the expression value is in the given list |
| `expr in (from ...)` | True if the expression value is in the result of a subquery |
| `expr not in (v1, v2, ...)` | True if the expression is not in the given list, or the subquery result |
| `expr between v1 and v2` | True if v1 ≤ value ≤ v2 |
| `expr like pattern` | True if the expression matches the given pattern, such as `'abc%'` |
| `expr like pattern escape char` | Like with an escape character for escaping wildcards, such as `'ab\_c' escape '\'` |
| `expr not like pattern` | True if the expression does not match the given pattern |
| `expr not like pattern escape char` | Not like with an escape character for escaping wildcards |
| `exists { from ... }` | True if the subquery returns any rows |
| `not exists { from ... }` | True if the subquery returns no rows |

A subquery in `exists` can read the columns of the outer row:

```wvlet run
from nation
where exists {
  from region
  where r_regionkey = n_regionkey and r_name = 'ASIA'
}
select n_name
```

## Choose a value with if and case

`if ... then ... else` picks a value by a condition:

```wvlet run
from lineitem
select
  if l_returnflag = 'A' then 1 else 0
  as return_code
```

Chain conditions with `else if`:

```wvlet run
from lineitem
select
  if l_returnflag = 'A' then 1
  else if l_returnflag = 'R' then 2
  else 0
  as return_code
```

To pick a value by the input value, use `case`:

```wvlet run
from lineitem
select
  case l_returnflag
    when 'A' then 1
    when 'R' then 2
    else 0
  as return_code
```

`case` also takes conditions:

```wvlet run
from lineitem
select
  case
    when l_returnflag = 'A' then 1
    when l_returnflag = 'R' then 2
    else 0
  as return_code
```

:::tip
Unlike SQL, Wvlet doesn't require `end` at the end of case expressions.
:::

## Concatenate strings

`+` concatenates when either side is a string, and `s"..."` concatenates its parts. Non-string values are cast to strings, and NULL counts as an empty string, unlike SQL's `||`, so every engine returns the same result:

```wvlet
select 'order-' + 2024           -- 'order-2024'
select 'hello' + null            -- 'hello'
select s"id: ${null}!"           -- 'id: !'
```

To get NULL when an operand is NULL, test it first: `if x is null then null else 'id: ' + x`.

## Arrays, maps, and structs

Write an array with `[e1, e2, ...]`. Index it from 1:

```wvlet run
select ['a', 'b', 'c'] as arr
```

```wvlet run
select ['a', 'b', 'c'] as arr
select arr[1] as first_element
```

A negative index counts from the end, so `arr[-1]` is the last element. An index past the array gives null. *Not released yet: newer than 2026.12.3.*

An array of arrays, `[[expr, ...], ...]`, represents table rows, as in `from [[1, 'a'], [2, 'b']] as t(id, name)`.

Write a map with `map {k1: v1, k2: v2, ...}`. Unlike in a struct, all keys must have the same type, and all values must have the same type. Write string keys in double quotes. A key can also be a whole number, `true`, or `false`, and a bare name is a column:

```wvlet run
select map {"a": 1, "b": 2} as m
```

A struct (row) holds named values of any types. Read a value by name with a dot or with brackets:

```wvlet run
select {'i': 3, 's': 'str'} as obj
select
  -- Name based access
  obj.i, obj.s,
  -- Lookup by name
  obj['i'], obj['s']
```

Plain key names in a struct don't need quotes:

```wvlet run
select {k1:1, k2:'v1'} as obj
select obj.k1, obj.k2
```

On Trino, structs need version 479 or later, unless all their fields are booleans, integers, floating-point numbers, strings, dates, or JSON.

To turn an array into rows, use [Unnest](./unnest.md).

## Transform arrays with lambdas

To change each element of an array, call `transform`, `filter`, or `reduce` on it with a lambda expression, as in Scala collections:

```wvlet run
select [4, 5, 6].transform(x -> x + 1) as arr
```

The lambda `x -> x + 1` is applied to each element of the array. These methods chain, and they work on array columns too:

```wvlet run
from [[1, ['apple', 'fig', 'banana']]] as fruits(id, names)
select names.filter(s -> s.length > 3).transform(s -> s.upper) as long_names
```

The lambda parameter takes the element type of the array, so `s` above is a string and `s.length` is the string length.

- `xs.transform(x -> ...)`: apply the lambda to each element.
- `xs.filter(x -> ...)`: keep the elements for which the lambda returns true.
- `xs.reduce((acc, x) -> ...)`: fold the elements from the first one. An empty array is an error.
- `xs.reduce(init, (acc, x) -> ...)`: fold the elements from an initial value, which an empty array returns. The accumulator takes the type of the initial value, as in `prices.reduce('', (acc, p) -> acc + p.to_string)`.
- `xs.exists(x -> ...)`: true if the lambda is true for some element; false for an empty array.
- `xs.forall(x -> ...)`: true if the lambda is true for every element; true for an empty array.
- `xs.zip_with(ys, (x, y) -> ...)`: combine the elements at the same position, as in `prices.zip_with(quantities, (p, q) -> p * q)`. The shorter array is padded with NULL, and a NULL array gives NULL.

Like SQL `or` and `and`, `exists` and `forall` return NULL when no element decides the answer and the lambda gives NULL for some element, as in `[1, null].exists(x -> x > 5)`.

To pass multiple arguments to the lambda function, wrap the parameters in parentheses:

```wvlet run
select [4, 5, 6].reduce((a, b) -> a + b) as sum;
```

Lambda functions can be nested:

```wvlet run
select
  [1, 2, 3].transform(x -> [4, 5, 6].reduce((a, b) -> a + b) + x) as arr;
```

These methods run on the Wvlet engine, DuckDB, and Trino. An engine's own functions also accept lambdas, such as DuckDB's `list_transform(xs, x -> x + 1)`.

## Durations

A duration is a length of time, such as 7 days. Write it as a string typed with `:duration`, and add it to or subtract it from a date or a timestamp:

```wvlet
from events
where timestamp >= current_date() - '7 days':duration
```

This query returns events from the last 7 days. `current_date()` returns today's date, and `current_timestamp()` returns the current date and time. Use `current_timestamp()` to filter by time ranges within a day.

```wvlet run
val orders(id, order_date, amount) = [
  [1, "2025-10-25", 100],
  [2, "2025-10-24", 150],
  [3, "2025-10-23", 200],
  [4, "2025-10-20", 75],
  [5, "2025-10-18", 125]
]

from orders
where order_date >= current_date() - '7 days':duration
group by order_date
agg
  _.count as order_count,
  amount.sum as daily_revenue
order by order_date desc
```

:::note
SQL calls a length of time an `interval` (`interval '30' day`); Wvlet calls it a `duration` and writes `'30 days':duration`. Generated SQL uses `INTERVAL` for every engine, and SQL `INTERVAL` columns show up as type `duration`.
:::

The [duration reference](#duration-reference) lists the units, engine differences, and common filters.

## Reference

### Other expressions

| Syntax | Meaning |
| --- | --- |
| `_` | The input of the current line; see [Refer to the current input](./how-queries-work.md#current-input) |
| `_1`, `_2`, ... | The grouping keys of the preceding `group by`, from 1; see [Grouping and Aggregation](./aggregation.md#refer-to-grouping-keys) |
| `1`, `2`, ... in `order by` | A column by its position, from 1 |
| `agg_func(expr) over (partition by ... order by ...)` | A [window function](./window.md), with SQL's window syntax |
| `[expr, ...]` | Array value |
| `[[expr, ...], ...]` | Array of arrays, for table rows |
| `{key: value, ...}` | Struct (row) value |
| `map {key: value, ...}` | Map value |
| `x -> expr`, `(a, b) -> expr` | Lambda expression |

### Duration reference {#duration-reference}

A duration literal (SQL's interval) supports these units: day, days, hour, hours, minute, minutes, second, seconds, month, months, year, and years. For example:

- Day units: `'1 day'`, `'7 days'`, `'30 days'`
- Hour units: `'1 hour'`, `'24 hours'`
- Minute and second units: `'30 minutes'`, `'45 seconds'`
- Month and year units: `'1 month'`, `'3 months'`, `'1 year'`, `'2 years'`
- Several units: `'1 year 2 months'`, `'1 day 2 hours'`. Trino and Hive have no duration of both months and days, such as `'1 month 2 days'`, and it is a compile error there; add two durations to the date instead. They also can't cast a text column to a duration.

A date plus a duration is a timestamp on the Wvlet engine and DuckDB. Trino gives a date and accepts only day, month, and year durations there.

Common filters with durations:

```wvlet
-- Last N days
from transactions
where created_at >= current_date() - '30 days':duration
select customer_id, amount
order by created_at desc
```

```wvlet
-- Last N hours
from logs
where timestamp >= current_timestamp() - '6 hours':duration
where level = 'ERROR'
```

```wvlet
-- A date range
from sales
where sale_date >= current_date() - '90 days':duration
where sale_date < current_date()
group by product_id
agg revenue.sum as total_revenue
order by total_revenue desc
```

To count and merge overlapping time ranges, see [Intervals](./intervals.md).
