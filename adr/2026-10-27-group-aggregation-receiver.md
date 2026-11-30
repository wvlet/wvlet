# ADR: Group aggregations take the column as the receiver

Date: 2026-10-27 · PR #2145

## Context

After `group by`, a non-grouping column has an array type, and the standard library defines aggregation functions on `array[A]` (`wvlet-stdlib/module/standard/array.wv`): `count_distinct`, `max_by(expr)`, `min_by(expr)`, `to_array`, `sum`, and so on. The column is therefore the receiver: `product.count_distinct`, `product.max_by(amount)`. `_` refers to the group of rows itself and is used for row-level aggregations such as `_.count`.

The syntax reference had documented `_.count_distinct(column)`, `_.max_by(a, b)`, `_.min_by(a, b)` and `_.array_agg(column)`. None of them ever compiled ("Too many arguments", or `_` leaking into SQL), and the AI-agent page already listed `_.count_distinct(col)` as a mistake.

## Decision

Keep the receiver form as the only Wvlet spelling and correct the docs. Do not add `_.f(column)` overloads to the standard library. SQL aggregate calls such as `count(distinct product)` and `max_by(product, amount)` remain available as the SQL-style alternative.

## Consequences

- One Wvlet spelling per aggregation, consistent with `column.sum` / `column.avg` and with method chaining (`age.sum.round(1)`).
- `_` keeps a single meaning in `agg`: the group of rows. It never takes a column argument.
- No stdlib change, so the engine function catalogs and the stdlib reference page are unaffected.
- `spec/basic/agg_column_methods.wv` guards the documented forms.

## Row methods before an aggregation (2026-11-29)

- `n.sqrt.sum` was left unexpanded after `group by`, since `n` is an array there and `sqrt` is not an array member. A fallback from arrays to the members of their elements would also accept `n.sqrt` without an aggregation, and `xs.sqrt` of a real array column.
- Instead, an operand of an aggregation (the receiver, an argument, or the filter) is typed against the rows below the `group by` when one of its methods is unresolved, or is an array method (`s.length.max` is the length of the string), or when it calls a function whose body has methods. Other operands keep their array types, and so their SQL and `--strict` diagnostics.
- The array type holds aggregations and functions of array values, so `AggregationFunctions` lists the aggregations by name. `GroupedRowMethodTest` fails when a new array member is in neither list.
- A window call (`n.abs.sum over (...)`) reads the rows after the aggregation, so it is not one.

## concat of a receiver of unknown type (2026-11-29)

- `concat` is a member of both `string` and `array`, and a receiver without a type is looked up in the members of `array`. With a string argument it is the string method instead, as `list_concat` takes no string.
- This does not apply to a column read for each row of a group (`x.concat('a')` after `group by`, or next to an aggregation): the engine returns an arbitrary row's value for `x || 'a'`, which would hide the mistake. The array method stays, and the engine reports that it needs a list.
