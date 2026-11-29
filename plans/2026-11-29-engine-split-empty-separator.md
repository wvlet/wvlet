# Split by an empty separator

## Goals

- `'ab'.split('')` returns `['a', 'b']` and `''.split('')` returns `[]`, as DuckDB. The engine returned `['a', 'b', '']` and `['']`, and split `😀` into two invalid halves. `split_part` had the same parts.

## Design

- Lane: **Express**. A correctness fix with a clear diagnosis.
- Both functions used Java's regex split, where an empty pattern splits between UTF-16 units and leaves an empty last part. `TextFunctions.split` searches for the separator instead, and splits into code points when it is empty.
- Other separators split as before.

## Not covered

- A NULL separator (DuckDB: `['a']` for `string_split('a', null)`; the engine: NULL) and a negative `split_part` index (DuckDB counts from the end; the engine: `''`). They have other causes.
