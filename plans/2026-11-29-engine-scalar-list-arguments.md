# Implement the optional arguments of scalar and list functions that DuckDB takes

## Goals

- Run `ltrim`/`rtrim` with characters, `trunc` with digits, `list_sort`/`list_reverse_sort` with an order, `list_slice` with a step, and `array_length` with a dimension, with DuckDB's rows. The engine has rejected them since #2643.

## Background

- Second PR after #2655. The user chose this group out of four; the arguments of aggregates and window calls, and regexp group lists, stay rejected.
- Measured on DuckDB 2.0.1 through JDBC:
  - `trim`'s characters are a set of code points, read per row.
  - `trunc` of a decimal needs constant digits, which become the result's scale. Doubles and integers read them per row; a double whose scaling overflows is returned unchanged.
  - Sort orders are constant words (`desc`, `nulls first`, ...) in any case, checked over zero rows too. NULLs are last unless asked for, also in descending order. A NULL order gives NULL.
  - `list_slice` reads its step per row. A negative step goes down from the begin to the end; a step of 0 is an error unless the range is empty.
  - `array_length` takes only dimension 1, for nested lists too.

## Design

Lane: Express — small engine coverage with measured rules, no always-gate area. It is not to be merged without the user's approval.

- **One file, `OptionalArguments`**, holds the rules, with `ArgumentRules` for constant and integer arguments.
- **Wrong rows fixed along the way**, in code the new arguments share: `trim(s, chars)` cut surrogate pairs in two, and `list_slice` cut its bounds to 32 bits.
- **Left out**: the one-argument trims strip tabs and newlines and keep the no-break space, unlike DuckDB. `len` and `sort_array` take no second argument, as in DuckDB.
- No `Optimization` toggle: these calls have no other plan.
- `OptionalCases` holds results checked on each platform and against DuckDB; `EngineFunctionArgumentsTest` compares queries.
