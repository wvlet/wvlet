# Nested Parquet files round-trip with their types

## Goals
- `from 'a.parquet' save to 'b.parquet'` keeps list, struct, and map columns, and DuckDB reads the same types and values from both files.

## Background
- The engine has types for lists, structs, and maps (#3195, #3274, #3290). Struct and map columns of a Parquet file have them; a list column reads as `any`.
- Writing any nested column fails: "Column l of type int[] can't be written to Parquet by the wvlet engine yet".
- uni's Parquet writer already takes list, map, and struct vectors, so no uni release is needed.

## Design
Lane: Standard, pre-approved by the goal (posted as an FYI).
1. Read a list column with its element type, in the scan and in the compiler. Columns with a VARIANT or an unsigned 64-bit field inside stay `any`.
2. Write `T[]`, `struct(...)`, and `map(K, V)` to plain Parquet files: `save to`, `append to`, and folders. Each level is optional, as DuckDB writes it, except map keys, which Parquet requires.
- A nested column's values become a child vector of the element or field type, which the existing column writer encodes, so nested values get the same encoding and checks as top-level ones.

## Out of scope
- L-Store and Iceberg tables keep rejecting nested columns: what they store is a stored format, which needs the user's decision.
- Columnar vectors for nested values. They stay boxed, so this changes types and files, not speed.
- Pushdown into nested fields.

## Alternatives and Why Not?
- Write `any` columns by looking at the values: the type would depend on the rows, and an empty result would have none.
