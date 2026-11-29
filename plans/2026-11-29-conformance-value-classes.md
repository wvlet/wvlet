# Compare value classes in EngineConformance

## Goals

- `EngineConformance` fails when the engine returns a value of another class than DuckDB: `['1']` for `[1]`, or `'2024-01-01'` for a date. Today unlike values compare by their text, so #2647's wrong values passed.

## Measurement

A probe over the engine's JVM tests (45,214 matched comparisons, about 2,078 distinct queries) flagged 145 distinct queries:

| Queries | DuckDB, engine | Handling |
|---|---|---|
| 141 | hugeint or int, long | equal: integer width only |
| 1 | hugeint, decimal | equal: the engine has no hugeint |
| 1 | `[]`, `['']` (`''.regexp_split('')`) | wrong value: fixed on main by #2655 |
| 2 | double, integer (`(3).ceil`, `(3).floor`) | known gap: the result type is visible to users |

## Design

- Lane: **Standard**. The user chose the handling of the three mismatches and holds the merge.
- Top level: integers of any width are one class, and a hugeint equals a decimal. Integers, decimals, doubles, strings, booleans, dates, timestamps, zoned timestamps, and nested values are otherwise different classes.
- Inside lists, maps, and structs the class is part of the text, with integer width. The engine keeps structs as string-keyed maps, so a struct compares with a map by field name.
- The known gaps are calls in `EngineStdlibCoverageCheck`. Each must still differ from DuckDB, so a fix has to remove its entry.
- A test injects wrong classes through `compareResult`, so the comparison itself is tested.

## Not covered

- Values in all-NULL columns, the class of an empty list's elements, and queries DuckDB rejects.
- Exact numbers still compare as doubles with a relative tolerance.
