# Human-readable units, and a naming convention for Wvlet's own functions

## Goals

- Show `1536000` bytes as `1.46MB`, `1500000` as `1.50M`, and 1500 ms as `1.50s`, and read such text back as numbers, with the units of uni's `DataSize`, `Count`, and `ElapsedTime`.
- Set the convention for functions Wvlet adds itself: few generic names on typed values, instead of SQL's flat list of global functions.

## Background

- SQL functions are global, so each name must carry the kind and the direction: `formatReadableSize`, `formatReadableTimeDelta`, `parseReadableSize`, `parseTimeDelta` (ClickHouse), `pg_size_pretty` / `pg_size_bytes` (PostgreSQL), `parse_data_size`, `parse_duration`, `human_readable_seconds` (Trino), `format_bytes` (DuckDB, Kusto). Each new kind adds more names.
- Wvlet methods resolve on the receiver's type, so a type can carry the kind and the name can stay short.
- The user found `to_data_size` / `from_data_size` too specific and `from_*` unintuitive: `'2.5h'.from_elapsed_time` reads backwards.

## Design

Lane: Standard — new public names and a naming convention. No always-gate area.

### Convention

- **The type carries the meaning; methods are short, generic, and shared across types.** The user chose unit types and `pretty`.
- Units on numbers give a typed value, a plain number in SQL: `.bytes .kilobytes ... .petabytes`, `.nanos .micros .millis .seconds .minutes .hours .days`.
- `pretty` shows it: `1500.millis.pretty` → `1.50s`, `size.bytes.pretty` → `1.46MB`.
- `to_<unit>` converts a typed value to a number: `2560.megabytes.to_gigabytes` → `2.5`. The bare unit says what a number is, and `to_*` converts, as `to_int` and `to_timestamp` do.
- `to_<kind>` reads text: `'2.5h'.to_duration.to_minutes` → `150.0`, `'2.5GB'.to_data_size.to_bytes` → `2684354560`, `'1.5M'.to_count` → `1500000`, the reverse of `pretty_count`. `try_to_duration`, `try_to_data_size`, and `try_to_count` give NULL on bad text, as `try_to_timestamp` does.
- `pretty_count` on any number: `1500000.pretty_count` → `1.50M`. A count has no unit, so it needs no type.
- No `pretty_size` or `pretty_duration` (user's choice): second names for `.bytes.pretty` and `.millis.pretty`, which the ADR excludes.

### What was checked

- Throwaway definitions on the wvlet engine: a unit column prints as its number and keeps its type through `select`, `where`, and `order by`. `_.count` and aggregations after `group by` work.
- **Existing bug, fixed first in #2681:** `agg` without `group by` dropped the type of `n.sum`, so any numeric method after it was left unexpanded.
- Limits: arithmetic on unit values is not typed (`(x * 2).pretty`), and after `group by` a row method before the aggregation (`n.millis.sum`) is not resolved, as `n.sqrt.sum` is not today. Calculate and aggregate first, then add the unit.

### Either way

- Elapsed time takes its unit: there is no default one.
- Units and text as uni, negatives allowed, no comma grouping, half-up rounding by double arithmetic with a tiny epsilon for decimal ties; bad text fails, and a `try_` form gives NULL.
- Stdlib SQL for DuckDB, the wvlet engine, and Trino. Other engines are unsupported for now; they fall back to DuckDB's SQL and may fail.
- The convention and the names go into the naming ADR, and tests run the same specs on all three engines.
