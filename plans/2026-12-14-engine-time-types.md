# TIME, TIMETZ, and TIME_NS in the engine

Work items: `2026-11-30-wvlet-duckdb-corpus-choices-and-missing-types-that-need-an-a` (cause "TIMETZ, TIME_NS and TIME values are kept as text", goal: Wvlet query correctness). The coordinator chose on 2026-12-14 to fail closed first (TIMETZ and TIME_NS casts refused, as TIME already is) and then add the types.

## Problem

- The engine has no time-of-day type. A cast to TIME fails (NOT_IMPLEMENTED). Until the fail-closed PR, TIMETZ and TIME_NS kept the input text, and Parquet TIME columns are `AnyT`.
- DuckDB's behaviour, with the session time zone set to UTC as the corpus runs it:

| Query | DuckDB |
|---|---|
| `'16:15:03.5'::TIME`, `'24:00:00'::TIME` | `16:15:03.5`, `24:00:00` (24:00 is valid) |
| `'02:30:00+04'::TIMETZ`, `'02:30:00'::TIMETZ` | `02:30:00+04`, `02:30:00+00` |
| `'12:00:00-05:00:59'::TIMETZ` | offsets keep seconds |
| `'2023-08-20 16:15:03.123456'::TIMETZ` | the date is dropped |
| `'09:00+00'::TIMETZ > '09:01+01'::TIMETZ` | true: ordering is by UTC time |
| `'09:00+00'::TIMETZ = '10:00+01'::TIMETZ` | false: equality is on time and offset |
| `TIME '10:00' + INTERVAL 3 HOUR`, `TIME '23:00' + INTERVAL 2 HOUR` | `13:00:00`, `01:00:00` (wraps) |
| `TIME '10:00' - TIME '09:30'` | binder error |
| `DATE '2024-01-01' + TIME '10:00'` | TIMESTAMP |
| `TIMESTAMP '...'::TIME`, `'10:00+05'::TIMETZ::TIME` | the time of day, the local time |
| `'12:00:00.123456789'::TIME_NS` | keeps nanoseconds |
| `'02:30:00>04'::TIMETZ`, `'12:00:00xyz'::TIME_NS` | conversion errors |

## Design

- **Types:** `PType.TimeT` holds microseconds since midnight in a `Long` (0 to 86,400,000,000 inclusive, for 24:00:00). `PType.TimeTzT` holds DuckDB's packed form in a `Long`: the micros in the high 40 bits and the offset in seconds, biased, in the low 24, so that one `Long` per value keeps vectors primitive. `TIME_NS` waits; casts to it stay refused until a nanosecond type exists, as `TIMESTAMP_NS` text with nanoseconds is refused (#3304).
- **Ordering and equality:** `TimeT` compares as a `Long`. `TimeTzT` sorts by UTC micros (micros minus offset), then by offset, as DuckDB's sort key. Equality compares the whole packed value. `min`, `max`, `arg_min`, `arg_max`, window frames, ORDER BY, and join keys go through the same comparator.
- **Parsing and printing:** `ValueOps.parseTime` (today used inside timestamps) gains a public TIME parser that rejects trailing text and bad offsets, as DuckDB does, and a TIMETZ parser for `+HH`, `+HH:MM`, `+HH:MM:SS`, `+HHMM`, and `Z`. A timestamp's text drops the date. Printing follows DuckDB: fractions without trailing zeros, the offset as `+HH`, `+HH:MM`, or `+HH:MM:SS`.
- **Casts:** text, TIMESTAMP, and TIMESTAMPTZ (in the session time zone, UTC) to TIME and TIMETZ. TIME to TIMETZ adds `+00`. TIMETZ to TIME keeps the local time. TIME and TIMETZ to text. JSON keeps the text.
- **Functions:** `extract`/`date_part` of hour, minute, second, millisecond, microsecond, and epoch. `+`/`-` with an INTERVAL wraps around the day and ignores months and days. `DATE + TIME` gives TIMESTAMP. `hash` of the packed value, as DuckDB's.
- **Parquet:** the scan reads `TIME(MICROS|MILLIS|NANOS)` columns as `TimeT`. DuckDB writes TIMETZ as TIME adjusted to UTC (`isAdjustedToUTC`), which reads back as `TimeTzT` with offset `+00`, as DuckDB reads it. Nested TIME fields follow `ParquetTypes`.
- **Data types:** `toDataType`/`fromDataType` map to `TimestampType(TIME, withTimeZone)`. `typeof` gives `TIME` and `TIME WITH TIME ZONE`.

## Plan

1. Fail closed for TIMETZ and TIME_NS (separate PR, waiting on the floor question).
2. `TimeT`: the type, parsing, printing, casts from and to text and timestamps, ordering, Parquet TIME columns, `extract`. The TIME rows of `types/time` and `test_any_value` compare.
3. `TimeTzT`: the packed value, parsing with offsets, printing, UTC ordering, casts, Parquet. `test_time_tz`, `test_time_tz_collate`, and `timetz_minmax_order` compare.
4. Arithmetic with intervals, `DATE + TIME`, `hash`, JSON round trips.

Each step refreshes `duckdb-known.tsv` from a full corpus run and raises the `types/time` and `function/variant` floors that step 1 lowers.

## Risks

- TIMETZ printing in the corpus comes through JDBC (`OffsetTime`): the runner's normalization decides how `02:30+04:00` compares with `02:30:00+04`. Check `SltDuckDB.typed` before step 3.
- Equality differing from ordering for TIMETZ: a hash join or GROUP BY must use the packed value, and a sort-merge path the UTC key. Grep the comparators that assume `Long` order means equality.
