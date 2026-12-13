# Volatile ulid_string

The user decided (2026-12-13, query correctness goal) that `ulid_string` is volatile: one value per row and per lambda element, on the engine and in generated SQL. Today both routes evaluate it in the compiler once per query: the engine binds a `Const`, and the SQL holds one ULID literal.

## Semantics

- `select ulid_string` and `list_transform(xs, lambda y: ulid_string())` give a new ULID per row and per element.
- `val id = ulid_string` (or `ulid_string()`) stays one value: a val names a value, and `spec/basic/val.wv` reads it twice and expects the same string. The typer evaluates a native call bound by a val once, at compile time, except inside a lambda: `val ids = list_transform(xs, y -> ulid_string)` is one list whose elements differ.

## Engine

`Binder` binds `ulid_string` as a volatile row function that calls `ULID.newULIDString` per evaluation, like `random()`. The volatile-lambda machinery of #2660 then re-evaluates it per lambda element.

## SQL

No target has a ULID function, so the generator writes one per dialect. A ULID is 26 Crockford base32 characters: 10 for the 48-bit Unix time in milliseconds, 16 for 80 random bits. The generated expression is the concatenation of:

- 10 characters of the query's epoch milliseconds: `substr(alphabet, (ms // 32^k) % 32 + 1, 1)` for k = 9..0;
- 16 characters drawn one by one: `substr(alphabet, floor(random() * 32) + 1, 1)`.

`random()` is volatile on DuckDB and Trino, so each row and each lambda element draws again (checked on DuckDB for `list_transform`). The time part is the query's start, which is what `current_timestamp` gives; ULIDs of one query still sort by time across queries, and stay unique within one by their 80 random bits.

Chosen over:

- A `uuidv7()`-based encoding: per-row time on DuckDB, but Trino has no `uuidv7`, and encoding 128 bits in base32 needs 128-bit integers that Trino lacks. The random-character form is one shape for every dialect.
- A UDF: DuckDB UDFs need the host to register them, which plain generated SQL can't rely on.

Dialects: DuckDB (`epoch_ms(current_timestamp)`, `//`) and Trino (`to_unixtime`, integer `/`). Snowflake, Hive, and others fail closed with `NOT_IMPLEMENTED: ulid_string has no per-row form on <dialect>` until someone can run them; there is no Snowflake or Hive server in local tests.

## Tests

- Engine: per-row and per-element values differ, ULID format (`^[0-9A-HJKMNP-TV-Z]{26}$`), val reads one value.
- SQL: run the DuckDB SQL; distinct values per row and per lambda element; format; time prefix decodes to the query time. Trino SQL text and a parse check. Snowflake and Hive fail closed.
- Update `EngineNativeFunctionTest` ("keep evaluating compiler-implemented native functions at compile time").
- The formatter (`WvletGenerator`) prints `ulid_string` instead of a ULID literal.
