# Generate UUIDv7 and NanoId, and encode UUIDs in Base62

## Goals

- Queries can generate time-ordered UUIDs and short random ids, and shorten UUIDs for URLs, with the implementations uni already has.

## Background

- The stdlib has `uuid` (version 4, new per row, typed `string`) and `ulid_string` (evaluated once, when the query is bound).
- `uuid` is a known type name without any methods. The engine keeps UUIDs as text.
- uni's `Base62` encodes 128-bit values as 22 characters in the same order. It does not encode arbitrary bytes.
- `+` concatenates only when a side is exactly `string`.

## Design

Lane: Standard. It adds public functions and a type, and changes the type of `uuid`.

- User flow: `select id = uuidv7`, `id.to_base62`, `s.from_base62`, `nanoid(10)` on the default wvlet engine or the playground. A string column becomes a UUID with `s.to_uuid`. NULL gives NULL, and bad input is an error.
- `trait uuid extends string`: values are lowercase text on every engine, and string methods keep working. Names don't repeat the type (user).
- #2681's pattern: the operator rules and their Lean models do not change, and a chained method must not return an empty value.
- `uuid`, `uuidv7`, `s.to_uuid`, and `s.from_base62` return the `uuid` type (user). `uuid + uuid` and `1 + uuid` become errors on SQL databases; on the wvlet engine `+` still concatenates them. `uuid + '-x'` still works, which on Trino needs casts to `string` to print `varchar` (any non-string operand of `+` failed there). #2683 documents the same limit for its unit types.
- `uuidv7` runs on the wvlet engine (uni) and DuckDB (its own function).
- `s.to_uuid: uuid` on the wvlet engine, DuckDB, and Trino. The engine takes the 36-character form only; DuckDB's cast is more lenient.
- `id.to_base62: string` and `s.from_base62: uuid`, for any UUID version, on the wvlet engine.
- `nanoid` / `nanoid(size)` / `nanoid(size, alphabet)` on the wvlet engine. Sizes are 1 to 1024; alphabets have 1 to 255 distinct characters, without surrogate pairs.
- `uuidv7` and `nanoid` are volatile: evaluated for every row and call, never folded, shared, or moved.
- Only the wvlet target rejects unsupported calls at compile time ([stdlib](../design/stdlib.md#dialect-contexts)). Elsewhere they become calls to functions the database lacks, and fail there.
- Tests cover formats, order, round trips, bad and NULL input, a value per row and call, string methods on `uuid`, and Scala.js.

## Alternatives and Why Not?

- **Teach `+` the `uuid` type.** Needs `TyperRules`, `RewriteExpr`, and their Lean models to change.
- **Keep `uuid` a `string`.** No query changes, but `uuid.to_base62` would give NULL without an error.
- **`uuid_to_base62` on strings.** Repeats in the name what the receiver type says (user).
- **Native functions like `ulid_string`.** One value for the whole query.
- **SQL variants of Base62 and NanoId.** 128 bits exceed Trino's decimals, and SQL `random()` is not a secure source.
- **ULID/UUID conversion (the linked section), timestamp extraction, PrefixedULID.** Not in the named list; can follow.

## Preferences learned

- Context: Base62 of UUIDs. Chose: `s.uuid_to_base62`. User chose: names without the type, as Wvlet has types. Principle: the receiver type carries the meaning.
- Context: `+` on the new type. Chose: extend the Lean-modelled `+` rule. User asked: to follow #2681's pattern. Principle: leave the operator rules alone.
