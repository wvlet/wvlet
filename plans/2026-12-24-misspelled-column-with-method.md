# Fail the plan on a misspelled column that a method is called on

## Goals

- `wvlet build`, also with `--dry-run`, fails before anything runs on `emial.lower`, as it does on `emial`.

## Background

- `MissingColumnCheck` skips `x.y` when `x` is neither a column nor a relation of the input, because `x` may be a schema or a relation that the engine knows. The same holds for `x.f(y)`.
- Measured on the wvlet engine and DuckDB, with the same results: `emial.lower`, `emial.trim.lower`, and `emial.substring(1, 2)` pass the plan in every operator. `emial.length` and `emial.to_int` fail it, because the typer resolves them without knowing the type of `emial`.

## Design

- Lane: Express, a fix with a clear diagnosis. The goal's items are approved already.
- The check reports `x` in `x.f` and `x.f(y)` when `f` is a method of a standard library type.
- It doesn't when `x` is a column, a value, a relation named anywhere in the query, or a schema or connector.
- Name lookup and typing don't change, so neither do the Lean models or the generated SQL.

## Alternatives and Why Not?

- Report every unknown qualifier: also covers `adress.city`, but rejects names that only the engine knows, such as `my_sequence.nextval`.
- Report it from the typer: changes the name lookup that the Lean model covers, with no gain.
