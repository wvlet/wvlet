# Keep `x = 1` in function arguments as a comparison

## Goals

- `f(x = 1)` in generated SQL means what was written. Reading it as an argument named `x` drops the column and returns wrong rows.

## Background

- Both parsers turn `identifier = expr` in an argument list into a named argument. SQL generation prints only the value.
- A name is real for models, flows, partial queries, `def`s that declare the parameter, table function options, and the SQL parser's own `trim(c from s)`.
- A parser can't tell for a Wvlet `def` call: the definition is found by the Typer, after the arguments were typed and parameters substituted.
- The generated SQL is also the oracle of the engine's conformance tests, so those can't show this bug.

## Design

Lane: Express — a correctness fix with a clear diagnosis and no new syntax. The launch prompt withholds merge authorization: no auto-merge without asking.

- A scalar call's argument is a comparison by default, so a consumer that knows nothing of names is correct. The Wvlet parser also records the name it could be, and only the code that binds arguments to a declared parameter reads it.
- A name that no parameter has is a comparison, as in SQL.
- In `.sql` a scalar call has no argument names. Table functions keep theirs in both languages and print them.
- Tests compare generated SQL with hand-written SQL on the bundled DuckDB, and check the printed SQL of the other dialects.

## Alternatives and Why Not?

- **Print `name = value` in SqlGenerator.** The name is not an expression: it loses quoting, isn't substituted in a model, def, or lambda, and isn't seen by column references. Every other reader of the value stays wrong.
- **Resolve all names before typing.** Member functions are selected by the receiver's type, which isn't known yet.
