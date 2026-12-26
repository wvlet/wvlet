# Methods in sensor and route conditions

## Goals

- `wait until _.s.upper = 'AB'` works, as `where s.upper = 'AB'` does, on the Wvlet engine and DuckDB. So does `case _.s.upper = 'AB' -> x` in `route`.
- A flow parameter named like a function without arguments (`rank`) stays the parameter, in `where`, `wait until`, and `route`.

## Background

- The typer inlines a method of the standard library by the type of its receiver. It gave `_` no type, so `_.s` had none and `.upper` stayed a member access, which fails when the query runs. A bare `s.upper` worked.
- A route case is neither an expression nor a plan, so the typer's passes skip its condition.

## Design

- Lane: Express, a fix with a clear diagnosis.
- `_.x` has the type of column `x` of the input row. An `_.x` that is no column is typed as before.
- Flow parameters are looked up as model parameters are, before a function is expanded.
- Each route condition is resolved as a `where` over the route's input.

## Alternatives and Why Not?

- Type `_` as the whole row everywhere: also changes how `_.count` and row methods are looked up, with no need here.
- Resolve the condition in the flow executor: leaves the editor and compile-time checks without types.
