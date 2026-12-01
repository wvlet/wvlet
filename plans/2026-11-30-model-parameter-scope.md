# A model's body doesn't see its caller's parameters

## Goals

- `from r` inside `model m(v: int)` returns the same rows as `from r` anywhere else. Today a column `v` of `r` is silently replaced by the argument of `m`, on DuckDB and on the engine.

## Background

- `GenSQL.expandModelScan` made the context of the body a child of the caller's context, and names are replaced by what the scope binds: scoping was dynamic.
- The chain of contexts is also the stack that finds recursion and limits the depth.
- Arguments are resolved in the caller's scope before the body is entered, so nothing needs the inheritance.

## Design

Lane: Standard. The direction was shown to the user before this session, who then asked for the fix. Merging is not covered.

- The scope of a body is a child of the scope of the nearest context outside any model, plus its own parameters. The `outer` chain stays.
- vals and for-loop variables stay visible.
- A call that leaves an argument out no longer picks up the caller's parameter of that name.
- Flow parameters don't go through scopes (`FlowParams` rewrites stage bodies), so they are unaffected.
- Tests compare both routes with hand-written SQL, and a spec runs through the runner.

## Alternatives and Why Not?

- **Types.** `inlineModel` resolves the types of an inlined body in the caller's context, so a column argument can take the type of a caller's parameter of its name. It is on main too, and no wrong rows were found, so it is left for a change of its own.
