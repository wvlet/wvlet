# ADR: Complete Functions After a Dot by Compiling a Probe Query

Date: 2026-11-29 · PR #2675

## Context

Completion after a dot needs the type of the value before it (`1.`, `name.upper.`, `concat(name.`). The text being typed rarely parses, and a parsed plan keeps no expression for the incomplete part. Looking up the name before the dot among the columns only worked for a bare column.

## Decision

- `MemberReceiver` finds the expression before the dot, its operator, and the query above it from tokens, without parsing. It gives up on broken tokens: the scanner must report errors as tokens, or an unclosed interpolated string never ends.
- `CompletionProvider` compiles `<query above> select (<expression>) as ...` and reads the column's type. Text after the cursor is left out, so the rest of the line can be incomplete. In a `val`, a `def`, or `from`, the query above is only the earlier definitions, with the arguments of a `def` as typed columns.
- The list follows the compiler's function lookup (numeric and any widening, hiding, target engine). Functions returning `A` or `array[A]` take their type from the value they are called on, since the compiler leaves the parameter unbound.
- `select n.n_name.` offers nothing while the compiler gives a chained call on a qualified column a NULL result.

## Consequences

- Any expression the compiler can type completes, with no parser error recovery. One the compiler cannot type (struct literals, `if`) completes nothing.
- A request compiles a small query once or a few times.
- A new query operator whose expressions read columns must be added to `MemberReceiver.expressionOperators`.
