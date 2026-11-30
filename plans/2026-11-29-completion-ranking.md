# Rank completion suggestions by context

## Goals

- The first suggestion is usually the one wanted, in the Playground and in VS Code.
  - `from nation`, newline, `wh` + Enter inserts `where`, not `when`.
  - `from na` offers the tables and models that `from` can read, first.
  - After a dot on a column, the functions of the column's own type come before the aggregates.

## Background

- `CompletionProvider` returns an unordered candidate list. Neither client sets `sortText`, so Monaco and VS Code break ties between equally good prefix matches alphabetically: `when` beats `where`, and an aggregate such as `arbitrary` lands among string functions.
- Both editors score how well the typed prefix matches first and use `sortText` only for ties. Ranking therefore orders the list but cannot lift a worse match over a better one.
- The provider offers names defined in source files, but never the tables of the compiler's default catalog. The Playground's TPC-H tables exist only there, so `from na` has no table to offer.
- The text being typed usually doesn't parse, so the position must come from tokens, as `MemberReceiver` already does (adr/2026-11-29-completion-probe-query.md).

## Design

Lane: UI — ordering, plus the table names the request asks for; no new screen, setting, or persisted state. The prototype card decides.

- User flow: type as today. The list opens with the likely candidate selected; Enter accepts it. Every valid candidate stays in the list, so a wrong guess costs a few more keystrokes or arrow keys.
- The order of the returned list is the ranking. Each client turns the index into `sortText`; the item's fields and the JSON of `getCompletionItems` do not change.
- The tables of the default catalog's default schema are offered in every position (except after a dot); the position decides only their rank. VS Code has no such catalog; there its workspace tables and models rank first.
- The tokens before the cursor give the position:
  - **Statement start** (also in `{` and after `concat`): statement heads (`from`, `select`, `model`, ...).
  - **Relation** (after `from`, `join`, `intersect`, `except`, and a comma in `from`): tables and models, then vals, then other definitions.
  - **After an operand**: on a new line, query operators, then words that continue an expression (`and`, `as`, ...); on the same line, the reverse. An unfinished `if`/`case` puts its `when`/`then`/`else` first.
  - **Expression** (after `select`, `where`, `,`, `(`, `=`, ...): columns, then vals and functions, then expression keywords.
  - **Fixed word** (after `group`, `order`, `left`, `case`, ...): the word that must follow (`by`, `join`, `when`).
  - A complete definition followed by a new line is a statement start. `save to`, `append to`, and `describe` read or write a relation.
  - **Unknown** (broken tokens): alphabetical, as shown today.
- After a dot: columns, user-defined methods, the own type's functions, wider types' functions, then aggregates. Alphabetical inside a group, except columns, which keep schema order.
- The name being typed is no longer offered back as a column (`select n` offered `n` first).
- A definition is not offered inside its own body.
- Typing all of a short word selects it: `or` on a new line selects `or`, not `order`.
- CTE names (`with p as {...}`) are not offered today and stay out of scope.
- Tests cover the order for each position, the three reported cases, and catalog tables; a browser check covers what Monaco actually selects. `website/docs/usage/vscode.md` gains a line on the order.

## Alternatives and Why Not?

- **Add a `sortText` or `rank` field to each item.** Changes the JSON contract and the SDK types to carry what the list order already can.
- **Remove candidates that don't fit the position.** A wrong guess about the position would make a valid name impossible to complete; ranking degrades to a longer list instead.
- **Rank in the clients.** Two TypeScript implementations, neither with the tokens or types.
