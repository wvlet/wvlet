# ADR: Rank Completions by the Position Read From Tokens

Date: 2026-11-29 · PR #2700

## Context

Monaco and VS Code score how well a candidate matches the typed text and break ties by `sortText`, or by label without one. `wh` therefore selected `when`, and aggregates mixed with the functions of a column's own type. The text being typed rarely parses, so a plan can't say what is expected at the cursor.

## Decision

- The order of the list that `CompletionProvider` returns is the ranking. Clients turn the index into `sortText`; the item fields and the JSON of `getCompletionItems` carry no rank.
- `CompletionPosition` reads the position (statement, relation, value, after an operand, a fixed word) from the tokens before the word. Broken tokens give an alphabetical list.
- Candidates are ranked, not filtered by position, since a wrong guess would make a valid name impossible to complete. Tables of the default catalog are offered in every position.
- Where a name is expected and none is typed, the text is completed with a placeholder name, so that `from ` and `select ` have models and columns. It is not inserted when a value already follows the cursor and the text parses.
- The definition being written is left out, also when its saved copy is in the workspace.

## Consequences

- A client that sorts by label loses the ranking; a new one must keep the list order.
- The order decides ties only: typing all of `or` selects `or`, not `order`.
- A new query operator must be added to `CompletionPosition.queryOperators` and, when it takes operands, to `operatorTokens`.
