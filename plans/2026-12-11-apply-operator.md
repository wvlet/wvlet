# `apply` for query fragments and built-in operators

## Goals

- Graph and interval operators are written `| reachable(src, dst)` in the docs, while every other step (`where`, `agg`, `order by`) is a keyword on its own line; the `|` lines look like a different language.
- Give fragment and operator calls a keyword that says "this step takes the rows so far and returns new rows", so the input and output of the step are visible.
- Show the keyword highlighted wherever Wvlet code appears: the docs site, the playground and UI editor, and VS Code; CDN users of the Prism and highlight.js packages get it with the next release tag, which publishes both packages.

## Background

- `|` is already optional before every step; a name alone on a line is parsed as a fragment or operator call (`PartialQueryApply`). The `|` in the graph docs is only a habit.
- `call` is taken (`call tool(...)` starts a separate statement), so it can't be reused.
- The standard library defines a DuckDB function named `apply`, so the word can't become a reserved keyword.
- The docs site pins the npm-published `@wvlet/prismjs-wvlet@2026.1.1`, which predates `flow`, `stage`, `reshape`, and `table`; grammar changes in the repo never reach wvlet.org.

## Design

- Lane: Standard, a new user-facing syntax form; the user chose `apply` in the conversation.
- User flow: write `apply name` or `apply name(args)` as a step, e.g. `from org apply reachable(manager, employee) where origin = 'ann'`; it behaves exactly like `| name(...)` and the bare name.
- `apply` is a soft keyword: only `apply` followed by a name is the step; `apply(...)` elsewhere stays the DuckDB function.
- `|` and the bare name keep working; no deprecation.
- Generated Wvlet text prints `apply` instead of `|` for fragments, `reachable`, and `connected_components`.
- Docs (every `| fragment` example, not only graph and interval pages), the bundled skill, `for-ai-agents.md`, and the graph and interval specs switch to `apply`; `for-ai-agents.md` and the skill get an `apply` operator row.
- Highlighting: add `apply` to the Monaco (playground and UI), VS Code TextMate, Prism, and highlight.js keyword lists, and rebuild the committed highlight.js `dist`.
- The docs site links the workspace Prism package instead of the npm one, and the site deploy and doc-build filters include `prismjs-wvlet/**`, so a grammar change alone redeploys the site.
- Completion offers `apply` as an operator after a query step.
- Tests cover the three forms parsing alike, `apply` staying a function name, and `apply reachable` producing the same SQL as `| reachable`.

## Alternatives and Why Not?

- `call`: already a statement keyword with a different meaning.
- `pipe`: a filler word that says nothing about the step.
- No keyword (bare name): already works, but still reads as a function call rather than a step.
- Keyword clauses per operator (`reachable from a to b`): more parser work per operator, and user fragments would still need a call form.
- Publishing a new Prism package instead of linking the workspace: the site would lag the repo again at the next grammar change.
