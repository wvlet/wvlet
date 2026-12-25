# Rewrite the reference docs to teach concepts in order

## Goals

- Readers should build a mental model of Wvlet from the docs, not only look up syntax: what a query is, why each rule exists, and how the pieces fit together.
- Rewrite the existing reference pages in place, in the teaching style of the Rust book: one topic per page, topics in a sensible order, small runnable examples, and the reason behind each rule.
- Keep every fact. A fact on a rewritten page either moves to another page or is listed in the PR as intentionally removed.

## Background

- The Language section is a lookup map, not a path. `syntax/index.md` is a list of links, and `syntax/query-syntax.md` holds 2,100 lines: operator tables, then expressions, then per-operator examples, then patterns. Concepts such as "each line sees only the line above", `_`, "`where` after `agg` is HAVING", and `:` vs `::` are scattered or appear only as table rows.
- Other sections have the same shape at a smaller scale: the Introduction mixes motivation, architecture, and a 210-line feature tour; no page explains how tables, models, builds, and flows relate.
- Constraints:
  - `wvlet run` blocks run in CI (`DocExamplesTest`) and must pass on `tpch.tiny` or inline `val` rows. Parse-only examples (such as `from events`) stay as plain `wvlet` fences.
  - No page URL changes in this plan: new pages are additions, rewritten pages keep their paths. Sections that move off a page need `MovedAnchors`; in-repo links to moved anchors (`stdlib.md` → `#group-by`, `model-pipelines.md` → `#for-loops` and `data-models#declaring-table-schemas`, `development/design.md` → `#relational-operators`, `flow.md` → `data-models#run-a-model-on-a-connector`) get updated in the same PR.
  - The sidebar order drives `llms-full.txt`, so every new page goes into `sidebars.ts`.
  - The previous attempt (#3213) added a separate book and dropped content; this plan does neither.

## Design

Lane: **Standard**. It restructures the user-facing docs, and the order and depth of pages is a judgment call.

### Page shape

- Each topic page is a reference page that teaches: a one-paragraph answer to "what can I do with this, and when", the smallest runnable example, then the concepts one at a time, each with its rule and the reason that matters to the reader (not engine internals).
- Each page ends with a **Reference** section that keeps every option, limit, and edge case for its operators (for example rendezvous sampling, duration units, `append to … on keys`). The teaching part carries the common path.
- New pages get `description` frontmatter, per `design/agent-docs.md`.

### Language section, in order

1. **How a Wvlet query works** (`syntax/index.md`, rewritten): a table flows down through operators; each operator takes a relation and returns one; a line sees only the columns of the line above; `describe` and test runs show the schema at any line. Ends with a map of the section.
2. **Rows and columns** (new): `from` (tables, files, inline values, `sql"..."`), `where`, `select` and `select distinct`, `add` and `add to left`, `exclude`, `rename`, `shift` and `shift to right`, `order by`, `limit`, `sample`, `dedup`.
3. **Expressions and types** (new): literals and quoting (`'...'` vs backquotes), types and casts (`:` vs `::`), NULL, operators including `exists { }` and `in { }`, string `+`, `if` and `case`, arrays, maps, structs, lambdas, dot-call functions, and duration literals and duration filtering.
4. **Grouping and aggregation** (new): `group by` keeps the keys, `agg` adds to them, `_` and `_1`, `where` after `agg` as HAVING, `count`, aggregation without `group by`, `pivot` and `unpivot`.
5. **Combining tables** (new): join kinds and conditions, columns both inputs share, self joins, `concat`, `intersect`, `except`. AsOf Join and Unnest stay as sub-pages.
6. **Window functions** (`window.md`, rewritten).
7. **Naming and reusing queries** (`data-models.md`, rewritten in place): `val` and table constants, `with`, `select as`, `.wv` files and `from 'file.wv'`, models with doc comments, parameters, functions, sharing across files, `in <connector>`.
8. **Declaring types** (new, from `data-models.md`): `table`, `trait`, `type`, mixins.
9. **Statements and scripts** (new): statements and `;`, comments, `for` loops, `show`, `describe`, `explain` (including `explain sql"..."`), `debug`, the `|` table function. Test Syntax stays a sub-page.
10. **Graphs and intervals**: existing pages, light edits.
11. **Functions**: the stdlib tour (rewritten intro: why functions are called with dots), the generated reference (unchanged), and UDFs.
12. **Operator index** (`query-syntax.md`, kept at its URL): every operator and statement in one table, with its SQL equivalent and a link to the page that explains it. `MovedAnchors` takes a per-anchor map, placed on `query-syntax.md` and `data-models.md`, so old links such as `#group-by` and `#for-loops` land on the new pages.

### Where each part of `query-syntax.md` goes

| Old section | New home |
| --- | --- |
| Quick reference, typical flow, Relational Operators | 1 (flow), 12 (tables) |
| Data sources, filtering, column ops, sorting; `from` … `shift`, `limit`, `order by`, `dedup`, `sample` examples | 2 |
| Expressions, conditionals, strings, arrays, maps, structs, lambdas, string concatenation, Duration Queries | 3 |
| Aggregation, `group by`, `agg`, `count`, `pivot`, `unpivot`, Filter → Group → Aggregate | 4 |
| Joins, `concat`, `intersect`, `except`, Join → Filter → Select | 5 |
| Variables, table constants, `with`, Multiple CTEs, doc comments and the Customer Analysis model | 7 |
| Comments, For Loops, inspection commands, Advanced Operations, `show` examples | 9 |
| Update Operations and the Table Management table | `table-management.md`, with a row each in 12 |
| Pivot → Aggregate pattern | 4 |

### Other sections

- **Introduction** (`index.md`): open with the mental model and one example; keep the motivation, the CIDR and VLDB references, the slides, the architecture diagram, and the feature tour, rewritten and reordered.
- **Get Started** (Install, Quick Start, Coming from SQL, Playground, REPL): keep each page's role; edit for flow and links into the new pages. Every current fact stays, including `from 'file.wv'`, `-w`, `describe` + `where`, and the `less` pager.
- **Tables and Databases**: the landing page (`engines/wvlet-engine-tables.md`) opens with where a table lives (engine files, a database folder, a connector) and how to choose; `table-management.md` gets the same page shape as the Language pages.
- **Pipelines**: a new landing page (`syntax/pipelines.md`) explains model vs build vs flow and when to use each. `model-pipelines.md` and `flow.md` (971 lines) get the page shape above: teaching first, a Reference section at the end.
- **Out of scope, with reason**: L-Store, CLI Reference, Connectors, bindings, and Internals are task guides and references already; they get intro edits only where a page lacks a "what and when" paragraph.

### How content is kept

- A script splits each old page into sections and extracts its facts: code blocks, table rows, inline-code tokens, and links. It reports any fact that no longer appears in `website/docs`. Prose facts without such tokens (like the `less` pager) are checked with a per-section list in the PR description, naming where each now lives.
- The PR lists each intentional removal; none is planned.
- `for-ai-agents.md` keeps "the Query Syntax reference for every operator" true, because the operator index lists every operator. The bundled skill links stay valid.

### Delivery

- PR 1: the Language section (1 to 12), anchor redirects, and link updates.
- PR 2: Introduction, Get Started, Tables and Databases, Pipelines.
- Before each merge: build the site, serve it locally, open it in the browser, and wait for the user's approval.

## Alternatives and Why Not?

- Keep `query-syntax.md` as the single page and reorder it: a 2,100-line page cannot teach one idea at a time.
- Teaching chapters with a separate thin reference: splits each fact across two pages, and edge cases drift from the text that introduces them.
- A separate book next to the reference (#3213): rejected by the user.

## Preferences learned

- Context: operator list page. Chose: call it "Cheat Sheet" and add a navbar item. User chose: plain name "Syntax", made the Language section's index page, no extra navbar item. Principle: name pages for what readers look for; one entry point per page.
- Context: stdlib function list layout. Chose: a custom table layout. User chose: follow the playground's function list design, which is already well designed. Principle: reuse a design that already works in the product.
- Context: stdlib tour and generated stdlib reference. Chose: keep two pages. User chose: merge them into one page. Principle: don't split one lookup task across two pages readers can't tell apart.
