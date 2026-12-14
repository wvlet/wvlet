# Rewrite the docs as a book: chapters that build a mental model, then reference

## Goals

- A newcomer reads the docs front to back and comes away with a working mental model of Wvlet, like readers of the Rust book do: what a query is, what each operator does to a relation, where data lives, and how queries become models, pipelines, and flows.
- Separate the three kinds of pages that are mixed today: the learning path (book chapters), task how-tos (guides), and lookup pages (reference). Each page does one job.
- Rewrite most language pages for that path, and keep every existing URL working.

## Background

- The sidebar was reorganized by task in #3030 (`plans/2026-12-11-docs-structure.md`), but the pages themselves weren't rewritten for learning. The Language section is a map (`syntax/index.md`) plus one 2,100-line page (`syntax/query-syntax.md`) that mixes a quick reference, an operator catalog, an expressions tour, and recipes.
- The hard concepts have no page of their own; readers piece them together from examples:
  - Each line is a function from a relation to a relation, and the schema changes line by line.
  - Operator order carries meaning: a `where` after `group by`/`agg` filters groups (SQL's HAVING); `select` is optional and can come last.
  - Column-level operators (`add`, `exclude`, `rename`, `shift`) change a few columns and keep the rest, unlike SQL's `SELECT` list.
  - After `group by`, a relation holds groups: keys plus the group's rows, reached with `_`. Windows keep every row; `group by` collapses rows.
  - Expressions use method calls on values (`name.upper`, `price.round(2)`), backed by the standard library.
  - Where data lives: the in-process engine, temporary vs saved tables, files, L-Store databases, and connectors that turn the same query into another engine's SQL.
  - A query becomes reusable as a model (a function returning a relation), then a built pipeline, then a scheduled flow.
- The Introduction (`index.md`, 330 lines) argues why Wvlet exists and tours features; the Quick Start teaches operators one at a time without a goal.
- Constraints:
  - `wvlet run` blocks run in CI (`DocExamplesTest`) on the TPC-H tables or inline `val` rows, and get a Run button.
  - Doc ids are file paths, and `sidebars.ts` drives the `llms-full.txt` order; moved pages need redirects in `docusaurus.config.ts`, moved anchors need `MovedAnchors`.
  - `website/AGENTS.md`: write for users, leave internals to `design/`; one line per paragraph.
  - The bundled skill links to six doc URLs: `syntax/query-syntax`, `syntax/flow`, `engines/wvlet-engine-lstore`, `usage/federated-queries` (+ reference), and `for-ai-agents`.
  - `DocExamplesTest` runs blocks on the browser engine, so it can't run connector, `wvlet build`, or schedule examples.
  - `MovedAnchors` sends every unknown anchor of a live page to one target page.

## Design

Lane: Standard — it rewrites most user-facing docs and changes the site's structure.

- **Three parts in the sidebar**, in reading order:
  - **The Wvlet Book**: numbered chapters under `docs/book/`, read in order. Each chapter opens with what the reader will be able to do, builds one idea at a time on runnable examples, and ends with a short summary and links to the matching reference.
  - **Guides**: task pages that already exist (connectors, federated queries, graphs, intervals, UDFs, catalog import, CLI, shell, UI, VS Code, Slack, remote server, bindings), edited lightly to point back to the chapter they build on.
  - **Reference**: lookup pages: operators, expressions, standard library, CLI, tables and databases, federated queries, grammar. `syntax/query-syntax.md` becomes the operator reference: one section per operator with its forms and a short example, with the tutorial prose moved into chapters.
  - Internals stays as it is.
- **Chapters** (a draft; each one absorbs the pages listed):
  1. Getting Started: install, the shell, the playground, running a `.wv` file (Install, Quick Start setup, Playground, Shell basics).
  2. A First Analysis: a hands-on project that answers one question over TPC-H, growing the query a line at a time and checking each step, like the Rust book's guessing game.
  3. Thinking in Flows: the core model; relations in, relations out, schema per line, operator order, column-level operators vs `select`, and how SQL's clauses map onto it (from Coming from SQL).
  4. Values and Expressions: types, null, method calls, strings, arrays, maps, structs, lambdas, `if`/`case`, durations (from Query Syntax's expressions and the stdlib tour).
  5. Grouping, Aggregation, and Windows: what a grouped relation holds, `agg`, filtering groups, and windows that keep rows.
  6. Combining Relations: joins, columns both inputs have, asof join, `concat`/`intersect`/`except`, `unnest`, `pivot`.
  7. Naming and Reusing Queries: `val`, models with parameters, functions, imports across files, `table`/`type`/`trait` declarations (from Data Models).
  8. Where Data Lives: the engine's catalog, files, temporary and saved tables, L-Store databases, writing and changing tables (from Tables and Files, Managing Tables, Save Tables in a Database).
  9. Running on Other Engines: connectors compile the same query to DuckDB, Trino, or Snowflake SQL; when to choose which; federation in one section with a link to its guide.
  10. Testing Queries: `test` lines, debugging a query in the middle of a flow (from Test Syntax).
  11. Building Pipelines: projects, `wvlet build`, incremental models (from Model Pipelines).
  12. Orchestrating with Flows: stages, dependencies, retries, schedules (from Flow & Stage Syntax; option tables move to reference).
- **Where each page goes** (pages not listed keep their URL and part):
  - Into chapters (old URL redirects): `syntax/quick-start` (setup → 1, walk-through → 2); `syntax/window` → 5; `syntax/asof-join`, `syntax/unnest` → 6; `syntax/data-models` → 7; `engines/wvlet-engine-tables`, `syntax/table-management`, `usage/databases` → 8; `connectors/index` → 9; `syntax/test-syntax` → 10; `syntax/model-pipelines` → 11; `syntax/flow` → 12 (option and CLI tables → a flow reference page).
  - Guides: `usage/install` and `usage/playground` (chapter 1 keeps the short path and links to them), `syntax/coming-from-sql` (running SQL, `to_wvlet`, dbt migration; the clause-to-operator mapping lives in chapter 3 only), `usage/repl`, `usage/cli`, connector pages (`engines/duckdb`, `trino`, `snowflake`, `connectors/oltp`, `usage/connectors`, `usage/federated-queries`, `usage/catalog-import`), `syntax/graphs` (+ components, reachable), `syntax/intervals`, `syntax/user-defined-functions` (+ `udf-security`), `engines/wvlet-engine-lstore`, `engines/wvlet-engine-table-keys`, `engines/wvlet-engine-sample-data`, `for-ai-agents`, tools and bindings pages.
  - Reference: `syntax/index` becomes the Reference landing page (keeping its `MovedAnchors`), `syntax/query-syntax` (operators), a new expressions page, `syntax/stdlib` + `syntax/stdlib-reference`, `engines/wvlet-engine-tables-reference`, `usage/federated-queries-reference`, `usage/cli-reference`, flow reference, grammar pages.
- **Introduction** shrinks to what Wvlet is, who it's for, and how to read the book; the motivation essay moves to Design Philosophy.
- **One running data set**: TPC-H (`tpch.tiny.*`) throughout, with inline `val` rows where TPC-H can't show the point. Chapters 1–8 and 10 use runnable `wvlet run` blocks; chapters 9, 11, and 12 show plain `wvlet` blocks and CLI output, since CI can't run connectors, builds, or schedules.
- **URLs and anchors**: an absorbed page's URL redirects to its chapter. Deep links to a split page (`quick-start`, `flow`, `query-syntax`) resolve through a per-anchor map: `MovedAnchors` gains an anchor → page table, kept on the redirect target.
- **Bundled skill and `for-ai-agents.md`**: the PR that moves a page updates the skill's link to it; syntax doesn't change, so neither needs other edits.
- **Delivery**: a PR chain, so each PR is reviewable:
  - PR 1: `book/` skeleton, the new sidebar, the Introduction, and chapters 1–3 (the mental model core).
  - PRs 2–5: chapters 4–6, 7–8, 9–10, 11–12, each moving its source pages and adding redirects.
  - PR 6: reference cleanup (operator reference, expressions reference) and the guides' back-links.
- Writing follows the `technical-writing` and `unslop` skills: tutorial mode for chapters 1–2, explanation for the rest, reference pages kept dry.
- Internals stays the last part of the one sidebar, so `llms-full.txt` keeps covering it.
- Each PR runs `DocExamplesTest` and the website build (broken links fail it).

## Alternatives and Why Not?

- **Keep task-based sections and rewrite pages in place.** Reads as a manual, not a path; the concepts in Background still have no home.
- **One long tutorial page.** Hard to link to, and it would become the next 2,000-line page.
- **Write the book outside the docs (a separate site).** Two places to keep current, and search and `llms-full.txt` would miss it.
