# The Wvlet Book: a learning guide beside the reference docs

## Goals

- A newcomer reads the book front to back and comes away with a working mental model of Wvlet, like readers of the Rust book: what a query is, what each operator does to a table, where data lives, and how queries become models, pipelines, and flows.
- Keep the book and the existing docs apart, as Rust keeps *The Rust Programming Language* apart from *The Rust Reference*. The book teaches in order. The existing docs stay whole for lookup and tasks.

## Background

- The existing docs are organized by task (#3030), and the Language section is a map plus one 2,100-line page (`syntax/query-syntax.md`). They are good for lookup, but no page teaches the hard ideas in order:
  - Each line is a function from a table to a table, and the columns change line by line.
  - A `where` before `group by` filters rows. A `where` after `agg` filters groups (SQL's HAVING).
  - Column operators (`add`, `exclude`, `rename`, `shift`) change some columns and keep the rest.
  - After `group by`, each row holds its group's rows, reached with `_`. Windows keep every row.
  - Expressions call functions on values with a dot (`name.upper`).
  - Where data lives: the engine, files, tables, databases, and connectors.
  - A query becomes a model, then a built pipeline, then a scheduled flow.
- Constraints:
  - `wvlet run` blocks run in CI (`DocExamplesTest`) on the browser engine. It can't run connector, `wvlet build`, or schedule examples.
  - `docusaurus.config.ts` builds the `llms-full.txt` order from the sidebars.

## Design

Lane: Standard. It adds a new user-facing documentation section.

- **A separate book.** The chapters live in `docs/book/`, with their own sidebar (`bookSidebar`) and a **Book** item in the navbar. The existing docs, their sidebar, and their URLs don't change: no page is moved, merged, shortened, or deleted to feed the book.
- **Overlap is expected.** A chapter may teach what a reference page lists, as the Rust book overlaps the Rust reference. Chapters link to the reference pages for the full details.
- **Chapters**, one idea each, read in order:
  1. Getting started: install, the shell, the playground, running a `.wv` file.
  2. A first analysis: a hands-on project over TPC-H that grows a query one line at a time.
  3. Thinking in flows: tables in and out, the columns at each line, operator order, column operators, groups, and how SQL clauses map to operators.
  4. Values and expressions: types, null, method calls, strings, arrays, maps, structs, lambdas, `if` and `case`, durations.
  5. Grouping, aggregation, and windows.
  6. Combining tables: joins, asof join, `concat`, `intersect`, `except`, `unnest`, `pivot`.
  7. Naming and reusing queries: `val`, models with parameters, functions, imports, and `table`, `type`, and `trait` declarations.
  8. Where data lives: files, temporary and saved tables, L-Store databases, and writing and changing tables.
  9. Running on other engines: connectors and federation.
  10. Testing queries.
  11. Building pipelines: projects, `wvlet build`, incremental models.
  12. Orchestrating with flows.
- **Examples**: TPC-H (`tpch.tiny.*`) throughout, with inline `val` rows where TPC-H can't show the point. Chapters 1–8 and 10 use runnable `wvlet run` blocks. Chapters 9, 11, and 12 show plain `wvlet` blocks and CLI output.
- **Writing** follows the `technical-writing` and `unslop` skills: tutorial mode for chapters 1–2, explanation for the rest.
- **Delivery**: PR 1 adds the book sidebar and chapters 1–3. Later PRs add chapters 4–6, 7–8, 9–10, and 11–12, one PR at a time.
- Each PR runs `DocExamplesTest` and the website build.

## Alternatives and Why Not?

- **Rewrite the existing pages in place.** Mixes teaching with lookup again, and loses reference content that readers rely on.
- **One sidebar with Book, Guides, and Reference parts.** Tried in the first draft of #3213. It moved and trimmed existing pages, and the user rejected it.

## Preferences learned

- Context: Rust-book-style docs. Chose: one sidebar, with the Quick Start and other pages folded into the book. User chose: a separate book, with the existing docs kept whole. Principle: add new learning material beside the reference; don't move or cut existing docs to make room for it.
