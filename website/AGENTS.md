# Writing website docs

These pages are for people who use Wvlet. Show what they can do with it, and how. Maintainers read [`design/`](../design/README.md) and [`adr/`](../adr/README.md) instead.

A docs-only PR targets `main`, which deploys the site when it is merged. Docs of a feature that isn't in `main` yet go to `develop` with the feature.

- **Lead with the outcome.** Open with what the reader can do and why it is useful, then the shortest working example. Order sections by the reader's tasks, with no-setup uses before configuration.
- **Include a detail only if it changes what readers type, the results they get, the safety of their data, or a choice they make** (such as a speed or cost they can act on). Leave out how the engine does it, optimizer rules, test results, and PR history; put contracts in `design/` and reasons in an ADR.
- **Keep what protects readers.** Data loss, wrong results, security, and compatibility limits stay, in an admonition next to the feature when they can hurt. Say what works before what doesn't.
- **Guide or reference.** Guides carry the common path. Option lists, limits, and edge cases go on a reference page, linked from the guide. Give a niche feature its own page.
- **Revise before adding.** A new feature changes the sentence or example that covers it; don't append a bullet per PR. If a page outgrows its topic, split it.
- **Make examples runnable.** Mark a ```` ```wvlet run ```` block when it runs as is on the TPC-H tables (`nation`, `tpch.tiny.customer`) or inline `val` rows: the page gets a Run button, and CI runs it (`./sbt "docsRunner/testOnly *DocExamplesTest"`). Test it locally with `./sbt docsRunner/fullLinkJS && pnpm run build-runner` before `pnpm --filter website run start`.
- **Set `sidebar_label` (and `title`, if a component comes before the `# ` heading).** Otherwise the sidebar and the browser tab show the file name.
- **A new engine or way to run Wvlet** gets a row in the table of `docs/engines/index.md` and a page under "Run Wvlet Anywhere" in `sidebars.ts`.

Pages under `docs/development/` are for contributors and may describe internals. Benchmark pages report the setup behind their numbers.

## The book

`docs/book/` is *The Wvlet Book*, which a newcomer reads from front to back. Chapters teach the common path and link to the reference pages for options and limits. A chapter never replaces a reference page, so some overlap is expected. The rules above apply, except that teaching order comes before "lead with the outcome".

- **One mental model per chapter.** Open with the question the chapter answers, state the model in plain words, use it to explain each feature, and end with a `## Summary`.
- **Use only what earlier chapters taught.** Project chapters may use an operator early if the text says so and links to its page.
- **Start with the shortest example, then vary it.** Show a query that fails with its real error message, and explain the error with the chapter's model. Say why a rule exists.
- **Copy output, errors, and numbers from a real run.** Use `tpch.tiny.*` for projects, and an inline `val` table of a few rows when readers must see every row. Use neutral names (`mydb`, `dev`).
- **Style:** Title Case headings, *italics* for a new term, function names without parentheses, a `title=` with the file name on file examples, `bash` fences for command output and error messages, code lines under 80 characters, and relative links between chapters. Speak to the reader as "you" or "we".
- **List a new chapter** in `bookSidebar` in `sidebars.ts` and on the introduction page. Don't add placeholder pages.
