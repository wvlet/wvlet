# Writing website docs

These pages are for people who use Wvlet. Show what they can do with it, and how. Maintainers read [`design/`](../design/README.md) and [`adr/`](../adr/README.md) instead.

A docs-only PR targets `main`, which deploys the site when it is merged. Docs of a feature that isn't in `main` yet go to `develop` with the feature.

- **Lead with the outcome.** Open with what the reader can do and why it is useful, then the shortest working example. Order sections by the reader's tasks, with no-setup uses before configuration.
- **Include a detail only if it changes what readers type, the results they get, the safety of their data, or a choice they make** (such as a speed or cost they can act on). Leave out how the engine does it, optimizer rules, test results, and PR history; put contracts in `design/` and reasons in an ADR.
- **Keep what protects readers.** Data loss, wrong results, security, and compatibility limits stay, in an admonition next to the feature when they can hurt. Say what works before what doesn't.
- **Guide or reference.** Guides carry the common path. Option lists, limits, and edge cases go on a reference page, linked from the guide. Give a niche feature its own page.
- **Revise before adding.** A new feature changes the sentence or example that covers it; don't append a bullet per PR. If a page outgrows its topic, split it.
- **Make examples runnable.** Mark a ```` ```wvlet run ```` block when it runs as is on the TPC-H tables (`nation`, `tpch.tiny.customer`) or inline `val` rows: the page gets a Run button, and CI runs it (`./sbt "docsRunner/testOnly *DocExamplesTest"`). Test it locally with `./sbt docsRunner/fullLinkJS && pnpm run build-runner` before `pnpm --filter website run start`.
- **Every `wvlet` block must parse.** The same test checks it. Mark a block `wvlet skip` only when it isn't a complete statement, such as a single `where` line. Don't paste a result into a `wvlet` block: a `run` block shows its own.
- **Plain `wvlet` blocks run too**, page by page, and the book's commands chapter by chapter. A new example that reads a table which the page doesn't make needs it in `spec/docs/<page>.wv`; see [testing](../design/testing.md#ratchets-and-gates).
- **Copy an output from a real run**, whole. CI compares the ones that follow an example. Give a settings example the file's name in `title`, so that CI loads it.
- **List every CLI command and option in `docs/usage/cli-reference.md`**, in a ```` ```bash title="Usage" ```` block and an option table. CI compares them with the CLI and checks the `wvlet ...` command lines of every page (`./sbt "cli/testOnly *CliReferenceTest"`).
- **List every setting with its default** in the table of its kind: environment variables in `docs/usage/cli-reference.md`, server files in `docs/usage/remote-server.md`, connector properties on the page of the connector. CI compares them with the code (`./sbt "server/testOnly *SettingsReferenceTest"`).
- **Mark what the newest release doesn't have**, in the PR that documents it: `*Not released yet: newer than 2026.12.3.*`, with the version of the newest release (`git tag`). Mark what readers type or rely on, such as a command, option, setting, function, or page, and also a change of who can read data. Don't mark fixes. If only a part is new, name it: `` *Not released yet: newer than 2026.12.3 (`--days`).* ``. CI checks the format, and [a check at each release](../design/releasing.md#marks-of-unreleased-features) finds old marks.
  - For a page or a section, make it a paragraph right below the heading. For a table row, list item, or sentence, put it at the end.
  - Name the feature also in the list of `docs/for-ai-agents.md`, if that page mentions it. The bundled skill gets no marks, since each release ships its own.
- **Set `sidebar_label` (and `title`, if a component comes before the `# ` heading).** Otherwise the sidebar and the browser tab show the file name.
- **A new engine or way to run Wvlet** gets a row in the table of `docs/engines/index.md` and a page under "Run Wvlet Anywhere" in `sidebars.ts`.

Pages under `docs/development/` are for contributors and may describe internals. Benchmark pages report the setup behind their numbers.

## The book

`docs/book/` is *The Wvlet Book*, which newcomers read from the first chapter to the last. Chapters teach the common uses and link to the reference pages for options and limits. Don't remove text from a reference page because a chapter covers the same topic. The rules above apply, except that a chapter follows its teaching order instead of leading with the outcome.

- **Teach one mental model per chapter.** Open with the question the chapter answers, and state the model as a literal rule, such as "each line takes a table and returns a table". Use the rule to explain each operator. End the chapter's last page with a `## Summary`.
- **Split a chapter into sections.** A chapter is a folder, `docs/book/<topic>/`. Its `index.md` has the question, the rule, and a list of the sections, and each section is a page. A short project can be one page. Keep numbers out of paths, so that a page keeps its URL when the order changes.
- **Pick the mode first.** A project chapter is a tutorial. Each step has a visible result, the text says what readers see, and an explanation is one clause and a link. A concept chapter explains why the rules exist.
- **Use only what earlier chapters taught.** A project chapter can use an operator early if it links to the operator's page.
- **Start with the shortest example.** Then change one thing at a time. Show a query that fails, with its real error message, and explain the error with the chapter's model.
- **Copy output, errors, and numbers from a real run.** Use `tpch.tiny.*` in projects. Use an inline `val` table of a few rows when readers must see every row. Use neutral names such as `mydb` and `dev`.
- **Write literally.** Talk to the reader as "you". Avoid metaphors, "let's", and colons in the middle of a sentence. Code doesn't see, know, or want anything.
- **Follow the Rust book's format.** Use short Title Case headings that name the topic, such as "Null Values", and state the point in the first sentence below. Use *italics* for a new term, function names without parentheses, and relative links between chapters. Put the file name of an example in `title=`. Use `bash` fences for command output and error messages, and keep code lines under 80 characters.
- **List a new page** in `bookSidebar` in `sidebars.ts`, with its number in `sidebar_label`. List a new chapter on the introduction page, and a new section on the opening page of its chapter. Don't add placeholder pages.
