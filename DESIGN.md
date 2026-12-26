# Design principles

Use this page to settle how Wvlet should behave for the people and agents who use it: its syntax, errors, CLI, REPL, UI, and docs. [`PRODUCT.md`](PRODUCT.md) settles what to build. For the contracts of the code, start from [`design/`](design/README.md).

## Syntax

- The [Design Philosophy](website/docs/development/design.md) page owns the syntax rules. Check a new operator against it before writing the parser.
- Give every prefix of a query a result of its own, so that a reader can stop at any line and look at the rows. `group by` without `agg` [follows this rule](website/docs/development/design.md#minor-design-choices).
- Prefer a new statement over a new API call for data operations. The language bindings stay at [open, query, and close](design/embedding.md#api), so that a feature works the same from every language.
- Choose function names by the order in [the naming decision](adr/2026-11-23-stdlib-function-naming.md#choosing-a-name).

## Errors

- Reject what Wvlet can't run correctly, and never repair the text of a query to make it run: [a repaired text is another query](design/parser.md#strict-parsing).
- Write for the author of the query, in the tokens they typed. Compiler names belong in the debug log.
- Suggest a fix only when it compiles, and give no hint when more than one fits. See [messages](design/parser.md#messages).
- Find a mistake before running anything when the compiler can know it, as a build does for [missing source columns](website/docs/syntax/model-pipelines.md#source-columns).

## CLI and REPL

- `wvlet` is [the single command](website/docs/usage/cli-reference.md) of every distribution. A shared option means the same in each; put shared commands in `wvlet-cli-core`, not in one platform's CLI.
- Scripts and agents call the CLI without a terminal. Never wait for input there, and exit with a non-zero status when a statement or a `test` fails.
- A preview writes nothing, and says "unknown" rather than "unchanged" when it can't prove it. See [previewing a build](design/incremental.md#previewing-a-build).

## UI

- Start from the question a person brings, not from the object the server stores. The query list and plans are [details to open](plans/2026-11-28-server-ui-jobs-to-be-done.md#jobs-to-be-done), not the landing page.
- Show state and offer actions. Don't add [a chat interface](plans/2026-11-28-server-ui-jobs-to-be-done.md#alternatives-and-why-not).
- The server decides what a user may do. A hidden or disabled button is a convenience, [never the check](design/server.md#monitoring).
- Write the product name as "Wvlet" in UI text. The command is `wvlet`.

## Docs

- User docs lead with what the reader can do. [`website/AGENTS.md`](website/AGENTS.md) owns their rules.
- Maintainer docs state only what a reader of the code would get wrong. [`design/AGENTS.md`](design/AGENTS.md) owns their rules.
- Copy output and error messages from a real run, and make examples runnable so that CI checks them.
