# Design principles

Use this page to settle how Wvlet should behave for the people and agents who use it: its syntax, errors, defaults, CLI, REPL, activity logs, UI, and docs. [`PRODUCT.md`](../PRODUCT.md) settles what to build. For the contracts of the code, start from [the index](README.md).

## Syntax

- The [Design Philosophy](../website/docs/development/design.md) page owns the syntax rules. Check a new operator against it before writing the parser.
- Give every prefix of a query a result of its own, so that a reader can stop at any line and look at the rows. `group by` without `agg` [follows this rule](../website/docs/development/design.md#minor-design-choices).
- Ask for a schema [only where one is needed](../website/docs/development/design.md#require-fixed-schema-only-when-necessary), such as when writing to a table or file, so that a query keeps working when its source gains a column.
- Prefer a new statement over a new API call for data operations. The language bindings stay at [open, query, and close](embedding.md#api), so that a feature works the same from every language.
- Choose function names by the order in [the naming decision](../adr/2026-11-23-stdlib-function-naming.md#choosing-a-name).

## Errors

- Reject what Wvlet can't run correctly, and never repair the text of a query to make it run: [a repaired text is another query](parser.md#strict-parsing).
- Write for the author of the query, in the tokens they typed. Compiler names belong in the debug log.
- Suggest a fix only when it compiles, and give no hint when more than one fits. See [messages](parser.md#messages).
- Find a mistake before running anything when the compiler can know it, as a build does for [missing source columns](../website/docs/syntax/model-pipelines.md#source-columns).

## Defaults

- A command without options does what most users want, and does it well. If the docs tell most people to add an option, its value should be the default.
- Before adding an option, try to choose the value: from the machine, the data, the project, or the profile. Add the option only when users need different values and Wvlet can't tell which.
- Put what stays the same between runs in `wvlet.json` or the profile, so that nobody repeats it on each command line.
- Safety comes before convenience. The default never widens access, sends data out, or runs others' code, and those choices stay explicit. Limits that protect the system are on by default. See [`SECURITY.md`](../SECURITY.md#principles-for-contributors).
- When a default can't work, fail with a message that says what to set.

## CLI and REPL

- `wvlet` is [the single command](../website/docs/usage/cli-reference.md) of every distribution. A shared option means the same in each; put shared commands in `wvlet-cli-core`, not in one platform's CLI.
- Daily work on a project is verb first: `wvlet build`. Everything else is `wvlet <noun> <verb>`, such as `wvlet store check`. Names are in lower case joined by `-`, and say what people call the thing, not its name in the code.
- A new top-level command needs the maintainer's approval, since each one makes `wvlet -h` harder to read. Put a command in a group first. `CommandHelpTest` holds the approved names and the rules on names and headings.
- `wvlet` and every group without a command print the same help as with `-h`, and wait for nothing. `wv` is the interactive shell in every distribution, and `wvlet repl` is the same.
- A command that talks to a server works without options: it uses the server of the last sign-in, or the local one, and says which. See [the server a command uses](../website/docs/usage/cli-reference.md#wvlet-server).
- Scripts and agents call the CLI without a terminal. Never wait for input there, and exit with a non-zero status when a statement or a `test` fails.
- A preview writes nothing, and says "unknown" rather than "unchanged" when it can't prove it. See [previewing a build](incremental.md#previewing-a-build).

## Activity logs

- Decide what a new feature records when you design it: who ran what, when, for how long, how much it read and returned, and how it ended. Record failures and cancels too, since they show what to fix.
- Collect the records as L-Store tables, not as text files or a store of their own, so that people and agents analyze them with Wvlet queries. The server's [job history](jobs.md#storage) is the example: small, frequent writes go to the OLTP store, and its mirror carries them into L-Store.
- Recording must not slow down or fail the work it describes. [`JobRecorder`](jobs.md#recording) writes in the background for this reason.
- Logs hold people's queries. Redact secrets, limit who can read them, and give them a retention period. See [`SECURITY.md`](../SECURITY.md#principles-for-contributors).

## UI

- Start from the question a person brings, not from the object the server stores. The query list and plans are [details to open](../plans/2026-11-28-server-ui-jobs-to-be-done.md#jobs-to-be-done), not the landing page.
- Show state and offer actions. Don't add [a chat interface](../plans/2026-11-28-server-ui-jobs-to-be-done.md#alternatives-and-why-not).
- The server decides what a user may do. A hidden or disabled button is a convenience, [never the check](server.md#monitoring).
- Write the product name as "Wvlet" in UI text. The command is `wvlet`.

## Docs

- User docs lead with what the reader can do. [`website/AGENTS.md`](../website/AGENTS.md) owns their rules.
- Maintainer docs state only what a reader of the code would get wrong. [`design/AGENTS.md`](AGENTS.md) owns their rules.
- Copy output and error messages from a real run, and make examples runnable so that CI checks them.
