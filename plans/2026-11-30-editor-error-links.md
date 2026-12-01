# Link query errors to where they are, and suggest only what the editor can do

## Goals

- In the VS Code extension, an error opens the file and line that caused it, also when that is a model or def in another file.
- The extension doesn't suggest a DuckDB profile or `-t duckdb`, which it can't use.

## Background

- Planning inlines the bodies of models and defs. A node keeps its span, an offset without a file, so after inlining nothing says which file an offset belongs to.
- Engine errors carry no location at all, so the extension links them to the statement being run. Measured on main with 15 kinds of error, each in the edited file and in another file's model:
  - Unknown column (in select, where, join, order by), unknown function, unknown table, and bad argument count in another file's model: all link to `c.wv:1:1`, the calling query.
  - The same errors in the edited file link to the statement's first line. An exception is an unknown function, which the compiler reports with its location.
  - **Wrong today, beyond the two reported items:** errors that have a location can name the wrong file. A bad `limit` in another file's model links to `c.wv:3:68`, and an unknown function in another file's def to `c.wv:6:29`. Neither position exists in `c.wv`. The CLI and REPL print them too.
- The planner throws and catches "column not found" while it tries plans, so attaching a location must cost nothing unless an error is reported.
- The parsed code of a `sql"..."` template (or raw SQL relation) has offsets into the template's own text, not into any file, and they can equal those of a real node.
- Inlining also rewrites a call's arguments: `def f(x) = nosuch(x)` called as `f(a)` fails on `nosuch(a)` at the place of `nosuch(x)`.
- Four messages suggest DuckDB, not only the reported one: unsupported function, TIME values, a recursive CTE, and views. The CLI and REPL share them, and there the advice works.

## Design

Lane: Standard — it changes errors that the compiler and engine share with the CLI and REPL, and correcting the wrong locations widens the reported scope.

User flow

- Who: someone running a query that uses models from other files, where one of them has a mistake.
- Start: they run `from m2`. The error's link reads `dep.wv:6:10`, and clicking it opens `dep.wv` at the bad function or column.
- For a mistake in the edited file, the link goes to the bad column's own line instead of the statement's first line.
- When the place can't be told for certain, the link goes to the statement that ran, as today. It never goes to a guess.
- The link is in the same place in the results view, and nothing new needs undoing.

Decisions

- **An error carries the chain of nodes it passed through, innermost first.** The chain is recorded on the error itself, because planning saves errors, probes further, and rethrows them. Errors that the session rewraps keep it. Error sites stay as they are, and caught probes pay almost nothing.
- **The compiler finds the file by looking for a node in the parsed text of each file.** A node matches on its span and its own name (a function's name, a column, a table), not on its whole text, because inlining rewrites the arguments and children of a node but not its name. Relation kinds that resolution replaces (a table reference by a scan) count as the same.
- **The first node of the chain that exactly one file has gives the location.** A failing node without a match tries the one around it, such as the template or call that contains it. No match, or two (copied files), falls back to the statement.
- **Nodes parsed from `sql"..."` are marked and never matched.** Their offsets can coincide with a real node of a file, so a match on them could link to the wrong place.
- **Only the definitions, in the files, that the statement can reach by name are searched,** so a copy that the query doesn't use rarely makes the match ambiguous. Standard library files count as candidates, but never become a link.
- **Compile errors that name a file are corrected where they are thrown,** through the same lookup: function checks, `limit`, and the model and def argument checks all use the caller's file today. The CLI and REPL get the corrected positions too; an error whose place is unknown drops its position there instead of printing a wrong one.
- **The extension's retry without the other queries accounts for this.** It keeps an error that is in another file or has no location, which it now drops in favor of another query's error. An unlocated compile error links to the selected statement, or shows no link in a run of the whole file.
- **A host says whether other engines can run the query.** The extension says no, and the four messages then leave out the DuckDB advice and keep the rest (e.g. "Use a standard library function"). The views message suggests `save to` instead. Everything else keeps today's text.
- Calls of standard library functions are replaced by their bodies, so an error inside one links to the nearest enclosing node that a file has, or the statement.
- A parameter without an argument is a mistake of the call, so its error never links into the definition that reads it.
- A syntax error in SQL text links to the text, as the text's own unit has no file.
- Errors that depend on the data (`Could not convert 'x' to long`) stay linked to the statement: at that point only batches of values are left.
- One PR, because both parts change what the same error output shows and share the tests.
- Tests cover each measured kind of error in the edited file and in another file, calls with substituted arguments, copied files, a template whose offset equals a real node's, two failing queries in one text, and the four messages, on the JVM and Scala.js. A real VS Code run checks the clicks.

Not in this change

- Engine error locations in the CLI, REPL, and playground, though they could use the same lookup later.
- The playground's wording.

## Alternatives and Why Not?

- **Put the file in every span or node.** Exact, but spans are packed 64-bit values used everywhere, and planner code that rebuilds nodes would drop a per-node field silently, giving a wrong answer rather than none.
- **Type-check the bodies of other files' models before running.** Catches some functions, but not what only the engine knows (columns of tables it can't type at compile time, argument counts), and it would fail queries that run today.
- **Search the other files for the name in the message.** Links to any other use of the same name.
- **Reword the four messages to fit both hosts.** Either the CLI loses advice that works, or the extension keeps advice that needs another install.
- **Have the extension strip the advice from the message.** Breaks silently when a message is reworded.
