---
description: "Use the interactive Wvlet shell (wvlet, or its wv alias) to explore data and run flow-style queries against DuckDB, Trino, and other engines."
sidebar_label: Interactive Shell (REPL)
sidebar_position: 2
---

# Interactive Shell

The interactive shell is where you explore data: write a query, run it, look at the result, and refine the query line by line. Run `wvlet` with no arguments on a terminal (or `wvlet repl`) to start it. The shell comes with every [distribution](install.md): npm and the JVM CLI, where `wv` is an alias of `wvlet repl`.

Type a query at the `wv>` prompt and end it with `;` to run it. A result that doesn't fit the screen opens in a `less`-style pager: use the arrow and page keys to move, and `q` to return to the prompt. While you write a query, `ctrl-j ctrl-d` shows the columns at the cursor's line and `ctrl-j ctrl-t` shows its rows, so you can check each step before you add the next one; see [Shortcut Keys](#shortcut-keys) and the [Quick Start](../syntax/quick-start.md#look-inside-a-query).

<img src={require('@site/static/img/demo.gif').default} alt="wvlet shell" width="640" />

The npm `wvlet` runs the same shell on the in-process wvlet engine, DuckDB (with a system libduckdb, see [npm](install.md#npm)), and Trino. Snowflake and other JDBC connectors, and `run flow` statements, need the [Homebrew or release-package `wvlet`](install.md#homebrew-recommended).

Ctrl-C during a query cancels only that query on every CLI, and tables saved earlier in the session stay available. On the npm `wvlet`, the query stops at its next batch (wvlet engine), at once (DuckDB), or at its next result page (Trino, which is also asked to abort it); if a query doesn't stop, a second Ctrl-C exits `wvlet`.

To stop long queries without watching them, set a timeout with `timeout 30s` (or `500ms`, `5m`, `1h`), or start the shell with `wvlet repl --timeout 30s`. A query that takes longer fails with `OPERATION_TIMED_OUT`, and the session stays usable. `timeout off` removes it, and `timeout` alone shows it. The time includes compiling the query, but not showing its result. On the npm `wvlet`, a DuckDB statement can't be stopped midway: the timeout is reported when it ends.

Queries run on the in-process [wvlet engine](../engines/wvlet-engine.md) by default. Start the shell with `wvlet repl -t duckdb` to run on DuckDB instead (needed for `execute` statements, `sql"..."` that uses DuckDB's own functions, and `.duckdb` files), or with `wvlet repl -p <name>` to use a [profile](cli-reference.md#profile-configuration).

## Commands

By typing `help` in the shell, you can see the list of available commands:

```bash
$ wvlet
wv> help
[commands]
 help       : Show this help message
 quit/exit  : Exit the REPL
 clear      : Clear the screen
 context    : Show current database context (catalog and schema)
 clip       : Clip the last query and result to the clipboard
 clip-result: Clip the last result to the clipboard in TSV format
 clip-query : Clip the last query to the clipboard
 rows       : Set the maximum number of query result rows to display (default: 40)
 col-width  : Set the maximum column width to display (default: 150)
 timeout    : Stop queries that take longer, e.g., timeout 30s, or timeout off (default)
 git        : Run a git command in the shell
 gh         : Run a GitHub command in the shell
 ! (command): Run a shell command, e.g., ! ls
```

### Running Shell Commands

Start a line with `!` to run it in your shell (`sh`, or `cmd` on Windows) without leaving the REPL, e.g., to find a file to query:

```bash
wv> ! ls data/
orders.parquet  customers.csv
wv> from 'data/orders.parquet' count;
```

- Pipes and globs work, e.g., `! head -3 data/customers.csv | cut -d, -f1`.
- Ctrl-C stops the command and returns to the `wv>` prompt.
- Each command runs in a new shell, so `! cd dir` does not change the REPL's folder.
- Interactive programs, such as editors and pagers, are not supported: the REPL shows the command's output after it finishes.

## Shortcut Keys

Wvlet shell basically uses [GNU readline](https://readline.kablamo.org/emacs.html)-style shortcut keys. Here is the list of shortcut keys that are most frequently used in the shell: 

### Navigation

| Keys | Description                                                                      | 
|---|----------------------------------------------------------------------------------|
| ctrl-a | Home: Move to the beginning of the line                                          |
| ctrl-e | End: Move to the end of the line                                                 |
| ctrl-j ctrl-a | Move to the beginning of the query                                          |
| ctrl-j ctrl-e | Move to the end of the query                                                |
| ctrl-p | Up                                                                               | 
| ctrl-n | Down                                                                             |
| ctrl-f | Right                                                                            |
| ctrl-b | Left                                                                             |
| ctrl-r | Search the history. Type ctrl+r again to continue to search the previous history | 
| ctrl-k | Delete until the end of line from the cursor position                            | 
| tab | Complete a keyword, table, model, column, or function name, or a file path inside a quoted string. See [Completion](#completion) |

### Completion

*Not released yet: newer than 2026.12.3 (names and keywords).*

Press tab to complete the word before the cursor. When several names match, tab lists them, with the likeliest ones first. For example, after `from`, it lists only what a query can read, and after `where` or `select`, the columns of the query do:

```
wv> from 'sales.csv'
  │ where re<tab>          -- region, regexp_like, replace, ...
```

- Names defined in the `.wv` files of the work folder and in earlier statements of the session are included.
- After `from`, tab also lists the data files of the work folder, such as `'sales.csv'`, and the schemas and catalogs that have more tables, such as `tpch.`. Press tab again after the dot to go on: `from tpch.<tab>`, `from tpch.tiny.<tab>`.
- After a dot, tab lists the columns of a table or alias (`o.<tab>`), the tables of a schema (`from sales.<tab>`), or the functions of a value (`name.<tab>`).
- Inside a quoted string, tab completes a local file path, e.g., `from 'data/<tab>`.
- To find the columns, tab reads the schemas of the tables and files in the query, but never runs the query. Ctrl-c stops a slow lookup.

### Running Queries

| Keys | Description |
|---|---|
| ctrl-j ctrl-r | Run the whole query | 
| ctrl-j ctrl-t | Test run the query fragment up to the line with debug mode, showing the result above the query |
| ctrl-j ctrl-d | Describe the schema of the current line of the query fragment |
| ctrl-c | Cancel the current query, or exit the shell |
| ctrl-d | Exit the shell (on an empty line) |

## Switching Database Context

You can switch the database schema context in the REPL using the `use` statement:

```sql
-- Simplified syntax (recommended for common case)
wv> use analytics

-- Explicit syntax (optional)
wv> use schema analytics

-- Switch to a schema in a different catalog
wv> use production.analytics

-- Show current context
wv> context
Current context: catalog=memory, schema=analytics
```

The context switch affects all subsequent queries in the REPL session. The simplified `use <schema_name>` syntax is recommended for the common case of switching schemas within the same catalog.

