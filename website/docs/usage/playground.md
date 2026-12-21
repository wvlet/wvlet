---
description: "Run Wvlet queries in your browser with no installation: a notebook of query and text cells on TPC-H tables, with the generated SQL, plans, lineage, the standard library, and files from URLs."
sidebar_label: Playground
---

# Playground

The [Wvlet Playground](https://wvlet.org/wvlet/playground/) runs Wvlet queries in your browser, with no installation and no server. Queries run on Wvlet's own columnar [engine](../engines/wvlet-engine.md), compiled to JavaScript, over TPC-H tables generated in the page. Use it to try Wvlet before installing it, to follow the tutorial pages, to see the SQL that a query compiles to, or to share a query as a link.

Examples in these docs with a **Run** button run on the same engine, right on the page: **Run** shows the first 100 rows below the query. Click into the query to edit it in place, in the Playground's editor with highlighting, hover types, and completion; <kbd>Cmd/Ctrl</kbd>+<kbd>Enter</kbd> runs it, and **Reset** brings back the original. **Open in Playground** opens the query, with your edits, here. The engine downloads (about 2 MB compressed) on the first click of Run or into a query.

## Notebook

The middle of the page is a notebook, like Jupyter's: **text cells** (markdown) and **query cells**, each query with its result table right below it.

- **+ New** in the header opens a blank notebook in the current language (Wvlet or SQL), ready to type your own query. `#new` links to it. A notebook isn't saved: opening another one or reloading the page discards what you wrote, so use **Share** to keep it as a link.
- A query cell runs after you stop typing, or with Cmd/Ctrl + Enter (the statement at the cursor); `[n]` beside it counts its runs. When you change a cell's `val`, model, or other definition, or delete it, the query cells below run again. A definition that doesn't compile yet keeps their last results.
- A query cell sees the `val`s and models of the cells above it, so a notebook can build a query step by step.
- **+ Query** and **+ Text** add a cell; hover a cell to add a cell after it or delete it. Double-click a text cell you added to edit its markdown (headings, **bold**, `code`, links, and lists); Esc or Cmd/Ctrl + Enter finishes. The text cells of the bundled pages read as documentation and don't open an editor. Each query cell is its own statement, so a cell that starts with `select` doesn't continue the query above it.
- The right panel follows the focused cell. Its buttons (**SQL**, **Plan**, **Engine**, **Lineage**, **Debug**, **Docs**) turn each view on and off, and the ones that are on stack in one scrolling column, e.g. SQL above Plan. The playground remembers which ones you opened. ◨ in the header folds the whole panel away to give the notebook the full width.
- An example opens as a notebook page of explanations and queries to read top to bottom; a category of functions opens as one page that lists them all, with a query cell for each example.
- In a file, a notebook is a `.wv` file whose cells are separated by `-- %%` lines (`-- %% [markdown]` for a text cell), the convention of jupytext; since these are comments, the file compiles as is. **Share** copies a link to the whole notebook.

## What it shows

- **Examples**: the left panel lists tutorial pages, each a notebook of short explanations and runnable queries on one topic, so you can scroll down a page instead of clicking from example to example. **Tutorial** goes from the basics (including sampling by rate and by key) through columns, expressions, aggregation, joins, set operations, window functions, composing queries, nested data, functions, strings (cleaning, splitting, patterns, padding, interpolation, and `string_agg`), and dates and times (recording in UTC and converting to local time only for display, truncating, formatting, time ranges, and time zones over an event log), then a step-by-step sales analysis, and ends with reading [files from URLs](#files-from-urls); **Pipelines & Testing** covers dbt-style models and testing and debugging; **Coming from SQL** shows SQL queries next to their Wvlet translation. Search filters the pages by title, description, or a word in a query.
- **Functions** (left panel): the standard library by category, with a search box. Click a category to open one page with all of its functions: their names, then each function's signature, description, and its examples as query cells, each with its result computed in your browser. Click an example to see its SQL and plans, and edit it to run your own version. Click a function, in the panel or at the top of the page, to jump to it, and the category to return to the top; opening a category folds the others, and the arrow only folds or unfolds it. [`#functions`](pathname:///playground/#functions) opens the list at its first category, `#functions=date-time` at a category, and `#function=...` at a function; **Show all in the Docs panel** lists them all on the right.
- **Docs** (right panel): every [standard library function](../syntax/stdlib.md) by category (text, pattern matching, numeric, date and time, aggregate, window, array, ...), with a search box. Pick a function to open its category's page at that function: its signature and description, links to the bundled examples that call it, and its examples with their results. In a text cell, a `[link](#docs)` opens this panel, and `#docs=date` opens it with the search set to `date`.
- **Editor help**: hover a function in the editor to see its signature, description, and example, or a column to see its type; type `.` after a value to list the functions you can call on it, and press Ctrl + Space for keywords and columns.
- **Theme** (header): light, dark, or the system setting. It follows the system until you pick one.
- **Tables**: the TPC-H tables and their column types; click a table to read it. Choose the scale factor (0.001 to 0.1) in the header.
- **SQL**: the SQL that Wvlet generates for the query, in the DuckDB, Trino, Snowflake, Hive, or BigQuery dialect.
- **SQL to Wvlet**: switch the editor to **SQL** to write SQL and see the equivalent Wvlet query. Switching converts the editor text between the two languages when it can.
- **Plan**: the compiler's logical plan in data-flow order. Click a node's line number to select its source in its cell.
- **Engine**: how the engine plans the query, in three stages: **Bound** (the runtime plan before optimization), **Optimized** (after the logical passes), and **Operators** (the physical operators that run). **Columns** shows each node's output columns. It lists the optimizer rules that changed the plan, and **Optimizations** turns individual optimizations off, to see how the plan and the run time change.
- **Lineage**: how the file's source tables and seeds (`val` tables) flow into its models and queries, as a top-down graph. Hover a node to highlight what it reads and what reads it; click it to select its definition. A query over inline rows (`from [[...]] as t(a, b)`, or `select` without `from`) reads a dashed **inline** node (**constants** for a `select` without `from`). Materialized models have an outlined box, and **wvlet build order** lists the order [`wvlet build`](../syntax/model-pipelines.md) persists them in. Try it with the **dbt-style models** page.
- **Debug**: the rows of every `debug { ... }` block in the file, in source order. The editor marks each debug line with ◆ (✗ if the block failed); click the marker to see the block's rows here. Opening a file with debug blocks shows this panel beside the ones you opened, and opening one without takes it away again unless you opened it yourself. Click a block's line to select it in the editor.
- **Result** (below each query cell): the row count and run time, then the rows in a table you can sort by clicking a column header (each header shows the column's name and type). It shows the first 10 rows; **+N more rows** shows more, and a wide result scrolls sideways. **Copy** copies the rows as tab-separated text, and ▾ in the gutter folds the result. Doubles are rounded to 6 decimal places.
- **Tests** (below each query cell): the outcome of the cell's [`test`](../syntax/test-syntax.md) assertions, the way `wvlet test` reports them; a failed test shows the actual and the expected value. The editor marks each test line with ✓ or ✗, and the status bar says how many failed. Try it with the **Test and debug** page.

## Files from URLs

Read a Parquet, JSON (`.json`, `.jsonl`, `.ndjson`), CSV, or TSV file on the web by its URL:

```wvlet
from 'https://wvlet.org/wvlet/playground/data/rides.parquet'
group by bike_type
agg _.count as rides
```

A SQL cell takes a file in single quotes the same way: `select * from 'https://…/rides.parquet'`.

The URL may have a query string, such as a presigned URL. It is part of your notebook, so **Share** puts it in the link: don't share a notebook with a signed URL.

The page downloads the whole file when a query first reads it, and keeps it until you reload. Files can be up to 64 MB. The site must allow web pages to read its files (CORS), as `raw.githubusercontent.com`, Hugging Face, and jsDelivr do, and no credentials are sent. Your browser fetches the file directly. Opening a shared notebook also downloads the files that it reads.

### Iceberg tables

Read an Apache Iceberg table by the URL of its folder, or of one of its metadata files:

```wvlet
from 'https://wvlet.org/wvlet/playground/data/repairs'
group by bike_type
agg _.count as repairs
```

- The page reads the table's metadata, then downloads all of its files, up to 64 MB and 1,000 files together, before the query runs. Format versions 1 to 3 are read, with position deletes, equality deletes, and deletion vectors.
- A folder's current version is the one that `metadata/version-hint.text` names, which Hadoop-style tables have. For a table without it (of a REST, Glue, or Hive catalog), give the URL of a metadata file, `…/metadata/….metadata.json`.
- Put a `/` after a folder's name that has a dot in it.
- An older metadata file reads an older version of the table.
- A table written to a disk or an object store and then copied to a web site works, as files are looked up next to the metadata. Files outside the table's folder are not read.
- Data files must be Parquet. A table with a partition value that has a `/` is not read. `s3://` paths and signed URLs are not read.

## Keys

| Key | Action |
|-----|--------|
| Cmd/Ctrl + Enter | Run the statement at the cursor in the cell |
| Shift + Enter | Describe the columns of the query at the cursor |
| Ctrl + Enter | Run the innermost subquery at the cursor |

Edits run automatically after you stop typing. **Share** copies a link that opens the current example or query.

## Limitations

- The generated TPC-H tables follow the TPC-H specification's row counts, keys, and value domains, but not the reference `dbgen` values, so query answers differ from the official ones.
- Only what the Wvlet engine supports runs; `sql"..."` blocks and DuckDB-only functions don't run in the playground.
- A file's URL must end with the file's extension (before any query string), and compressed text files (`.csv.gz`) are not read.
