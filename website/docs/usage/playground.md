---
description: "Run Wvlet queries in your browser with no installation: follow the tutorials, see the SQL and plan of a query, read files from URLs, and share a notebook as a link."
sidebar_label: Playground
---

# Playground

The [Wvlet Playground](https://wvlet.org/wvlet/playground/) runs Wvlet in your browser, with nothing to install. Queries run in the page on the [Wvlet engine](../engines/wvlet-engine.md), over sample TPC-H tables or files that you name by URL.

## What you can do {#what-it-shows}

- **Learn Wvlet.** The **Examples** on the left are short tutorials that you can run and edit, from the basics to joins, dates, and testing.
- **Look up a function.** **Functions** lists the [standard library](../syntax/stdlib.md) with an example and its result for each function.
- **Convert SQL.** Switch the editor to **SQL**, write a query, and see it in Wvlet.
- **See what a query becomes.** The buttons on the right show its **SQL** for DuckDB, Trino, Snowflake, Hive, or BigQuery, its **Plan**, how the **Engine** runs it, and the **Lineage** of its tables.
- **Test and debug.** Results of [`test`](../syntax/test-syntax.md) lines appear below the query, and rows of `debug` blocks in the **Debug** panel.

Examples in these docs with a **Run** button work the same way, right on the page. **Open in Playground** opens the query here, with your edits.

## Write a notebook {#notebook}

Click **+ New** for a blank notebook. It holds query cells, each with its result below, and text cells in markdown.

- A query runs when you stop typing.
- A cell can use the `val`s and models of the cells above it, so you can build an analysis step by step.
- Each cell is its own statement. A cell that starts with `select` doesn't continue the query above it.

:::warning
The playground doesn't save notebooks. Reloading the page or opening another notebook discards your changes. To keep your work, click **Share**, which copies a link to the whole notebook.
:::

To keep a notebook as a `.wv` file, separate its cells with `-- %%` lines (`-- %% [markdown]` for text). These are comments, so the file also runs with `wvlet run`.

## Files from URLs

Read a Parquet, JSON (`.json`, `.jsonl`, `.ndjson`), CSV, or TSV file on the web by its URL:

```wvlet
from 'https://wvlet.org/wvlet/playground/data/rides.parquet'
group by bike_type
agg _.count as rides
```

- Your browser downloads the whole file, up to 64 MB, and sends no credentials.
- The site must allow other web pages to read its files (CORS), as `raw.githubusercontent.com`, Hugging Face, and jsDelivr do.
- The URL must end with the file's extension, before any query string. Compressed text files (`.csv.gz`) are not read.

:::warning
**Share** puts the URL in the link. Don't share a notebook that reads a presigned URL.
:::

### Iceberg tables

Read an Apache Iceberg table by the URL of its folder:

```wvlet
from 'https://wvlet.org/wvlet/playground/data/repairs'
group by bike_type
agg _.count as repairs
```

- If the folder has no `metadata/version-hint.text`, as with tables of a REST, Glue, or Hive catalog, give the URL of a metadata file instead: `…/metadata/….metadata.json`. An older metadata file reads an older version of the table.
- If the folder's name has a dot in it, end the URL with `/`.
- The table can have up to 1,000 files and 64 MB in total. Its data files must be Parquet and inside the table's folder.
- `s3://` paths, signed URLs, and tables with a `/` in a partition value are not read.

## Keys

| Key | Action |
|-----|--------|
| Cmd/Ctrl + Enter | Run the statement at the cursor |
| Shift + Enter | Describe the columns of the query at the cursor |
| Ctrl + Enter (macOS only) | Run the innermost subquery at the cursor |
| Ctrl + Space | Suggest keywords and columns |

## Limitations

- The TPC-H tables are generated, so query answers differ from the official TPC-H ones.
- `execute sql"..."` statements and DuckDB table functions such as `read_csv(...)` don't run in the playground. [Install Wvlet](./install.md) to run them on [DuckDB](../engines/duckdb.md).
