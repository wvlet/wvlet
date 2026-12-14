---
description: "Install wvlet, run a first query in the interactive shell, in the browser playground, and from a .wv file."
sidebar_label: 1. Getting started
---

# Getting started

In this chapter, you install `wvlet` and run the same query three ways: in the interactive shell, in your browser, and from a file. By the end, you can run any example in this book.

## Install wvlet

On an Apple silicon Mac or on Linux, install `wvlet` with [Homebrew](https://brew.sh/):

```bash
brew install wvlet/wvlet/wvlet
wvlet version
```

`wvlet version` prints the installed version. On other systems, such as Windows or an Intel Mac, run `npm install -g @wvlet/cli` with Node.js 22 or later. [Installation](../usage/install.md) lists the other packages.

You don't need a database. `wvlet` runs queries on its own engine, inside the `wvlet` process, and reads the sample tables that this book uses.

## Run a query in the shell

Start the interactive shell:

```bash
wvlet
```

The shell shows the `wv>` prompt. Type this query, end it with `;`, and press Enter:

```wvlet run
from tpch.tiny.nation
limit 5
```

The shell prints the first five rows of the `nation` table, with each column's name and type above the rows.

A query can span several lines. The shell waits for the `;` before it runs the query, and it starts each continued line with `│`, which is not part of the query.

`tpch.tiny` is a small sample data set from the [TPC-H benchmark](https://www.tpc.org/tpch/). The engine generates its rows in memory while a query reads them, so nothing is downloaded or written to disk. To list its tables, run `show tables in tpch.tiny`.

To leave the shell, press `ctrl-d` on an empty line.

## Run a query in your browser

The [playground](pathname:///playground/) runs the same engine in your browser, with no installation. Open it, type the query from the previous section into a query cell, and the result appears below the cell.

The examples in this book run in the browser too. Click **Run** on the example above to see its result on this page.

## Run a query from a file

Queries that you want to keep go in `.wv` files. Save this query as `nations.wv`:

```wvlet title="nations.wv"
-- The five nations of region 1
from tpch.tiny.nation
where n_regionkey = 1
```

Run the file:

```bash
wvlet run -f nations.wv
```

`wvlet run` prints the result and exits, so you can use it in scripts. Text after `--` is a comment, which runs to the end of the line.

For a one-off query, pass the query text instead of a file: `wvlet run "from tpch.tiny.nation limit 5"`.

## Summary

- `wvlet` starts the shell, `wvlet run -f` runs a file, and the playground runs queries in your browser.
- All three run the same engine, and all three can read the `tpch.tiny` tables.
- A query with a **Run** button runs as is in any of them.

The [next chapter](./first-analysis.md) uses the shell to build a query that answers a real question.
