---
description: "Install Wvlet, run the same query in the shell, in your browser, and from a .wv file, and read your first error message."
sidebar_label: 1. Getting Started
title: Getting Started
---

# Getting Started

Where does a Wvlet query run? In this chapter, you run one query in an interactive shell, in a browser, and from a file. All three return the same rows, because *a query is text* and the same engine runs it in each place. You can try a query in the shell and save it in a file later.

## Install Wvlet

On an Apple silicon Mac or on Linux, install Wvlet with [Homebrew](https://brew.sh/):

```bash
brew install wvlet/wvlet/wvlet
```

On Windows or an Intel Mac, use npm with Node.js 22 or later:

```bash
npm install -g @wvlet/cli
```

[Installation](../usage/install.md) lists the other packages. To check that the installation worked, ask for the version:

```bash
wvlet version
```

The command prints `wvlet` and a version number.

You don't need a database. The `wvlet` command contains a query engine, and the engine has sample tables. If you can't install software on your computer, use the **Run** buttons instead.

## Run a Query in the Shell

Start the shell:

```bash
wvlet
```

The shell prints the prompt `wv>`. Type this query and end it with `;`. Then press Enter:

```wvlet run
from tpch.tiny.nation
limit 5
```

The shell prints five nations. `from` reads a table, and `limit 5` keeps five of its rows. The name `tpch.tiny.nation` means the table `nation` in the schema `tiny` of the catalog `tpch`. A *schema* is a group of tables, and a *catalog* is a group of schemas.

Under each column name is the column's type. `n_name` holds `string` values, and `n_nationkey` holds `long` values, which are whole numbers. The last line of the result is the number of rows.

A query can have many lines, so the shell waits for the `;` before it runs the query. Until then, each new line starts with `│`. If you press Enter and the shell prints no result, check that the query ends with `;`.

The sample tables come from [TPC-H](https://www.tpc.org/tpch/), a benchmark for databases. They describe a company that sells parts to customers. List the tables:

```wvlet run
show tables in tpch.tiny
```

The result has one row for each of the eight tables.

To leave the shell, type `exit` and press Enter.

## Run the Same Query in Your Browser

The [playground](pathname:///playground/) is a web page that runs the same engine. Open it. To start a notebook, click **+ New**. Then type the query from the last section. The same five nations appear below the query when you stop typing.

The **Run** buttons in this book use that engine too. It runs inside the page, so your query doesn't need a server or a database.

The playground doesn't save your notebook, so a page reload discards it. To keep a query, save it in a file.

## Save the Query in a File

Wvlet files end with `.wv`. Create this file, which has the same query and a comment:

```wvlet title="nations.wv"
-- Five nations from the sample data
from tpch.tiny.nation
limit 5
```

The first line is a *comment*. Wvlet ignores the text from `--` to the end of the line.

Run the file with `wvlet run` and the `-f` option:

```bash
wvlet run -f nations.wv
```

The command prints the same five nations and exits. The file doesn't need a `;`, because the query ends where the file ends.

You can also run a short query without a file:

```bash
wvlet run "from tpch.tiny.nation limit 5"
```

The command prints the five nations again. The query can be on one line, because Wvlet doesn't need the line break before `limit`. This book puts each step on its own line so that you can read and change one step at a time.

## An Error Message Lists the Columns You Can Use

The next query should return the nations of region 1. Its `where` line keeps the rows for which a condition is true. The column name `n_regionkey` is misspelled:

```wvlet
from tpch.tiny.nation
where n_region = 1
```

Wvlet prints an error and no table:

```bash
Column not found: n_region (available: n_nationkey, n_name, n_regionkey, n_comment)
```

In a terminal, the message is part of log lines that start with the date and time, and it can appear more than once. Look for the words "Column not found".

The message names the missing column first. The list in parentheses has the columns that the line can use. The right name is in the list, so copy it into the query:

```wvlet run
from tpch.tiny.nation
where n_regionkey = 1
```

The query now returns five nations. Wvlet *compiles* each query first, which means that it checks the column names of every line before it reads any rows. A misspelled column fails at once, even on a large table.

## Summary

The same query text runs in the shell, in a browser, and from a file:

- `wvlet` starts the shell, where a query ends with `;`.
- The playground and the **Run** buttons run queries in your browser.
- `wvlet run -f` runs a `.wv` file, and `wvlet run "..."` runs the text you give it.
- Wvlet compiles a query before it reads any rows. A "Column not found" error lists the columns you can use.

In [Chapter 2](./first-question.md), you write a query of seven lines to answer a question about sales data.
