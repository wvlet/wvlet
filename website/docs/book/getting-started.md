---
description: "Install wvlet and run the same query in the interactive shell, in your browser, and from a .wv file, then read your first error message."
sidebar_label: 1. Getting Started
title: Getting Started
---

# Getting Started

Where does a Wvlet query run? In this chapter, you run one query in three places: an interactive shell, a browser, and a file. The result is the same in all three, and that is this chapter's model: *a query is text*. It isn't tied to the place where you typed it, so you can try a query in one place and keep it in another.

## Installing Wvlet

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

If you see a line that starts with `wvlet` and a version number, you're ready.

There is no database to set up. The `wvlet` command contains its own query engine, and the engine comes with sample tables. If you can't install anything on your computer, you can still follow the book with the **Run** buttons.

## Running a Query in the Shell

Start the shell by typing `wvlet` with no arguments:

```bash
wvlet
```

The shell prints the prompt `wv>` and waits. Type this query, put a `;` at the end, and press Enter:

```wvlet run
from tpch.tiny.nation
limit 5
```

You get a table of five nations. Let's look at the query first. `from` reads a table, and `limit 5` keeps five of its rows. The name `tpch.tiny.nation` has three parts: the table `nation`, in the schema `tiny`, in the catalog `tpch`. A *schema* is a group of tables, and a *catalog* is a group of schemas.

Now look at the result. Under each column name is the column's type: `n_name` holds `string` values, and `n_nationkey` holds `long` values, which are whole numbers. The last line counts the rows.

The shell needs the `;` because a query can have many lines. Until it sees one, it assumes that you have more to type, and starts the next line with `│`. If you press Enter and nothing happens, you probably forgot the `;`.

The sample tables come from [TPC-H](https://www.tpc.org/tpch/), a well-known benchmark for databases. They describe a company that sells parts to customers around the world. To see all of them, ask for the list:

```wvlet run
show tables in tpch.tiny
```

To leave the shell, type `exit`.

## Running a Query in Your Browser

The [playground](pathname:///playground/) is a web page with the same engine inside. Open it, start a new notebook with **+ New**, and type the query from the last section. The result appears under the query as soon as you stop typing.

The **Run** buttons in this book use that engine too. The engine runs inside the page, so there is no server or database behind them.

The playground forgets your notebook when you reload the page. For a query you want to keep, use a file.

## Running a Query from a File

Wvlet files end with `.wv`. Create a file with the same query and one more line:

```wvlet title="nations.wv"
-- Five nations from the sample data
from tpch.tiny.nation
limit 5
```

The first line is a *comment*. Wvlet ignores everything from `--` to the end of the line, so comments are for people.

Run the file with `wvlet run` and the `-f` option:

```bash
wvlet run -f nations.wv
```

The command prints the five nations you saw in the shell and exits. The file has no `;`, because the end of the file ends the query.

For a short query, you can skip the file and pass the text itself:

```bash
wvlet run "from tpch.tiny.nation limit 5"
```

This is the query from the file, written on one line and without its comment. Wvlet doesn't need the line break before `limit`. Lines make a query easier to read, and this book puts each step on its own line.

## Reading an Error Message

You will see many error messages while you learn, so let's cause one now. A `where` line keeps the rows for which a condition is true. This query asks for the nations of region 1, but misspells the column name `n_regionkey`:

```wvlet
from tpch.tiny.nation
where n_region = 1
```

It returns no table. Instead, Wvlet reports the problem:

```bash
Column not found: n_region (available: n_nationkey, n_name, n_regionkey, n_comment)
```

In a terminal, the message sits inside log lines that start with the date and time, and it can appear more than once. Look for the words "Column not found".

The message has two halves. The first names what Wvlet looked for, and the second lists the columns it could have used. Here, the column we wanted is in the list, so the fix is to copy its name:

```wvlet run
from tpch.tiny.nation
where n_regionkey = 1
```

Wvlet found this mistake before it read any rows. It *compiles* a query first, which means that it checks the text and works out the columns of every line, and only then runs it. A misspelled column fails right away, even on a table that takes an hour to read.

## Summary

A query is text, and the same text runs in the shell, in a browser, and from a file:

- `wvlet` starts the shell, where a query ends with `;`.
- The playground and the **Run** buttons run queries in your browser.
- `wvlet run -f` runs a `.wv` file, and `wvlet run "..."` runs the text you give it.
- Wvlet compiles a query before running it, and a "Column not found" error lists the columns you can use.

So far, your queries have had one or two lines. In [Chapter 2](./first-question.md), you grow one to seven lines, and answer a real question with it.
