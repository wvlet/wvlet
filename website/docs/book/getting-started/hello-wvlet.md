---
description: "Run your first Wvlet query in the interactive shell and in the browser playground."
sidebar_label: "1.2 Hello, Wvlet!"
title: "Hello, Wvlet!"
---

# Hello, Wvlet!

You can type a query in the shell or on a web page.

## The Shell

Start the shell:

```bash
wv
```

*Not released yet: newer than 2027.1.0 (`wv` in the npm package; use `wvlet repl` there).*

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

## The Playground

The [playground](pathname:///playground/) is a web page that runs the same engine. Open it. To start a notebook, click **+ New**. Then type the query from the last section. The same five nations appear below the query when you stop typing.

The **Run** buttons in this book use that engine too. It runs inside the page, so your query doesn't need a server or a database.

The playground doesn't save your notebook, so a page reload discards it. To keep a query, save it in a file.
