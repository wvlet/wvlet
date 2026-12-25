---
description: "Save a query in a .wv file, run it with wvlet run, and read your first error message."
sidebar_label: "1.3 Running a Query File"
title: "Running a Query File"
---

# Running a Query File

Wvlet files end with `.wv`. Create this file, which has the query from the previous section and a comment:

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

## Error Messages

A "Column not found" error lists the columns that you can use. The next query should return the nations of region 1. Its `where` line keeps the rows for which a condition is true. The column name `n_regionkey` is misspelled:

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

In [Chapter 2](../first-question/index.md), you write a query of seven lines to answer a question about sales data.
