---
description: "The Wvlet Book teaches Wvlet from front to back, one mental model per chapter, with examples you can run in your browser."
sidebar_label: Introduction
title: The Wvlet Book
---

# The Wvlet Book

Wvlet is a language for asking questions about tables. You name a table, then write one step per line until the table in front of you is the answer. This book teaches the language from the first query, and it is meant to be read from front to back.

Each chapter gives you one *mental model*, a small picture of how a part of Wvlet works. A good model lets you predict what a query does before you run it. That skill matters more than knowing every operator, because you can look up an operator in a minute, but you can't look up why your result has twice as many rows as you expected.

## Who This Book Is For

This book assumes that you know what a table is, and that you have filtered or summed one somewhere: in a spreadsheet, a dataframe library, or SQL. You don't need to know SQL. If you do, [Coming from SQL](../syntax/coming-from-sql.md) maps each clause to its Wvlet operator.

You also need a terminal for some examples, but most of them run right on the page.

## How to Use This Book

The book has two kinds of chapters. In a *concept chapter*, you learn one model and use it to explain several features. In a *project chapter*, you build something with what you know so far. A project sometimes uses an operator before the book explains it in full, and says so when it does.

- [Chapter 1](./getting-started.md) installs Wvlet and runs one query in three places.
- [Chapter 2](./first-question.md) is a project. You answer a question about sales data by growing a query one line at a time.
- [Chapter 3](./tables-flow-down.md) explains the model behind that project: tables flow down through the lines of a query.

Later chapters are still being written. Until they arrive, the [Syntax](../syntax/index.md) page lists every operator and links to the page that explains it.

If you like to learn by doing, start with Chapters 1 and 2. If you prefer to know the rules first, read Chapter 3 before Chapter 2.

This book teaches the common path and leaves out many options. When you need every form of an operator, use the [documentation](../index.md), which is organized for looking things up.

## Running the Examples

An example with a **Run** button runs in your browser, on the same engine that the `wvlet` command uses. You can edit the query in place and run it again. Here is one to try:

```wvlet run
from tpch.tiny.region
select r_regionkey, r_name
```

Try to break the examples too. Misspell a column, delete a line, or swap two lines, and guess what will happen before you click **Run**. A wrong guess shows you where your model needs work.

Some examples are wrong on purpose. The text says so, and shows the error message you get. Error messages in Wvlet usually name what the compiler looked for and what it found instead, so the book spends time on reading them.
