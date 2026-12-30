# Wvlet for Java and Scala: options, typed rows, installation

## Goals

- A Scala or Java program of about 10 lines opens a database, saves a table, queries it with a parameter, and reads typed values by column name.
- The page shows an installation that works today.

## Background

- `WvletEmbedConfig` and `WvletQueryOptions` are case classes with default arguments, which Java can't call.
- Rows are `IndexedSeq[Any]`: Java needs casts, and dates and decimals are strings.
- `org.wvlet.lang:wvlet-runner_3` is published on repo.wvlet.org since 2026.12.0. The page still asks for a source build, with a wrong group id.

## Design

- Lane: Standard, pre-approved by the goal's auto-goal run.
- A row is a `WvletEmbedRow`: still an `IndexedSeq[Any]`, plus getters by column name (`getString("name")`, `getLong`, `getDate`, ...).
- A getter converts only without loss. NULL in a getter of a primitive fails and names the column, instead of returning 0 as JDBC does.
- Java gets `WvletEmbedConfig.defaults()`, `WvletQueryOptions.defaults()`, overloads with `java.util.List`, and `rowList()`.
- The test compiles and runs the page's Java and Scala programs.

## Alternatives and Why Not?

- Rows as case classes or Java records: needs a derivation in Scala and reflection in Java. Getters serve both languages; add it when someone asks.
- Varargs `query(text, a, b)`: a list passed by mistake would bind as one value, and `null` alone is ambiguous in Java.
