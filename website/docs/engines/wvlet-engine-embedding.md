---
sidebar_label: Embedding
description: "Run the Wvlet engine inside your own application, the way apps embed DuckDB or SQLite: from Java and Scala, and from C, C++, Rust, and other languages through libwvlet's C API."
---

# Embedding the Wvlet Engine

An application can open the Wvlet engine in its own process, register files as tables, run Wvlet queries, and read the rows, the way apps embed DuckDB or SQLite. No server, database, or SQL generation is involved.

- [Java / Scala](../bindings/jvm.md): `WvletEmbed`, with rows as JVM values or JSON.
- [C / C++ / Rust](../bindings/c.md) (preview): `libwvlet`'s C API, callable from any language with a C foreign function interface. Results are JSON.
- Python and TypeScript: planned. Their [SDKs](../bindings/index.md) compile Wvlet to SQL today; to run queries from them now, use the [CLI](../usage/install.md).

Every binding returns the same result: columns with names and Wvlet types, and rows by column position.
