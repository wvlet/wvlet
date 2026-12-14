---
description: "The Wvlet reference: every query operator and expression, the standard library, table and database options, federated queries, the CLI, and the grammar."
sidebar_label: Reference
---

import MovedAnchors from '@site/src/components/MovedAnchors';

<MovedAnchors to="/docs/syntax/query-syntax" />

# Reference

Reference pages list every operator, function, command, and option, for lookup. To learn the language in order, read [the Wvlet Book](../book/index.md).

## Language

- [Query syntax](./query-syntax.md): every operator, from `from`, `where`, and `select` through `group by`, `agg`, joins, `concat`, and `order by`, and every kind of expression.
- [Standard library](./stdlib.md): the functions that you call on values, such as `name.upper` or `price.round(2)`, by kind of value.
- [Standard library reference](./stdlib-reference.md): every function, generated from the library sources.
- [Functions in the playground](pathname:///playground/#functions): search the functions by category, and run and edit each example in your browser.

## Tables, databases, and connectors

- [Tables reference](../engines/wvlet-engine-tables-reference.md): connector properties, file formats and their options, partitioned folders, remote files, and Iceberg compatibility.
- [Federated queries reference](../usage/federated-queries-reference.md): where each part of a query that reads several connectors runs, and how to change it.

## Command line

- [CLI reference](../usage/cli-reference.md): every `wvlet` command and option.

## Grammar

- [Language grammar](../development/grammar.md): the grammar of the Wvlet parser.
- [SQL grammar](../development/sql-grammar.md): the SQL that Wvlet's SQL parser accepts.
