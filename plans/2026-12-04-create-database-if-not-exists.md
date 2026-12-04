# create database ... if not exists

## Goals

- One script should work on the first run and on every later run: `create database 'data/dev' as dev if not exists` creates the L-Store database when the folder has none and opens it otherwise.
- Today `create database` fails when the database exists, and `import` fails with CATALOG_NOT_FOUND when it doesn't, so a script has to pick one and breaks on the other run.

## Background

- `create database '<path>' as <alias>` creates an L-Store database in a local folder and imports it under the alias; `import '<path>' as <alias>` opens one that exists.
- Both share the alias checks (another catalog's name, a device name, an alias imported already) and reject remote paths.
- `create table t if not exists` already puts the modifier after the name; the user approved the same order here (2026-12-04, card answer "Docs + if not exists").
- SqlParser has no `CREATE DATABASE`, so there is no SQL order to follow.

## Design

Lane: Standard — new user-facing syntax; the direction was approved by the user on 2026-12-04, so no new design card.

- Syntax: `create database '<path>' as <alias> if not exists`. The printer writes it back the same way.
- The folder holds an L-Store database: open it, as `import '<path>' as <alias>` does. Otherwise create it, as `create database` does.
- The same path is already imported under the same alias in this session: no-op, so re-running a script in the REPL works.
- Errors stay: an alias imported for another path fails with "imported already", and a path that is a file fails, as `import` does.
- The error for `create database` on an existing database and for `import` on a missing one point to `if not exists`.
- Tests cover the parser round trip and, in the runner, create-then-open across sessions, the same-alias no-op, and the kept errors.
- Docs: the for-ai-agents engine bullet and the bundled skill's "Versions and databases" section; the L-Store guide page if #2833 has merged.

## Alternatives and Why Not?

- **`create database if not exists '<path>' as <alias>`** (SQL order). The user chose the trailing form to match `create table t if not exists`.
- **Let `import` create a missing database.** A typo in the path would silently create an empty database; out of scope.
