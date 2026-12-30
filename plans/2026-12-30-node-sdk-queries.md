# Run Wvlet queries from the npm SDK

## Goals

- A Node.js or TypeScript program opens an engine, runs Wvlet queries on files and L-Store databases in its own process, and reads typed rows, with only `npm install @wvlet/wvlet`.
- People who only compile, and browser bundles, load nothing more than today.

## Background

- `WvletEmbed` is the one entry point of the embedded engine in every language, and it already builds for Scala.js. The npm CLI, the VS Code extension, and the playground run the same engine.
- On Scala.js a query runs to its end on the thread that called it. In a web server, that would stop every other request.
- `@wvlet/wvlet` ships one bundle, the compiler. VS Code links its engine apart from it, so that the language server doesn't load the engine.
- A JavaScript number holds integers exactly only up to 2^53, and Wvlet's `long` has 64 bits.

## Design

Lane: Standard, pre-approved by the goal's authorization (new public API).

User flow:

- `npm install @wvlet/wvlet`, then:

  ```ts
  import { open } from '@wvlet/wvlet/engine';
  const db = await open({ baseDir: 'data' });
  await db.query("create database 'mydb' if not exists");
  await db.query("use mydb");
  await db.query("from 'orders.csv' save to orders");
  const { rows } = await db.query<{ id: number }>("from orders where id > 1");
  await db.close();
  ```

- Another process opens the same folder, runs the same `create database ... if not exists` and `use`, and reads the table. Passing a parameter instead of the literal waits for the next item.

- A failure rejects the promise with a `QueryError` holding the status code, message, line, and column. The engine stays usable.
- `query(text, { signal })` takes a standard `AbortSignal`: aborting stops the query, and the promise rejects with status `QUERY_CANCELLED`. Queries of one engine run one at a time; aborting a waiting one removes it and leaves the running one alone.
- `close()` cancels the running query and rejects the waiting ones, as on the JVM.
- If the worker dies (for example out of memory), the pending queries reject and later calls fail as closed. The program goes on and can open a new engine; only in-memory tables are lost.

Decisions:

- **A separate entry, `@wvlet/wvlet/engine`,** with its own Scala.js bundle. The main entry never refers to it, so compile-only programs and browser bundles don't change. The cost is a larger download: 6.3 MB instead of 3.3 MB packed.
- **Each engine runs on a worker thread of its own.** The event loop stays free, a query can be cancelled, and two engines run queries in parallel. The API is therefore asynchronous. An idle engine doesn't keep the process alive.
- **A `long` is a number when it is a safe integer (`Number.isSafeInteger`), and a `bigint` beyond that,** also inside arrays, maps, and structs. Counts and usual ids work with plain arithmetic and `JSON.stringify`, and no digit is ever lost. Equal values always have the same JavaScript type, so `===` and `Map` keys work. The cost: a column that can hold larger values has the type `number | bigint`, and mixing the two in arithmetic throws. Values cross from the worker as JavaScript values, not as the JSON of `toJson`, which would round them.
- **Rows are objects by column name,** what JavaScript code expects. `result.columns` has the names and Wvlet types, and `result.values` the rows by position, for queries whose column names repeat.
- Decimals, dates, and timestamps are strings, as in the other bindings.
- `query` takes `language` (`wvlet`, `sql`, `auto`), which `WvletEmbed` already has. Parameters, `database`, and `profile` follow in the next item.
- The subpath resolves through `exports`, with `typesVersions` for TypeScript's older module resolution. Paths into `dist/` and `lib/` stay open.
- Gates: `test:package` runs and type-checks the program above from the packed package in an empty folder, and checks that compile-only programs and browser bundles don't contain the engine. `verify-package` refuses to publish without the optimized engine bundle, and the test and publish workflows link it.
- Docs: the TypeScript page, the bindings overview, and `design/embedding.md`.

## Alternatives and Why Not?

- **Run on the caller's thread:** simpler, but blocks the event loop, and nothing can cancel a query.
- **Export `open` from the main entry:** a browser bundler would then meet `node:worker_threads` and the engine in every program that compiles.
- **`long` always as `bigint`:** the type wouldn't depend on the value, but `n + 1` and `JSON.stringify(rows)` would throw for every count.
- **`long` always as a number:** silently changes large ids.
- **A new npm package for the engine:** needs a new registry entry, which this goal doesn't cover.
