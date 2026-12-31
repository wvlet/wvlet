---
sidebar_label: TypeScript and JavaScript
---

# TypeScript/JavaScript SDK

The Wvlet TypeScript SDK runs Wvlet queries in your Node.js process on Wvlet's own [engine](../engines/wvlet-engine.md), and compiles Wvlet queries to SQL for other engines, in Node.js or in the browser. It is pure JavaScript, with no native library or server.

## Installation

```bash
npm install @wvlet/wvlet
# or
yarn add @wvlet/wvlet
# or
pnpm add @wvlet/wvlet
```

## Run queries

*Not released yet: newer than 2026.12.3.*

:::info Preview
The engine API is new and may change. It needs Node.js 22 or later, and doesn't run in browsers.
:::

This program saves a table in a database folder and queries it:

```typescript
import { open } from '@wvlet/wvlet/engine';

const db = await open({ database: 'data/mydb' });
await db.query("from [[1, 'apple'], [2, 'banana']] as t(id, name) save to fruits");

const { rows } = await db.query<{ id: number; name: string }>(
  'from fruits where name = ?',
  { params: ['banana'] }
);
console.log(rows); // [ { id: 2, name: 'banana' } ]
await db.close();
```

The table stays in the folder `data/mydb`, and another program that opens the same database reads it.

`open()` takes these options:

- `database`: the [database](../usage/databases.md) that keeps the tables, as a folder or an `s3://`, `gs://`, or `az://` URI. It is created if it doesn't exist. Without it, tables live in memory and are gone when the engine closes.
- `baseDir`: the folder that relative paths resolve against (default: the current folder).
- `profile`: the name of a [profile](#profiles).

Good to know:

- Manage data with Wvlet statements, not API calls. A query reads files directly (`from 'orders.parquet'`; see [File formats and options](../engines/wvlet-engine-tables-reference.md#file-formats-and-options) for the formats).
- An engine is one session, like a REPL. Definitions such as `model nation = { ... }`, tables, and the database chosen by `use` stay visible to later queries.
- Queries don't block the event loop. Those of one engine run one at a time, so open several engines to run queries in parallel. Each engine has its own thread and memory.
- `close()` cancels the running query and releases the engine. An engine that is idle doesn't keep the program running.

### Parameters

Write `?` in the query for each value, and pass the values as `params`. A value is never read as query text, so it is safe to pass what a user typed:

```typescript
await db.query('from orders where customer = ? and price > ?', { params: [name, 9.5] });
```

| JavaScript value | Wvlet type |
| --- | --- |
| `string`, `boolean`, `null` | the same |
| `number` | an integer when it is a safe integer, or else `double` |
| `bigint` | an integer, or a `decimal` beyond 64 bits |
| `Date` | `timestamp` with time zone |
| `{ type: 'date', value: '2026-01-31' }` | the `type`: `date`, `time`, `timestamp`, `timestamptz`, `decimal`, or `double` |

`undefined` is an error, so that a missing value doesn't go unnoticed. In Wvlet, `= ?` with `null` finds the rows without a value.

### Results

`query()` runs Wvlet statements and returns the rows of the last query:

- `rows`: objects by column name. `query<Row>()` gives them a type, which isn't checked against the query.
- `columns`: the name and the Wvlet type of each column, such as `{ name: 'id', type: 'long' }`.
- `values`: the rows as arrays. Use it when two columns have the same name, since `rows` keeps only the last one.

`await` reads the whole result into memory. For a large result, loop over the query instead. The rows arrive while the query runs, and only some of them are in memory at a time:

```typescript
for await (const row of db.query<{ id: number; name: string }>("from 'events.parquet'")) {
  console.log(row.id, row.name);
}
```

Leaving the loop early stops the query. You can run other queries on the engine inside the loop, but the first one moves the remaining rows into memory. Open a second engine to avoid that.

| Wvlet type | JavaScript value |
| --- | --- |
| `int`, `double` | `number` |
| `long` | `number`, or `bigint` when it isn't a [safe integer](https://developer.mozilla.org/en-US/docs/Web/JavaScript/Reference/Global_Objects/Number/isSafeInteger) (beyond ±2<sup>53</sup>) |
| `string` | `string` |
| `boolean` | `boolean` |
| `decimal`, `date`, `timestamp`, and other types | `string`, so no precision is lost |
| arrays | `Array` |
| maps and structs | an object |
| NULL | `null` |

:::warning
If a `long` column can hold values beyond ±2<sup>53</sup>, such as hashes or generated ids, type it as `number | bigint`. JavaScript throws a `TypeError` when you add a `bigint` to a `number` or pass one to `JSON.stringify`. Write `id::string` in the query to always get a string.
:::

### Errors and cancel

A failed query rejects with a `QueryError`, and the engine stays usable:

```typescript
import { open, QueryError } from '@wvlet/wvlet/engine';

const db = await open();
try {
  await db.query('from nowhere', { signal: AbortSignal.timeout(10_000) });
} catch (e) {
  if (e instanceof QueryError) {
    console.error(e.statusCode, e.message); // TABLE_NOT_FOUND ...
  }
}
await db.close();
```

- `statusCode` is the kind of error, such as `SYNTAX_ERROR` or `TABLE_NOT_FOUND`. `location` has the `line` and `column` when they are known.
- Pass an `AbortSignal` as `signal` to cancel a query, or to stop it after a time as above. It then rejects with `QUERY_CANCELLED`. Statements that already ran keep their effects.
- A query that needs more memory than the engine's thread has rejects with `RESOURCE_EXHAUSTED`. That ends the engine but not your program: open a new one. Tables saved in a database folder are kept.

### SQL

Pass `language: 'sql'` to run SQL on the same tables, or `'auto'` to accept both languages:

```typescript
await db.query('SELECT count(*) AS n FROM fruits', { language: 'sql' });
```

### Profiles

`open({ profile: 'dev' })` uses the profile `dev` of `~/.wvlet/profiles.json`. Queries still run on the Wvlet engine, and `use <connector>` sends later ones to the profile's DuckDB or Trino:

```typescript
const db = await open({ profile: 'dev' });
await db.query('use my_trino');
const { rows } = await db.query('from orders limit 10');
```

- Values that DuckDB or Trino returns are strings, whatever their type.
- DuckDB also needs `npm install koffi` and the DuckDB library.

### Query history

Queries are recorded in `~/.wvlet/history` on your computer, with their duration, status, and error, but without the values of parameters. [Query history](query-history.md) shows how to read, delete, and turn it off. To turn it off, pass `open({ history: false })`, or set the environment variable `WVLET_HISTORY=off`.

## Compile queries to SQL

`WvletCompiler` turns a Wvlet query into the SQL of another engine, for a database client to run. It works in Node.js and in browsers:

```typescript
import { WvletCompiler } from '@wvlet/wvlet';

const compiler = new WvletCompiler();
const sql = compiler.compile('from users select name, email');
console.log(sql);
// The SQL: select name, email from users
```

### Choose the target

```typescript
import { WvletCompiler } from '@wvlet/wvlet';

// Create a compiler instance
const compiler = new WvletCompiler({
  target: 'duckdb' // or 'trino'
});

// Compile queries
const sql = compiler.compile('from orders where total > 100 select *');
```

### Compile errors

```typescript
import { WvletCompiler, CompilationError } from '@wvlet/wvlet';

const compiler = new WvletCompiler();

try {
  const sql = compiler.compile('invalid query syntax');
} catch (error) {
  if (error instanceof CompilationError) {
    console.error(`Error: ${error.message}`);
    console.error(`Status: ${error.statusCode}`);
    if (error.location) {
      console.error(`Location: line ${error.location.line}, column ${error.location.column}`);
    }
  }
}
```

### Convenience Function

```typescript
import { compile } from '@wvlet/wvlet';

// Quick compilation with default settings
const sql = compile('from users select count(*)');
```

## API Reference

### `WvletCompiler`

The main compiler class for Wvlet queries.

#### Constructor

```typescript
new WvletCompiler(options?: CompileOptions)
```

**Options:**
- `target`: Target SQL dialect (`'duckdb'` | `'trino'`). Default: `'duckdb'`. Any other value is an error
- `profile`: Accepted, but the compiler doesn't use it

#### Methods

##### `compile(query: string, options?: CompileOptions): string`

Compiles a Wvlet query to SQL.

**Parameters:**
- `query`: The Wvlet query string
- `options`: Optional compilation options to override defaults

**Returns:** The compiled SQL string

**Throws:** `CompilationError` if the query is invalid

##### `static getVersion(): string`

Returns the version of the Wvlet compiler.

### Types

#### `CompileOptions`

```typescript
interface CompileOptions {
  target?: 'duckdb' | 'trino';
  profile?: string;
}
```

#### `CompilationError`

```typescript
class CompilationError extends Error {
  statusCode: string;
  location?: ErrorLocation;
}
```

#### `ErrorLocation`

```typescript
interface ErrorLocation {
  path: string;
  fileName: string;
  line: number;      // 1-based
  column: number;    // 1-based
  lineContent?: string;
}
```

## Examples

### Query with JOIN

```typescript
const sql = compiler.compile(`
  from users as u
  join orders as o on u.id = o.user_id
  group by u.name
  agg _.count as order_count
`);
```

### Query with CTE

```typescript
const sql = compiler.compile(`
  with recent_orders as {
    from orders
    where created_at > current_date - '7 days':duration
  }
  from recent_orders
  group by customer_id
  agg total.sum as weekly_total
`);
```

### Window Functions

```typescript
const sql = compiler.compile(`
  from sales
  select 
    product_id,
    sale_date,
    amount,
    sum(amount) over (partition by product_id order by sale_date) as running_total
`);
```

## Browser Usage

Bundle the SDK with your application, for example with Vite, webpack, or esbuild:

```typescript
import { WvletCompiler } from '@wvlet/wvlet';

const compiler = new WvletCompiler();
document.body.textContent = compiler.compile('from users select *');
```

The package replaces the Node.js modules it refers to (`fs`, `os`, `path`, and `zlib`) with empty ones in a browser bundle, so no configuration is needed. A browser can't load the package without a bundler.

With Vite 8, set `build.minify` to `'esbuild'`: its default minifier breaks the compiler's date handling.

## Troubleshooting

### Bundled servers

The engine starts its thread from a file of the package, `dist/worker.js`. If you bundle a Node.js program that uses it, for example with esbuild or webpack, keep the package out of the bundle by listing `@wvlet/wvlet` as an external module.

### Browser Compatibility

The SDK requires browsers that support:
- ES2020 features
- ES modules
- Dynamic imports (for code splitting)

## Source Code

The TypeScript SDK source code is available at:
- [GitHub: sdks/typescript](https://github.com/wvlet/wvlet/tree/main/sdks/typescript)
- [NPM: @wvlet/wvlet](https://www.npmjs.com/package/@wvlet/wvlet)