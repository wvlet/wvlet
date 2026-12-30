# Wvlet TypeScript SDK

TypeScript/JavaScript SDK for [Wvlet](https://wvlet.org/), a flow-style query language. It runs queries in your Node.js process, and compiles them to SQL in Node.js and browsers.

## Installation

```bash
npm install @wvlet/wvlet
# or
yarn add @wvlet/wvlet
# or
pnpm add @wvlet/wvlet
```

## Run queries

In Node.js, with no server or database (preview):

```typescript
import { open } from '@wvlet/wvlet/engine';

const db = await open({ database: 'data/mydb' });
await db.query("from 'orders.parquet' save to orders");
const { rows } = await db.query('from orders where price > ?', { params: [100] });
console.log(rows);
await db.close();
```

See [the documentation](https://wvlet.org/wvlet/docs/bindings/typescript) for databases, values, errors, and cancel.

## Compile to SQL

```typescript
import { WvletCompiler } from '@wvlet/wvlet';

const compiler = new WvletCompiler();

// Compile a Wvlet query to SQL
const sql = compiler.compile('from users select name, email');
console.log(sql);
// Output: SELECT name, email FROM users
```

## Usage

### Basic Compilation

```typescript
import { WvletCompiler } from '@wvlet/wvlet';

const compiler = new WvletCompiler({
  target: 'duckdb' // or 'trino'
});

// Compile a query
const sql = compiler.compile('from users where age > 18 select *');
```

### Error Handling

```typescript
import { WvletCompiler, CompilationError } from '@wvlet/wvlet';

const compiler = new WvletCompiler();

try {
  const sql = compiler.compile('invalid query syntax');
} catch (error) {
  if (error instanceof CompilationError) {
    console.error(`Error at line ${error.location?.line}, column ${error.location?.column}`);
    console.error(`Message: ${error.message}`);
    console.error(`Status: ${error.statusCode}`);
  }
}
```

### Convenience Function

```typescript
import { compile } from '@wvlet/wvlet';

// Use the default compiler with a single function call
const sql = compile('from orders select count(*)');
```

## API Reference

### WvletCompiler

#### Constructor

```typescript
new WvletCompiler(options?: CompileOptions)
```

Options:
- `target`: Target SQL dialect ('duckdb' | 'trino'). Default: 'duckdb'
- `profile`: Profile name for configuration

#### Methods

##### compile(query: string, options?: CompileOptions): string

Compiles a Wvlet query to SQL.

##### static getVersion(): string

Returns the version of the Wvlet compiler.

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
  with active_users as {
    from users
    where last_login > current_date - '30 days':duration
  }
  from active_users
  select name, email
`);
```

## Browser Support

The compiler works in Node.js and in modern browsers that support ES modules. The engine needs Node.js.

## License

Apache License 2.0

## Contributing

See the [main Wvlet repository](https://github.com/wvlet/wvlet) for contribution guidelines.