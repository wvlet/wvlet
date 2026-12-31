---
sidebar_label: Python
---

# Python SDK

The Wvlet Python SDK runs Wvlet queries in your Python process on Wvlet's own [engine](../engines/wvlet-engine.md), and compiles Wvlet queries to SQL for other engines. Both use a native library bundled in the wheel.

## Installation

```bash
pip install wvlet            # or "wvlet[arrow]" for pandas, Polars, and pyarrow
```

See [Platform support](#platform-support) for the platforms that have a wheel, and [Install from source](#install-from-source) for a development version.

## Run queries

:::info Preview
The engine API is new and may change.
:::

*Not released yet: newer than 2026.12.3 (`database`, `profile`, and parameters).*

This program saves a table in a database folder and queries it:

```python
import wvlet

with wvlet.connect(database="data/mydb") as conn:
    conn.query("from [[1, 'apple'], [2, 'banana']] as t(id, name) save to fruits")

    r = conn.query("from fruits where name = ?", ["banana"])
    print(r.rows)        # [(2, 'banana')]
    print(r.columns)     # [('id', 'int'), ('name', 'string')]
    print(r.to_dicts())  # [{'id': 2, 'name': 'banana'}]
```

The table stays in the folder `data/mydb`, and another program that opens the same database reads it.

`wvlet.connect()` opens an engine session. Close it with `close()`, or use `with`. It takes these options:

- `database`: the [database](../usage/databases.md) that keeps the tables, as a folder or an `s3://`, `gs://`, or `az://` URI. It is created if it doesn't exist. Without it, tables live in memory and are gone when the connection closes. *Not released yet: newer than 2026.12.3.*
- `base_dir`: the folder that relative paths resolve against (default: the current directory).
- `profile`: the name of a profile in `~/.wvlet/profiles.json`. Queries still run on the Wvlet engine, and `use <connector>` sends later ones to the profile's DuckDB or Trino. *Not released yet: newer than 2026.12.3.*

Good to know:

- Manage data with Wvlet statements, not API calls. A query reads files directly (`from 'orders.parquet'`; see [File formats and options](../engines/wvlet-engine-tables-reference.md#file-formats-and-options) for the formats).
- A connection is one session, like a REPL. Definitions such as `model nation = { ... }`, tables written by `save to` or `create table`, and the database chosen by `use` stay visible to later queries. A later definition of the same name replaces the earlier one, and a query that fails keeps none of its definitions. Open another connection for a separate session.
- `query()` runs Wvlet statements and returns a `QueryResult` with the rows of the last query: `columns` (name and type pairs), `rows` (tuples), and `to_dicts()`.
- Values are `int`, `float`, `bool`, `str`, and `None`. Decimals, dates, and timestamps are strings, so no precision is lost.
- NaN and infinity inside a struct or a map are the strings `"NaN"`, `"Infinity"`, and `"-Infinity"`.
- A failed query raises `wvlet.QueryError`, with `status_code` (such as `TABLE_NOT_FOUND`), `message`, and the `line` and `column` of the mistake in the query, when they are known.
- Pass `language="sql"` to `query()` to run SQL. *Not released yet: newer than 2026.12.3.*
- Threads can share a connection; its queries run one at a time. Open one connection per thread to run queries in parallel.

### Parameters

*Not released yet: newer than 2026.12.3.*

Write `?` in the query for each value, and pass the values as a list. A value is never read as query text, so it is safe to pass what a user typed:

```python
conn.query("from orders where customer = ? and price > ?", [name, 9.5])
```

| Python value | Wvlet type |
| --- | --- |
| `str`, `bool`, `None`, `float` | `string`, `boolean`, null, `double` |
| `int` | an integer, or a `decimal` beyond 64 bits |
| `decimal.Decimal` | `decimal`, or an integer when it has no decimal places |
| `datetime.date`, `datetime.time` | `date`, `time` |
| `datetime.datetime` | `timestamp`, with a time zone if the value has one |
| `uuid.UUID` | `string` |

In Wvlet, `= ?` with `None` finds the rows without a value.

### Stop a query

*Not released yet: newer than 2026.12.3.*

Ctrl-C stops the running query and raises `KeyboardInterrupt`, also in a notebook. From another thread, call `conn.cancel()`: the query raises `QueryError` with the status `QUERY_CANCELLED`. The connection stays usable in both cases.

## Arrow and DataFrames

`wvlet.query()` runs a query and returns a [`pyarrow.Table`](https://arrow.apache.org/docs/python/generated/pyarrow.Table.html), which pandas, Polars, and DuckDB read directly:

```python
import wvlet

t = wvlet.query("from 'orders.parquet' select o_orderdate, o_totalprice")
df = t.to_pandas()
```

- `wvlet.query(text)` opens a session for this one call, and takes `params=` and the options of `connect()`. To keep definitions and tables between queries, call `conn.query_arrow(text, params)` on a connection. *Not released yet: newer than 2026.12.3 (`params`, and all options but `base_dir`).*
- Decimals, dates, and timestamps keep their types (`decimal128`, `date32`, `timestamp`). Times are strings, and lists, maps, and structs are JSON text.
- Rows don't become Python objects, so prefer it to `conn.query()` for large results. The whole result is read into memory.
- Install `pyarrow` with `pip install "wvlet[arrow]"`. Without it, `conn.query()` still works.

## Query history

*Not released yet: newer than 2026.12.3.*

Queries are recorded in `~/.wvlet/history` on your computer, with their duration, status, and error, but without the values of parameters. [Query history](query-history.md) shows how to read, delete, and turn it off. To turn it off, pass `wvlet.connect(history=False)`, or set the environment variable `WVLET_HISTORY=off`.

## User-defined functions

Register a Python function on a connection, and later queries call it like a built-in function:

```python
import wvlet

def score(text: str) -> float:
    return len(text) / 10

with wvlet.connect() as conn:
    conn.create_function("score", score)
    conn.query("from [['good'], ['very good']] as t(text) select text, score(text)")
```

A table function is a class whose `eval` yields the rows for one input row; queries call it with `apply`, and each output row keeps the columns of its input row:

```python
@wvlet.udtf(returns="token: string, pos: int")
class Tokens:
    def eval(self, text: str):
        for i, t in enumerate((text or "").split()):
            yield t, i

conn.create_table_function("tokens", Tokens)
conn.query("from [[1, 'a b']] as t(id, text) | apply tokens(text) | select id, token, pos")
```

- Types come from the annotations (`str`, `int`, `float`, `bool`, `datetime.date`, `datetime.datetime`) or from `args=` and `returns=`, such as `args=["string"], returns="double"` or `args="text: string"`. Wvlet types are `boolean`, `int`, `long`, `double`, `string`, `date`, and `timestamp`.
- Arguments arrive as Python values, `None` for NULL; dates and timestamps are `datetime` objects.
- `kind="arrow"` calls the function once per batch with a `pyarrow` array per argument, and takes an array (or a list) back (`pip install pyarrow`). Batches cross through the Arrow C Data Interface without building Python objects, so vectorized functions such as `pyarrow.compute` kernels run far faster than per-row functions.
- A table function with `kind="arrow"` takes the batch's arrays and returns a `pyarrow` Table, RecordBatch, or dict of columns: an `_input` column with the input row (0-based, ascending) of each output row, then the declared columns.
- A table function's rows are tuples, dicts keyed by column name, or single values for one column. Each batch gets a new instance of the class.
- `@wvlet.udf(...)` and `@wvlet.udtf(...)` keep the declaration with the code. Pass `deterministic=True` when the same arguments always give the same result.
- An exception fails the query with `UDF_ERROR`, naming the function and the exception. Registering a name again replaces the function, and `drop_function(name)` removes it.
- The engine calls functions from its own threads, once per batch of rows. Each call takes the GIL, so Python code runs one batch at a time; a function can't use the connection that calls it, though other connections work.

## Compile queries to SQL

`compile()` turns a Wvlet query into the SQL of a target engine, such as DuckDB or Trino, for a database client to run.


```python
from wvlet import compile

# Compile a simple query
sql = compile("from users select name, age where age > 18")
print(sql)
# The SQL: select name, age from users where age > 18

# Use model references
sql = compile("""
model UserStats = {
  from users
  group by user_id
  agg _.count as event_count
}

from UserStats
where event_count > 100
""")
```

## Basic Usage

### Simple Compilation

The simplest way to use Wvlet is through the `compile` function:

```python
from wvlet import compile

# Basic select
sql = compile("from products select name, price")

# With filtering
sql = compile("from orders where status = 'completed' select order_id, total")

# With joins
sql = compile("""
from orders as o
join customers as c on o.customer_id = c.id
select o.order_id, c.name, o.total
""")
```

### Using the Compiler Class

For more control, use the `WvletCompiler` class:

```python
from wvlet.compiler import WvletCompiler

# Create compiler with specific target
compiler = WvletCompiler(target="trino")

# Compile multiple queries
queries = [
    "from users select count(*)",
    "from products where price > 100 select name, price"
]

for query in queries:
    sql = compiler.compile(query)
    print(sql)
```

## Advanced Features

### Models (CTEs)

Models in Wvlet are like CTEs but more intuitive:

```python
sql = compile("""
model ActiveUsers = {
  from users 
  where last_login > current_date - '30 days':duration
  select user_id, email
}

model UserOrders = {
  from orders as o
  join ActiveUsers as u on o.user_id = u.user_id
  select o.*, u.email
}

from UserOrders
group by email
agg count(*) as order_count
""")
```

### Window Functions

```python
sql = compile("""
from sales
select 
  date,
  amount,
  sum(amount) over (order by date rows [-7,0]) as rolling_7day_sum,
  rank() over (partition by product_id order by amount desc) as rank_by_product
""")
```

### Pivot Operations

```python
sql = compile("""
from sales
pivot on category in ('Electronics', 'Clothing', 'Food')
group by date
agg amount.sum
""")
```

## Integration Examples

### With DuckDB

```python
import duckdb
from wvlet import compile

# Compile Wvlet to SQL
wvlet_query = """
from 'sales.parquet'
where region = 'North America'
group by date_trunc('month', date) as month
agg sum(amount) as total_sales
order by month
"""

sql = compile(wvlet_query, target="duckdb")

# Execute with DuckDB
conn = duckdb.connect()
df = conn.execute(sql).fetchdf()
```

### With Pandas

```python
import pandas as pd
import numpy as np
import duckdb
from wvlet import compile

# Create sample data
df = pd.DataFrame({
    'user_id': range(1, 101),
    'score': np.random.randint(0, 100, 100),
    'category': np.random.choice(['A', 'B', 'C'], 100)
})

# Save to parquet
df.to_parquet('users.parquet')

# Analyze with Wvlet
sql = compile("""
from 'users.parquet'
group by category
agg 
  avg(score) as avg_score,
  count(*) as user_count
""", target="duckdb")

result = duckdb.sql(sql).fetchdf()
```

### With SQLAlchemy

```python
from sqlalchemy import create_engine, text
from wvlet import compile

engine = create_engine("postgresql://user:pass@localhost/db")

wvlet_query = """
from orders as o
join customers as c on o.customer_id = c.id
where o.created_at > current_date - 7
group by c.name
agg sum(o.total) as weekly_total
where weekly_total > 1000
"""

sql = compile(wvlet_query)  # Uses default SQL dialect

with engine.connect() as conn:
    result = conn.execute(text(sql))
    for row in result:
        print(row)
```

## Error Handling

```python
from wvlet import compile
from wvlet.compiler import CompilationError

try:
    sql = compile("invalid query syntax")
except CompilationError as e:
    print(f"Compilation failed at line {e.line}, column {e.column}: {e}")
```

`line` and `column` are `None` when the error has no place in the query.

## Performance Considerations

The native library provides significant performance improvements:

```python
import time
from wvlet import compile

# Benchmark native compilation
start = time.time()
for _ in range(100):
    compile("from users select * where age > 21")
print(f"Native: {time.time() - start:.2f}s")
```

## Platform Support

### Native Library Availability

`pip install wvlet` installs the wheel for your platform:

| Platform | Requires |
|----------|----------|
| Linux x86_64, aarch64 | glibc 2.35 or later (Ubuntu 22.04, Debian 12), libcurl, zlib |
| macOS arm64 (Apple silicon) | macOS 14 or later |
| Windows x86_64, arm64 | Microsoft Visual C++ Redistributable |

On other platforms (Intel macOS, musl-based Linux such as Alpine, older glibc), pip installs the source package, which has no native library, so `connect()` and `compile()` raise `NotImplementedError`.


## Install from source

```bash
# Install latest development version
pip install git+https://github.com/wvlet/wvlet.git#subdirectory=sdks/python

# Install editable version for development
git clone https://github.com/wvlet/wvlet.git
cd wvlet/sdks/python
pip install -e .
```

A source install has no native library. Copy `lib/` of your platform's `libwvlet` package from a [GitHub release](https://github.com/wvlet/wvlet/releases) into `wvlet/libs/<platform>/` (for example `wvlet/libs/darwin_arm64/libwvlet.dylib`).

## API Reference

### `wvlet.compile(query: str, target: str = None) -> str`

Compile a Wvlet query to SQL.

**Parameters:**
- `query` (str): The Wvlet query to compile
- `target` (str, optional): Target SQL dialect ("duckdb", "trino", etc.). An unknown name raises `CompilationError`

**Returns:**
- str: The compiled SQL query

**Raises:**
- `CompilationError`: If the query cannot be compiled
- `NotImplementedError`: If the native library is not available for the current platform

### `wvlet.compiler.WvletCompiler`

Main compiler class for more control over compilation.

#### `__init__(self, target: str = None, wvlet_home: str = None)`

Initialize a new compiler instance.

**Parameters:**
- `target` (str, optional): Default target SQL dialect
- `wvlet_home` (str, optional): Path to Wvlet home directory

#### `compile(self, query: str, target: str = None) -> str`

Compile a Wvlet query to SQL.

**Parameters:**
- `query` (str): The Wvlet query to compile
- `target` (str, optional): Override default target for this compilation

**Returns:**
- str: The compiled SQL query

## Troubleshooting

### Native Library Not Found

`NotImplementedError: The wvlet native library is not available: ...` says why:

- `no native library for ...`: your platform has no wheel (see Platform Support above).
- `... is missing; install a platform wheel`: pip installed the source package. Check your platform, then `pip install --force-reinstall --only-binary :all: wvlet`.
- `failed to load ...`: the library is installed but a dependency is missing, for example libcurl on Linux (`apt-get install libcurl4`).

### Compilation Errors

For query compilation errors:

1. Check query syntax matches [Wvlet syntax guide](/docs/syntax/)
2. Use the CLI to validate: `wvlet compile "your query"`

## Next Steps

- Explore the [example scripts](https://github.com/wvlet/wvlet/tree/main/sdks/python/examples) on GitHub
- Read the [Wvlet syntax guide](/docs/syntax/) to learn more query patterns
- Try the [interactive tutorial notebook](https://github.com/wvlet/wvlet/blob/main/sdks/python/examples/wvlet_tutorial.ipynb)
- Join the [Wvlet community](https://github.com/wvlet/wvlet/discussions) for support
