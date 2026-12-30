# Wvlet in a program

A program runs queries in its own process, with no server. The API only opens an engine, runs
queries, and closes it: create tables, models, and imports with Wvlet statements.

| Option of open | Meaning |
| --- | --- |
| `database` | The L-Store database that keeps the tables: a folder, or an `s3://`, `gs://`, or `az://` URI. Without it, tables live in memory |
| base folder | The folder that relative paths in queries resolve against |
| `profile` | A profile of `~/.wvlet/profiles.json`, whose connectors queries can reach |

Never build a query from values. Write `?` for each value and pass the values in order. In Wvlet,
`= ?` with a null value finds the rows without a value.

## Python

`pip install wvlet`

```python
import wvlet

with wvlet.connect(database="data/mydb") as conn:
    conn.query("from [[1, 'apple'], [2, 'pear']] as t(id, name) save to fruits")
    print(conn.query("from fruits where name = ?", ["pear"]).rows)  # [(2, 'pear')]
```

`conn.query_arrow(...)` returns a `pyarrow.Table`.

## Node.js

`npm install @wvlet/wvlet` (Node.js 22+)

```typescript
import { open } from '@wvlet/wvlet/engine';

const db = await open({ database: 'data/mydb' });
const { rows } = await db.query('from fruits where name = ?', { params: ['pear'] });
await db.close();
```

## Java and Scala

`org.wvlet.lang:wvlet-runner_3` from `https://repo.wvlet.org/maven2` (JDK 24+)

```java
import java.util.List;
import wvlet.lang.embedded.*;

try (WvletEmbed engine = WvletEmbed.open(WvletEmbedConfig.defaults().withDatabase("data/mydb"))) {
  for (WvletEmbedRow row : engine.query("from fruits where name = ?", List.of("pear")).rowList())
    System.out.println(row.getLong("id") + " " + row.getString("name"));
}
```

In Scala, pass the values as `Seq("pear")`. Tools connect with JDBC: `jdbc:wvlet:<folder>`.

## Rust

The `wvlet` crate is in `sdks/rust` of the Wvlet repository, and not on crates.io yet.

```rust
let db = Connection::open(Config::new().database("data/mydb"))?;
let fruits: Vec<Fruit> = db.query("from fruits where name = ?", params!["pear"])?.rows_as()?;
```

## Errors

Each language raises an error with a status code, such as `TABLE_NOT_FOUND`, a message, and the
line and column in the query when they are known. The engine stays usable after an error.

## Query history

Every query of a program is recorded in table `queries` of the L-Store database
`~/.wvlet/history`, without the values of parameters. Give its absolute path, since a query doesn't
expand `~`:

```wvlet
import database '/home/me/.wvlet/history' as history
from history.queries
where status = 'failed'
order by started_at desc
limit 10
select started_at, duration_ms, client, error, query
```

The columns are `id`, `started_at` (UTC), `duration_ms`, `status` (`succeeded`, `failed`,
`cancelled`), `error_code`, `error`, `row_count`, `language`, `client`, `database`, and `query`.
`WVLET_HISTORY=off` turns it off, and deleting the folder deletes it.
