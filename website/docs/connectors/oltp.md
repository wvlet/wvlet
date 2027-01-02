---
sidebar_label: OLTP Tables
description: "Read and write the keyed tables of Wvlet's OLTP store with ordinary Wvlet: key lookups, append on a primary key, update, delete, and transaction blocks that commit as one transaction."
---

# OLTP Tables

An `oltp` connector stores tables in Wvlet's transactional key-value store. Use one when an application needs fast reads and writes by key, together with analytics in the same language. You write ordinary Wvlet: a filter on the key becomes a key lookup, `append … on` and `update` change rows in a transaction, and the same tables join with Parquet and L-Store tables on the Wvlet engine.

```wvlet
from app.accounts where id = 42
select name, balance

from app.accounts where id = 42
update balance = balance - 10
```

OLTP connectors run in the JVM `wvlet` CLI (`wvlet run`, the REPL, and `wvlet server`) and in the [JDBC driver](../bindings/jdbc.md#use-a-profile).

## Add an OLTP connector

Define the tables with `create table` and `create index` statements in a schema file:

```sql title='schema.sql'
create table accounts (id bigint primary key, name text, balance bigint);
create index on accounts (name);
create table stock (w_id int, item text, qty int, primary key (w_id, item));
```

Then add a connector of type `oltp` to your profile:

```jsonc title='~/.wvlet/profiles.json'
{
  "profiles": [
    {
      "name": "dev",
      "connectors": [
        { "name": "wvlet", "type": "wvlet", "default": true },
        {
          "name": "app",
          "type": "oltp",
          "properties": { "schema": "schema.sql", "path": "data/app" }
        }
      ]
    }
  ]
}
```

The connector takes these keys under `properties`:

| Property | Meaning |
| --- | --- |
| `schema` | A file of `create table` and `create index` statements. Column types are `bigint`, `int`, `double precision`, `boolean`, and `text`. A primary key may have several columns. The path is relative to the folder you start Wvlet in. The file can be next to your queries: Wvlet doesn't run it as one. Required, unless `ddl` is set. |
| `ddl` | The same statements inline, instead of `schema` (default: none) |
| `path` | The folder that stores the data (default: none, the tables live in memory until the process exits) |
| `isolation` | `ssi` (serializable, the default) or `si` (snapshot isolation). Under `si`, a transaction fails only when a row it writes changed after it began; under `ssi`, also when a row it read changed. |
| `buffer` | The memory for data read from the `path` folder, such as `512MB` or `4GB`. The default is a quarter of the JVM's maximum heap. The data can be larger than this: Wvlet reads the rest from disk when a query needs it. |
| `mirror` | The L-Store database to copy the tables into (default: none): a folder, or an object store URL such as `s3://bucket/lake`. A relative folder is under the work folder, as for `lstore` of the `wvlet` connector. See [Copy the tables into L-Store](#copy-the-tables-into-l-store). Needs `path`. *Not released yet: newer than 2026.12.3.* |
| `mirrorInterval` | How long to wait between two copies of the changes, such as `500ms`, `5s` (the default), or `1m` *Not released yet: newer than 2026.12.3.* |
| `logNodes`, `logNode`, `sharedStorage`, `logToken`, `takeover` | Let several servers keep the tables together (default: none, the tables are on one machine): see [Survive the loss of a machine](#survive-the-loss-of-a-machine) *Not released yet: newer than 2026.12.3.* |
| `s3Region`, `s3Endpoint`, `s3PathStyle`, `s3Anonymous` | How to reach a `mirror` or the `sharedStorage` on S3, with the same values and defaults as for the `wvlet` connector *Not released yet: newer than 2026.12.3.* |

Tables are named `<connector>.<table>`, such as `app.accounts`. Wvlet can't create or drop them yet: [change the schema file](#change-the-schema-file) instead.

:::warning One process per folder
Only one process can open a store folder at a time. A second `wvlet` process on the same `path` fails with an error that says the store is open in another process.
:::

The folder takes more space than the rows, since Wvlet keeps old versions until it rewrites the files in the background. Plan for about 2.5 times the size of the rows. After you delete many rows, the space becomes free once Wvlet has rewritten the files.

:::warning Upgrading a store
The first time this version opens a folder that an older Wvlet wrote, it converts the files, which takes longer for a larger store. Older versions can't open the folder afterwards. Copy the folder first if you may need to go back.
:::

If a write to the folder fails, for example because the disk is full, the commit fails. The next transaction opens the store again, so you don't need to reconnect after you fix the cause.

## Change the schema file

You can add tables and add or remove indexes at any time. When Wvlet next opens the folder, it builds a new index from the rows that the table already has, so the first start takes longer for a large table.

A table that has rows takes only these column changes:

- Rename a column, to a name that no column of the table had before the change
- Remove the last column
- Change an `int` column to `bigint`

:::warning Other column changes need a new table
If you add a column, remove one that isn't the last, reorder columns, change another type, or change the primary key, the store doesn't open, and the error names the column. The rows stay as they are: take the change back, or add a table with the new columns under another name and copy the rows with `append to`.
:::

Versions up to 2026.12.3 don't check the columns, and may read wrong values from the old rows without an error. A newer version keeps the columns of each table in the file `schema` in the `path` folder. It writes the file when it first opens a folder, from the schema file that you have then, so upgrade before you change columns, not in the same step. If the old rows don't fit the columns, Wvlet logs a warning and leaves the table out of the file until they do. If you did both and the file has the wrong columns, correct the schema file, delete `schema` from the `path` folder, and start Wvlet again. Never delete it for another reason.

Versions up to 2026.12.3 didn't build a new index from old rows, so queries by such an index can miss rows. To build an index again, take its `create index` statement out, start Wvlet and run a query on the table, and then put the statement back.

## Read by key

A filter on the primary key reads only the matching rows:

- `where id = 42` reads one row, and `where id in (1, 2, 3)` reads each listed row. For a key of several columns, every key column needs an equality or an `in` list.
- `where id between 10 and 20`, `>`, and `<` read a key range.
- For a key of several columns, equalities on the leading columns read a range: `from app.stock where w_id = 1`.
- An equality on an indexed column reads through the index: `from app.accounts where name = 'alice'`.

Other filters, joins, and aggregations run on the Wvlet engine, which reads the table at one version:

```wvlet
from app.stock
join app.accounts on stock.w_id = accounts.id
group by accounts.name
agg stock.qty.sum as qty
```

A join on the key or an indexed column reads only the rows that can match when the other side is smaller. This query reads the stock of one warehouse, not the whole table:

```wvlet
from app.stock
join app.accounts on stock.w_id = accounts.id
where accounts.id = 1
select stock.item, stock.qty
```

With DuckDB as the active engine, Wvlet copies only the rows these filters select into DuckDB, all read at one version.

A range on a `text` key column narrows the read only by equality. The query still returns the right rows; it reads more of them.

## Repeated statements

A process that runs the same statement many times with different values, such as a server or a benchmark driver, compiles it only once. Statements that differ only in their numbers or quoted strings, written the same way otherwise, reuse the compiled plan with the new values:

```wvlet
from app.accounts where id = 42
from app.accounts where id = 43
```

The second statement skips parsing and type checking. This applies to queries and writes that use only OLTP tables and inline rows, and to `transaction { … }` blocks of such statements, run without an access policy. A value of another length (`id = 420`) compiles once more and is then reused as well.

## Write rows

| Statement | What it does |
| --- | --- |
| `append to app.t on <key> { query }` | Inserts each row, or replaces the row with the same key. `on` must name the table's primary key columns. Columns the query leaves out keep their stored values. |
| `append to app.t { query }` | Inserts the rows, matching columns by position. A key that already exists fails the statement. |
| `from app.t where … update c = e, …` | Changes the matching rows. Changing a key moves the row; the new key must be free. |
| `from app.t where … delete` | Deletes the matching rows |

The rows of an `append` come from any query: inline rows, a file, or another table, including the same OLTP table.

```wvlet
append to app.accounts on id {
  from [[1, 'alice', 100], [2, 'bob', 200]] as t(id, name, balance)
}

from app.accounts where id = 1
select id + 100 as id, name, balance
append to app.accounts
```

Each statement is one transaction: its reads and writes commit together at one version, or nothing is written. `save to` can't replace an OLTP table; use `append`, `update`, or `delete`.

## Transactions

A `transaction { … }` block runs its statements as one transaction of the store. Statements in the block read its own writes, and the block commits at its end. A failed `test` or an error in the block discards all of its writes.

```wvlet
transaction {
  from app.accounts where id = 1 update balance = balance - 30
  from app.accounts where id = 2 update balance = balance + 30
  from app.accounts where id in (1, 2)
  agg balance.sum as total
  test _.rows should be [[300]]
}
```

- **Conflicts write nothing.** When a concurrent commit changed rows the block read or wrote, the block can't commit, and none of its writes are kept.
  - **On `wvlet server`**, the server runs the block again, up to 10 times, before it answers with `COMMIT_CONFLICT`. It does this only when every statement in the block reads and writes OLTP tables or inline rows, so nothing else happens twice. You get the results of the run that committed.
  - **Everywhere else** (the CLI, the embedded API, and blocks that also use files, models, flows, or other tables), the block fails with `COMMIT_CONFLICT`. Run it again.
- **One round trip on a server.** Send the whole block as one query, from JDBC, the CLI with `--host`, or the HTTP API: it runs, commits, and returns the rows of its last query in one request.
- **Large transactions.** With a `path`, a transaction can be larger than memory: Wvlet writes its rows to files in that folder, which needs free disk space for about twice their size. With `logNodes`, it also uploads them to the `sharedStorage` before the commit.
  - An `update` or a merge (`append to … on … when`) still needs memory for the rows it changes.
  - Without a `path`, a transaction can have up to 1 GB. The open transactions together can use at most a quarter of the maximum heap. A larger one fails with `RESOURCE_EXHAUSTED` and writes nothing. Load more rows with several statements.
  - After the first large transaction, versions of Wvlet without this feature can't open the folder. With `logNodes`, update Wvlet on every machine before the first one.
- **One store per block.** A block can read any tables, but it can write to only one store: one OLTP connector or one L-Store database. A block that writes to two fails before it commits anything.
- **Any engine.** A block that writes only OLTP tables runs whichever engine is active, DuckDB and Snowflake too. On those engines, a write to any other table in the block fails with `NOT_IMPLEMENTED` and the block writes nothing; compile such a block to SQL (`BEGIN TRANSACTION … COMMIT`) instead. Reads of the engine's tables in the block aren't part of the OLTP transaction.
- A single statement outside a block fails with `COMMIT_CONFLICT` on a conflict, on a server too. Put it in a block to have the server run it again.

## Copy the tables into L-Store

*Not released yet: newer than 2026.12.3.*

Set `mirror` to keep a columnar copy of the tables in an [L-Store](../engines/wvlet-engine-lstore.md) database. Queries that read much of a table then run on the copy, while the application goes on writing rows. Give the `wvlet` connector the same database if you also want to query the copy itself:

```jsonc
"connectors": [
  {
    "name": "wvlet",
    "type": "wvlet",
    "default": true,
    "properties": { "lstore": "data/lake" }
  },
  {
    "name": "app",
    "type": "oltp",
    "properties": { "schema": "schema.sql", "path": "data/app", "mirror": "data/lake" }
  }
]
```

The process that has the store open copies all tables once, then only the rows that changed, every `mirrorInterval`. Commits don't wait for it. Each copy holds whole transactions, so the copied tables always agree with each other.

```wvlet
-- The table, with every commit so far
from app.accounts
group by name
agg sum(balance) as total

-- Its copy, a few seconds behind
from accounts
```

### Analytic queries on fresh rows

Keep querying `app.accounts`. Its rows are always those of the latest commit, whichever way Wvlet reads them:

- **A query by key**, such as `where id = 42`, a short key range, or a join with a few rows of another table, reads the store.
- **A query over much of the table** reads the copy, and takes the rows that changed after it from the store.
- **A `transaction { … }` block**, and a statement that writes to the store, always reads the store.

`explain` tells how each table is read:

```wvlet
explain from app.accounts group by name agg sum(balance) as total
```

A line such as `mirror at version 120, and 3 keys changed up to version 124` means that the query reads the copy and adds three changed rows. Without the copy, the plan shows `remote app: accounts`.

- Only queries on the Wvlet engine use the copy. DuckDB still gets the rows from the store.
- While the copy can't be read, or the changes after it take more than 128 MB, queries read the store: the rows are the same, but large scans take longer.

### Keep the copy running

- **Check the copy** with `call app.mirror_status()`. It returns the version of the store that the copy holds, how many commits it is behind, when it last had every commit, and why the last try failed.
- **If the database can't be reached**, commits go on, and Wvlet tries again and logs a warning. The store's folder grows until the copy catches up.
- **If you replace the store's folder with an older backup**, the copy stops, since it has rows that the store doesn't. Run `call app.rebuild_mirror()` to copy the tables again. On a server with an access policy, only an admin can.
- **If you change a table's columns** in the schema file, Wvlet copies that table again with the next commit. Only [some changes](#change-the-schema-file) are safe for a table that has rows.
- **To stop copying**, take the setting out. The copied tables stay as they are.
- Wvlet names the store in the database after its folder (`app` for `data/app`), so keep that name, and give two stores that share a database different ones.
- If the database already has a table of the same name that isn't a copy, Wvlet leaves it alone and copies nothing: rename one of the two.
- Only the store can write to the copied tables. On a server, they need their own grants.

## Survive the loss of a machine

*Not released yet: newer than 2026.12.3.*

By default, the tables live on one machine. With three `wvlet server`s, each commit is on the disks of at least two of them before the client gets its answer. When the machine that writes is lost, another server takes over by itself, with every commit that was acknowledged.

You need:

- Three machines, or five to survive the loss of two, each with a `wvlet server` and a disk for `path`
- A folder in an object store that all of them can read and write, such as an S3 bucket
- A network between them that others can't listen on: the requests between the servers aren't encrypted

Set it up:

1. Create one secret for the servers, and set it on each machine:

   ```bash
   export WVLET_OLTP_TOKEN=<the output of: openssl rand -hex 32>
   ```

2. On each machine, set the address of its own log node, which is one of the three in the profile:

   ```bash
   export WVLET_OLTP_NODE=http://db1:7070
   ```

3. Give all servers the same connector in their profile:

   ```jsonc
   {
     "name": "app",
     "type": "oltp",
     "properties": {
       "schema": "schema.sql",
       "path": "data/app",
       "logNodes": "http://db1:7070,http://db2:7070,http://db3:7070",
       "logNode": "${WVLET_OLTP_NODE}",
       "logToken": "${WVLET_OLTP_TOKEN}",
       "sharedStorage": "s3://my-bucket/oltp/app"
     }
   }
   ```

4. Start `wvlet server` on each machine. One of them starts to write about 10 seconds after two of them run.

| Property | Meaning |
| --- | --- |
| `logNodes` | The addresses of the servers' log nodes, 3 or 5, separated by commas. The server opens this port itself, so use one that is free, and let only the other servers reach it. |
| `logNode` | The one of `logNodes` that this server runs |
| `logToken` | The secret that the servers share. Whoever has it can read and change the tables. It may be left out only when all `logNodes` are on this machine. |
| `sharedStorage` | A folder of an object store (`s3://`, `gs://`, or `az://`) that no other store uses. Wvlet keeps checkpoints of the tables and the older changes there. |
| `takeover` | How long the writing server must be silent before another one takes over, `1s` or more (default: `10s`). With a short time, a pause of the network or a busy machine can cause a takeover. It must be the same on every server. |

### What clients see

- **One server at a time reads and writes the tables.** The others refuse queries on them with an error that names the log node of the server to use. Send the queries there, or try the servers in turn.
- **During a takeover, queries on the tables fail.** It takes the `takeover` time and a few seconds. We measured 12 to 13 seconds with the default.
- **A commit can end with `COMMIT_RESULT_UNKNOWN`** when the writing server is replaced before most log nodes answered. The rows may be there or not, and Wvlet doesn't run the statement again by itself. Read the rows before you repeat it. The same holds for a commit whose server died before it answered.
- **Commits wait for the network** between the machines, and for the disk of a second machine.

### Keep the servers running

- **Two of three servers must run**, or three of five. With fewer, reads and writes stop, and go on once enough servers are back.
- **To replace a machine**, start a server with the same `logNode` address and an empty `path` folder. It gets the log from the server that writes.
- **A planned restart** of the writing server takes as long as its loss, so restart the other two first.
- **When the shared storage can't be reached**, commits go on, and the log on the servers grows. No server can take over until it is back.
- **To change the schema file**, stop all servers, change it on each, and start them again. The same [column changes](#change-the-schema-file) are safe as for a single server. A server whose columns don't fit the rows doesn't write, and its error names the column. The store keeps the columns itself, so there is no file to delete.
- **Never delete files in `sharedStorage`** by hand or with a lifecycle rule.
- An existing store of a single server can't be changed into one of several: start with an empty folder, and copy the rows. `mirror` doesn't work with `logNodes` yet.

## Related pages

- [Connectors](./index.md) lists the other connectors.
- [Federated Queries](../usage/federated-queries.md) explains how one query reads tables of several connectors.
- [L-Store](../engines/wvlet-engine-lstore.md) is the versioned table store for analytics.
