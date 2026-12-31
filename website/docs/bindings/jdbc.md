# JDBC

Query files with Wvlet's [engine](../engines/wvlet-engine.md) from any JDBC tool or application: DBeaver, DataGrip, Spark's JDBC source, or your own Java code. Like `jdbc:duckdb:`, the driver can run the engine inside the tool's process, so there is no server or database to start. It can also connect to a [Wvlet server](../usage/remote-server.md) with `jdbc:wvlet://host`. Tools send SQL, and you can type Wvlet queries in the same editor.

## Connect

1. Download `wvlet-jdbc-<version>-all.jar` from the [GitHub releases](https://github.com/wvlet/wvlet/releases). It holds the driver and everything it needs.
2. Add it as a driver in your tool, with the driver class `wvlet.lang.jdbc.WvletDriver`.
3. Connect with a URL that names a folder: `jdbc:wvlet:/path/to/data`. File paths in queries, such as `from 'orders.parquet'`, resolve against that folder.

To list your data in the tool's navigator, put a Wvlet file in the folder that defines models over it, and name it in the `init` property:

```wvlet
model orders = { from 'orders.parquet' }
model customers = { from 'customers.parquet' }
```

```text
jdbc:wvlet:/path/to/data?init=setup.wv
```

The models show up as views, with their columns and types. Tools query them by name: `select * from orders`. If `init` fails, the connection fails with the error and its line.

## Use a profile

Add `profile=<name>` to reach the [connectors](../connectors/index.md) of a profile in `~/.wvlet/profiles.json` (or in the folder that the `WVLET_HOME` environment variable names) next to the folder's files:

```text
jdbc:wvlet:/path/to/data?profile=dev
```

- Name a connector's table as `<connector>.<table>`: `select balance from app.accounts where id = 42`.
- An [OLTP connector](../connectors/oltp.md) reads and writes its tables in transactions. To write, use Wvlet statements such as `append to app.accounts on id { … }` and `update`. A `transaction { … }` block commits as one transaction.
- The in-process engine stays the default engine. Connections of one application share an OLTP store that has a `path`. Each connection has its own store when there is no `path`.
- Tools start in different folders, so give `schema` and `path` of an OLTP connector as absolute paths.
- With a profile, `stream_results=true` has no effect: the first row arrives after the whole result is ready.
- The connection fails if the profile isn't found.
- Both the single jar and the Maven artifact `wvlet-jdbc` include the OLTP connector. *Not released yet: newer than 2026.12.3 (in the Maven artifact).*

## Connect to a server

To query a [Wvlet server](../usage/remote-server.md) instead of an engine in the tool's process, use `jdbc:wvlet://host[:port]`.

- Put the server's token or API key in the `token` property, or in the password field of tools that ask for a user and a password. The user name is ignored: the server identifies you by the token.
- `profile=<name>` runs queries with one of the server's profiles. Only server admins may pick a profile.
- The driver connects with HTTPS on port 443, or with HTTP on port 9090 to a server on the same machine. `ssl=true` and `ssl=false` choose one yourself. Without HTTPS, the token crosses the network in clear text.
- A connection is one session on the server, so `model` definitions and saved tables stay available to later statements on the same connection.
- Rows come from the server in Arrow batches, several at a time, as the `ResultSet` is read. Nothing is written to the tool's disk.
- `init`, `stream_results`, `history`, and user-defined functions are for the in-process engine only. To define models for a server, put them in the server's folder.
- File paths in queries resolve on the server, against the folder it was started in.

```text
jdbc:wvlet://wvlet.example.com?token=<api key>
```

## Queries

- SQL and Wvlet both work. Each statement text runs in the language whose parser accepts it, so `select o_orderstatus, count(*) from orders group by 1` and `from orders group by o_orderstatus agg _.count` give the same rows.
- A text that both parsers accept, such as `select 1`, runs as Wvlet. The only exception is SQL that Wvlet would read as more than one statement, like lowercase `select a from t where …`, which runs as SQL.
- Set `language=sql` or `language=wvlet` to use one language only.
- A connection is one session, like a REPL. A `model` defined in one statement can be used by later statements on the same connection. Tables saved with `save to` or `create table` stay in memory until the connection closes. To share data between connections or with later runs, write files or use a [database](../usage/databases.md).
- `PreparedStatement` parameters (`?`) work with strings, numbers, booleans, dates, and timestamps.
- Results are read-only, and you can only move forward through them.
- A result of any size can be read. Up to 64 MB of a result is kept in memory, and the rest is written to a temporary file that only your user can read, in the system temp folder (`java.io.tmpdir`). The file is deleted when you close the `ResultSet`, its `Statement`, or the `Connection`, and at JVM exit. With `Statement.setMaxRows(n)`, the query keeps only `n` rows and writes nothing to disk.
- Add `stream_results=true` to the URL or connection properties to stream results: `executeQuery` returns as soon as the first rows are ready, and `ResultSet.next()` reads the rest from the running query, writing nothing to disk. The first rows arrive early only when no aggregation or sort sits above the read, such as a filtered full-table read. An error can then come from `ResultSet.next()`, after some rows. While the result is open, running another statement on the same connection first finishes the query and keeps its remaining rows as without streaming. Closing or cancelling the statement stops the query.
- Every statement commits on its own. `setAutoCommit(false)` has no effect; a Wvlet `transaction { … }` block on [OLTP tables](#use-a-profile) is one statement.
- Stop a running query with your tool's cancel button or `Statement.cancel()`, or set a limit with `Statement.setQueryTimeout(seconds)`. The limit covers the time until `execute` returns, not the reading of rows afterwards. The query fails with SQLSTATE `57014`, and the connection stays usable. Statements that already finished keep their effects, such as saved tables.

## Query history

*Not released yet: newer than 2026.12.3.*

Queries are recorded in `~/.wvlet/history` on your computer, with their duration, status, and error, but without the values of parameters. [Query history](query-history.md) shows how to read, delete, and turn it off. To turn it off for one connection, add `history=false` to the URL. A server keeps its own history.

## Spark

Read a table or a query into a DataFrame through Spark's JDBC source:

```scala
val df = spark.read
  .format("jdbc")
  .option("driver", "wvlet.lang.jdbc.WvletDriver")
  .option("url", "jdbc:wvlet:/path/to/data?init=setup.wv")
  .option("dbtable", "orders")
  .load()
```

Add the jar to the Spark classpath, for example with `--jars wvlet-jdbc-<version>-all.jar`.

A whole table can be read: rows past 64 MB of a result wait in a temporary file until Spark reads them. Each read runs the query to the end before the first row arrives, unless the URL sets `stream_results=true`, which passes rows to Spark as the query produces them. Filter or aggregate in the query (`option("query", ...)`) when you need only part of a large table.

## Java

```java
import java.sql.*;

try (Connection conn = DriverManager.getConnection("jdbc:wvlet:data?init=setup.wv");
     Statement stmt = conn.createStatement();
     ResultSet rs = stmt.executeQuery("select o_orderstatus, count(*) as n from orders group by 1")) {
  while (rs.next()) {
    System.out.println(rs.getString(1) + " " + rs.getLong("n"));
  }
}
```

Register your own Java code as a function on a connection, and its statements call it like a built-in function. Reach the driver's connection with `unwrap`; the function is built as for [Java / Scala](jvm.md#user-defined-functions):

```java
conn.unwrap(WvletConnection.class)
    .registerFunction(
        UserFunction.define("shout")
            .param("s", "string")
            .scalar("string", (String s) -> s == null ? null : s.toUpperCase() + "!"));
try (Statement stmt = conn.createStatement();
     ResultSet rs = stmt.executeQuery("select shout('hello') as s")) {
  // ...
}
```

`unregisterFunction(name)` removes a function; functions of one connection aren't visible to another.

With Maven or sbt, depend on `org.wvlet.lang:wvlet-jdbc_3` from `https://repo.wvlet.org/maven2` instead of the single jar. To call the engine from Scala or Java without JDBC, see [Java / Scala](jvm.md).

## Types

| Wvlet type | JDBC type | `getObject` returns |
| --- | --- | --- |
| `int`, `long` | `INTEGER`, `BIGINT` | `Integer`, `Long` |
| `double`, `float` | `DOUBLE`, `REAL` | `Double`, `Float` |
| `decimal[p,s]` | `DECIMAL(p,s)` | `BigDecimal` |
| `string` | `VARCHAR` | `String` |
| `boolean` | `BOOLEAN` | `Boolean` |
| `date`, `timestamp` | `DATE`, `TIMESTAMP` | `java.sql.Date`, `java.sql.Timestamp` |
| `array[...]`, `map[...]` | `ARRAY`, `JAVA_OBJECT` | `java.util.List`, `java.util.Map` |

- `getInt`, `getLong`, and the other integer getters drop a fraction, and fail with SQLState `22003` for a value out of their range.
- A `timestamp` has no time zone. `getTimestamp` and `setTimestamp` take it as a local time of the JVM's zone, or of the `Calendar` that you give. `getObject(i, LocalDateTime.class)` returns it as it is.

## Limits

- The driver reports no catalogs and no schemas. Tables and models are named by their bare names.
- Primary keys, indexes, and procedures are reported as empty.
