---
sidebar_label: Java and Scala
---

# Java / Scala (embedded engine)

Run Wvlet queries inside a JVM application on Wvlet's own columnar [engine](../engines/wvlet-engine.md), the way you would embed DuckDB or SQLite. The engine runs in-process, with no server and no other database. Query files, keep tables in a database folder, and read typed rows.

## Installation

Add `wvlet-runner` from the Wvlet Maven repository. It needs JDK 24 or later; the engine runs in your process, so there is nothing else to install. The [releases](https://github.com/wvlet/wvlet/releases) list the versions.

With sbt (Scala 3):

```scala
resolvers += "wvlet" at "https://repo.wvlet.org/maven2"
libraryDependencies += "org.wvlet.lang" %% "wvlet-runner" % "<version>"
```

With Gradle:

```kotlin
repositories {
    mavenCentral()
    maven("https://repo.wvlet.org/maven2")
}
dependencies {
    implementation("org.wvlet.lang:wvlet-runner_3:<version>")
}
```

With Maven:

```xml
<repositories>
  <repository>
    <id>wvlet</id>
    <url>https://repo.wvlet.org/maven2</url>
  </repository>
</repositories>
<dependencies>
  <dependency>
    <groupId>org.wvlet.lang</groupId>
    <artifactId>wvlet-runner_3</artifactId>
    <version>VERSION</version>
  </dependency>
</dependencies>
```

## Scala

*Not released yet: newer than 2026.12.3 (`WvletEmbedConfig`, `WvletQueryOptions`, parameters, and getters such as `getLong`).*

Open a database, save a table, and query it with a parameter:

```scala
import wvlet.lang.embedded.{WvletEmbed, WvletEmbedConfig}
import scala.util.Using

Using.resource(WvletEmbed.open(WvletEmbedConfig().withDatabase("data/mydb"))) { engine =>
  engine.query("from [[1, 'apple', 1.5], [2, 'pear', 2.25]] as t(id, name, price) save to items")
  val result = engine.query("from items where price > ?", Seq(2))
  for row <- result.rows do
    println(s"${row.getLong("id")} ${row.getString("name")} ${row.getBigDecimal("price")}")
}
```

## Java

*Not released yet: newer than 2026.12.3 (`WvletEmbedConfig`, `WvletQueryOptions`, parameters, and getters such as `getLong`).*

The same program in Java, where parameters are a `java.util.List`:

```java
import java.util.List;
import wvlet.lang.embedded.*;

var config = WvletEmbedConfig.defaults().withDatabase("data/mydb");
try (WvletEmbed engine = WvletEmbed.open(config)) {
  engine.query("from [[1, 'apple', 1.5], [2, 'pear', 2.25]] as t(id, name, price) save to items");
  WvletEmbedResult result = engine.query("from items where price > ?", List.of(2));
  for (WvletEmbedRow row : result.rowList()) {
    System.out.println(row.getLong("id") + " " + row.getString("name") + " " + row.getBigDecimal("price"));
  }
}
```

Set the other options with `WvletQueryOptions.defaults().withParams(...).withLanguage(QueryLanguage.Sql)`. `List.of` rejects `null`, so pass a list with a NULL as `Arrays.asList("a", null)`.

## Read rows

*Not released yet: newer than 2026.12.3.*

A row has a getter per type, by column name:

| Getter | Columns | Returns |
| --- | --- | --- |
| `getInt`, `getLong` | integers, and decimals that are whole numbers | `Int`, `Long` |
| `getDouble` | floating-point numbers, integers, decimals | the nearest `Double` |
| `getBigDecimal` | decimals, integers | `java.math.BigDecimal` |
| `getBoolean` | `boolean` | `Boolean` |
| `getString` | any but arrays and maps | `String` |
| `getDate` | `date` | `java.time.LocalDate` |
| `getTimestamp` | timestamps; those of the Wvlet engine with a time zone are in UTC | `java.time.LocalDateTime` |
| `get` | any | the value as [described below](#queries-and-results) |

- A getter fails when the column has another type or the value doesn't fit, such as `getInt` of 3 billion, instead of changing it. An unknown name fails with the names of the columns.
- `getString`, `getBigDecimal`, `getDate`, and `getTimestamp` return `null` for NULL. The getters of numbers and booleans fail, so check `isNull("name")` first.
- A row is also an indexed sequence: `row(0)` in Scala, and `row.get(0)` in Java.
- The rows of a cursor (`openQuery`) have the same getters.

## Data and definitions

Manage data with Wvlet statements; the API only opens, queries, and closes an engine.

- A query reads files directly: `from 'data/orders.parquet'`. See [File formats and options](../engines/wvlet-engine-tables-reference.md#file-formats-and-options) for the formats. Parquet files are typed when a query compiles, so an unknown column fails before anything runs.
- An engine is one session, like a REPL. A definition such as `model orders = { from 'orders.parquet' }` stays visible to later `query` calls, and so do `type`, `val`, and `def`. A later definition of the same name replaces the earlier one, and a call that fails keeps none of its definitions.
- `save to <table>`, `create table`, and `import database` keep data in the engine for later queries, and `use <db>` sets its current database; `tableNames` lists the saved tables.
- Engines don't share definitions. Open another engine for a separate session.

## Open a database

*Not released yet: newer than 2026.12.3.*

The `database` option keeps tables on disk, in an [L-Store database](../engines/wvlet-engine-lstore.md). The folder is created if it is missing, and other processes can open it too. A relative path resolves against `baseDir`, as file paths in queries do: `WvletEmbedConfig().withBaseDir("data").withDatabase("mydb")`.

Without `database`, saved tables live in memory until the engine closes. The path can also be an `s3://`, `gs://`, or `az://` URI.

## Query parameters

*Not released yet: newer than 2026.12.3.*

Write `?` for each value in a query, and pass the values in order: `query(text, Seq("pear", 3))`, or `WvletQueryOptions().withParams(...)` with other options.

- Values are bound as typed values, so quotes in a string need no escaping, and a value can't change the query.
- A `null` works as `null` in the text does: in Wvlet, `where name = ?` finds the rows without a name.
- A value is a string, a number, a boolean, `null`, or a date or time of `java.time` or `java.sql`.
- A `?` in a string, a quoted name, or a comment is not a parameter.

## Query history

*Not released yet: newer than 2026.12.3.*

Queries are recorded in `~/.wvlet/history` on your computer, with their duration, status, and error, but without the values of parameters. [Query history](query-history.md) shows how to read, delete, and turn it off. To turn it off for one engine, use `WvletEmbedConfig().withHistory(false)`. `withClient("myapp")` names your program in the history.

## Connectors

`WvletEmbed.open(baseDir, profile)` also reaches the connectors of a profile ([connectors](../connectors/index.md)), as `<connector>.<table>` and with `use <connector>`. The in-process engine stays the default engine. Build the profile in code, or load one from `~/.wvlet/profiles.json` with `Profile.getProfile("name")`.

```scala
val app = ConnectorConfig(name = "app", `type` = "oltp", properties = Map("schema" -> "schema.sql"))
Using.resource(WvletEmbed.open("data", Profile("app", Seq(app)))) { engine =>
  engine.query("append to app.accounts on id { from [[1, 'a', 100]] as t(id, name, balance) }")
  engine.query("from app.accounts where id = 1 select balance")
}
```

- An [OLTP connector](../connectors/oltp.md) (`type: oltp`) reads and writes its tables in transactions, as the CLI does. It is in a module of its own: add `wvlet-oltp` to your dependencies, with the same version as `wvlet-runner`. *Not released yet: newer than 2026.12.3 (`wvlet-oltp`).* Statements that differ only in literal values, such as point reads by key, reuse one compiled plan.
- Engines in one process share an OLTP store that has a `path`, if they give it the same tables and isolation.
- With a profile, `openQuery(stream = true)` returns after the whole result is ready instead of streaming it.

## Queries and results

- `query(text)` runs every statement in order (`save to`, `create table`, and `test` assertions included) and returns the rows of the last query. Text with no query, such as a lone `save to`, returns an empty result.
- `openQuery(text)` runs the text the same way and returns the rows of the last query as a `WvletEmbedCursor`, which you read forward once. Up to 64 MB of a result is kept in memory, and the rest is written to a temporary file, readable only by your user, in the system temp folder. Close the cursor, for example with `Using` or try-with-resources, to delete the file; closing the engine closes its cursors too. `openQuery(text, language, maxRows = n)` keeps only `n` rows. With `stream = true`, `openQuery` returns once the first rows are ready, and the cursor reads the rest from the running query; running another query on the engine first moves the remaining rows to memory and the temporary file. Use `openQuery` for results too large for the heap, and `query` when you want every row in memory.
- `query(text, QueryLanguage.Sql)` runs SQL text instead. SQL sees the models, saved tables, and other definitions of earlier calls, but keeps no definitions of its own. `QueryLanguage.Auto` runs SQL and Wvlet text alike: text that only one parser accepts runs in that language, and text both accept, such as `select 1`, runs as Wvlet unless Wvlet would read it as more statements (lowercase `select a from t` is one SQL query).
- `information_schema.tables` lists saved tables (`BASE TABLE`) and models (`VIEW`) in schema `main` of catalog `memory`, and `information_schema.columns` lists their columns with Wvlet type names. `memory.main.<table>` names a saved table.
- A syntax error, an unknown column, a failed statement, or a failed `test` throws `WvletLangException`, with a status code (`e.statusCode`) and the source location.
- Each column has a name and a Wvlet type name (`int`, `long`, `double`, `string`, `decimal[15,2]`, `date`, ...).
- Values are `Long` for integers, `Double`, `Boolean`, and `String`. Decimals, dates, and timestamps are strings, so no precision is lost. Arrays are `Seq`s, maps are `Map`s, and NULL is `null`.
- `toJson` returns `{"columns":[{"name":...,"type":...}],"rows":[[...],...]}` with the same values.
- `queryArrow(text) { (stream, rowCount) => ... }` passes the rows as Apache Arrow instead: each call gets the bytes of a complete [Arrow IPC stream](https://arrow.apache.org/docs/format/Columnar.html#ipc-streaming-format), about 16 MB at a time.
- One engine runs one query at a time. Open an engine per thread to run queries in parallel. `cancel()` from another thread stops the running query, which then fails with `QUERY_CANCELLED`; the engine stays usable. `close()` cancels a running query and releases the engine; later calls fail.

## User-defined functions

Register your own Scala or Java code as a function that queries call. The function runs in your process, on the engine's threads.

- A scalar function returns one value per row and is called like a built-in function: `from reviews select text, sentiment(text)`.
- A table function returns any number of rows for each input row and is applied with `apply`: `from docs | apply tokens(text)` keeps each input row's columns and adds the function's columns, once per row the function returns.
- Parameters, results, and columns take the types `boolean`, `int`, `long`, `double`, `string`, `date`, and `timestamp`. A function can't take the name of a built-in function. Registering a function of the same name again replaces it, and `unregisterFunction(name)` removes it.
- The engine calls a function once per batch of rows, possibly from several threads at once, so the function must be thread-safe. `scalarRows` and `tableRows` call your code once per row; `scalar` and `table` hand it the batch's column vectors.
- If the function throws, or returns a value of another type, the query fails with `UDF_ERROR`, naming the function and the error's message.
- Calls run only on the embedded engine. The engine never evaluates a call ahead of time, even with constant arguments, and keeps a filter over a call where you wrote it. Declare `deterministic = true` when the same arguments always give the same result, so that identical calls in one query may run once.
- A Wvlet server runs no user-defined functions.

```scala
import wvlet.lang.embedded.WvletEmbed
import wvlet.lang.engine.udf.UserFunction

val engine = WvletEmbed.open()
engine.registerFunction(
  UserFunction.scalarRows("plus_one", Seq("x" -> "long"), "long", deterministic = true) { args =>
    args(0) match
      case null    => null
      case x: Long => x + 1
  }
)
engine.registerFunction(
  UserFunction.tableRows("tokens", Seq("text" -> "string"), Seq("token" -> "string", "pos" -> "int")) {
    args =>
      Option(args(0).asInstanceOf[String]).toSeq
        .flatMap(_.split(" ").zipWithIndex.map((t, i) => IndexedSeq(t, i)))
  }
)
engine.query("from [[1, 'a b']] as t(id, text) apply tokens(text) select plus_one(id), token, pos")
```

In Java, declare the function with `UserFunction.define` and pass a lambda typed by the parameters. Arguments arrive as `Boolean`, `Integer` (int), `Long` (long), `Double`, `String`, `java.time.LocalDate` (date), and `java.time.LocalDateTime` (timestamp), `null` for NULL; a lambda whose arity differs from the parameters is rejected:

```java
engine.registerFunction(
    UserFunction.define("plus_one")
        .param("x", "long")
        .deterministic()
        .scalar("long", (Long x) -> x == null ? null : x + 1));
engine.registerFunction(
    UserFunction.define("add_days")
        .params("d: date, n: int")
        .scalar("date", (LocalDate d, Integer n) -> d.plusDays(n)));
engine.registerFunction(
    UserFunction.define("tokens")
        .params("text: string")
        .table("token: string, pos: int", (String text) -> List.<Object[]>of(new Object[] {text, 0})));
```

`scalarBatch` and `tableBatch` take a lambda over the batch's column vectors instead.
