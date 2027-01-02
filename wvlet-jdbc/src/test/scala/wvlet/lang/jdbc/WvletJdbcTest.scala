/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package wvlet.lang.jdbc

import wvlet.lang.catalog.Profile
import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.nio.file.Path
import java.sql.Connection
import java.sql.DriverManager
import java.sql.ResultSet
import java.sql.SQLException
import java.sql.Statement
import java.sql.Types
import java.util.Calendar
import java.util.Properties
import java.util.TimeZone
import java.util.concurrent.CompletableFuture
import java.util.concurrent.ExecutionException
import java.util.concurrent.TimeUnit
import scala.collection.mutable
import scala.jdk.CollectionConverters.*
import scala.util.Using

/** The embedded JDBC driver through plain java.sql calls, as tools and Spark make them */
class WvletJdbcTest extends UniTest:
  // DriverManager scans the classpath for drivers once per JVM, and sbt shares the test JVM
  // across modules, so register the driver the way tools do: by loading its class
  Class.forName("wvlet.lang.jdbc.WvletDriver")

  private val data = Path.of("spec/tpch/data").toAbsolutePath.toString

  // A folder with the TPC-H files and an init script defining models over them
  private lazy val project: Path =
    val dir = Files.createTempDirectory("wvlet-jdbc")
    Seq("nation", "region").foreach(t =>
      Files.copy(Path.of(data, s"${t}.parquet"), dir.resolve(s"${t}.parquet"))
    )
    Files.writeString(
      dir.resolve("setup.wv"),
      """model nation = { from 'nation.parquet' }
        |model region = { from 'region.parquet' }
        |from 'nation.parquet' select n_nationkey, n_name save to nation_table
        |""".stripMargin
    )
    dir

  private def withConnection[A](props: (String, String)*)(body: Connection => A): A =
    val p = Properties()
    props.foreach((k, v) => p.setProperty(k, v))
    Using.resource(DriverManager.getConnection(s"jdbc:wvlet:${project}", p))(body)

  private def rows(rs: ResultSet): Seq[Seq[Any]] =
    val n   = rs.getMetaData.getColumnCount
    val out = mutable.ArrayBuffer.empty[Seq[Any]]
    while rs.next() do
      out += (1 to n).map(i => rs.getObject(i))
    rs.close()
    out.toSeq

  test("should open a connection through DriverManager") {
    withConnection() { c =>
      c.isClosed shouldBe false
      c.getMetaData.getDatabaseProductName shouldBe "Wvlet"
      c.getMetaData.getDriverName shouldBe "Wvlet JDBC Driver"
    }
  }

  test("should run SQL and read typed values") {
    withConnection("init" -> "setup.wv") { c =>
      val rs = c
        .createStatement()
        .executeQuery("""select n_nationkey, n_name, cast(n_nationkey as decimal(10,2)) as d,
            |  date '2024-01-02' as dt, timestamp '2024-01-02 03:04:05' as ts,
            |  n_nationkey > 0 as positive
            |from nation where n_nationkey = 1""".stripMargin)
      val md = rs.getMetaData
      md.getColumnCount shouldBe 6
      md.getColumnType(1) shouldBe Types.INTEGER
      md.getColumnType(2) shouldBe Types.VARCHAR
      md.getColumnType(3) shouldBe Types.DECIMAL
      md.getPrecision(3) shouldBe 10
      md.getScale(3) shouldBe 2
      md.getColumnType(4) shouldBe Types.DATE
      md.getColumnType(5) shouldBe Types.TIMESTAMP
      md.getColumnType(6) shouldBe Types.BOOLEAN
      rs.next() shouldBe true
      rs.getInt("n_nationkey") shouldBe 1
      rs.getObject(1) shouldBe java.lang.Integer.valueOf(1)
      rs.getString(2) shouldBe "ARGENTINA"
      rs.getBigDecimal(3) shouldBe java.math.BigDecimal("1.00")
      rs.getDate(4) shouldBe java.sql.Date.valueOf("2024-01-02")
      rs.getTimestamp(5) shouldBe java.sql.Timestamp.valueOf("2024-01-02 03:04:05")
      rs.getObject(4, classOf[java.time.LocalDate]) shouldBe java.time.LocalDate.of(2024, 1, 2)
      rs.getBoolean(6) shouldBe true
      rs.next() shouldBe false
    }
  }

  test("should fail for a number out of the range of the getter") {
    withConnection() { c =>
      val rs = c
        .createStatement()
        .executeQuery("""select 3000000000 as l, cast('9223372036854775808' as decimal(38, 0)) as d,
            |  1e300 as f, -2147483648 as i, 127.9 as b, null as n""".stripMargin)
      rs.next() shouldBe true
      def refused(body: => Any): Unit = intercept[SQLException](body).getSQLState shouldBe "22003"
      refused(rs.getInt(1))
      refused(rs.getObject(1, classOf[Integer]))
      refused(rs.getLong(2))
      refused(rs.getLong(3))
      refused(rs.getShort(4))
      rs.getLong(1) shouldBe 3000000000L
      rs.getInt(4) shouldBe Int.MinValue
      rs.getByte(5) shouldBe 127.toByte
      rs.getInt(6) shouldBe 0
      rs.wasNull() shouldBe true
      refused(Values.toInt(java.lang.Double.NaN))
      refused(Values.toLong("1e1000000000"))
      Values.toBoolean(java.lang.Double.valueOf(1e300)) shouldBe true
    }
  }

  // Two zones, since one of them may be the JVM's. Its default isn't set here, as other tests of the
  // same JVM read it
  Seq("UTC", "America/Los_Angeles").foreach { zone =>
    test(s"should read and bind times in the zone of a calendar of ${zone}") {
      val cal     = Calendar.getInstance(TimeZone.getTimeZone(zone))
      val local   = java.time.LocalDateTime.parse("2024-07-10T02:30:00.123456")
      val instant = local.atZone(cal.getTimeZone.toZoneId).toInstant
      val day     = local.toLocalDate.atStartOfDay(cal.getTimeZone.toZoneId).toInstant.toEpochMilli
      withConnection() { c =>
        val ps = c.prepareStatement(
          "select timestamp '2024-07-10 02:30:00.123456' as t, date '2024-07-10' as d, " +
            "cast(? as varchar) as a, cast(? as varchar) as b, cast(? as varchar) as c"
        )
        ps.setTimestamp(1, java.sql.Timestamp.from(instant), cal)
        ps.setDate(2, java.sql.Date(day), cal)
        ps.setTime(3, java.sql.Time(instant.toEpochMilli), cal)
        val rs = ps.executeQuery()
        rs.next() shouldBe true
        rs.getTimestamp(1, cal).toInstant shouldBe instant
        rs.getTimestamp("t", cal).toInstant shouldBe instant
        rs.getTimestamp(1, null) shouldBe rs.getTimestamp(1)
        rs.getObject(1, classOf[java.time.LocalDateTime]) shouldBe local
        rs.getDate(2, cal).getTime shouldBe day
        rs.getString(3) shouldBe "2024-07-10 02:30:00.123456"
        rs.getString(4) shouldBe "2024-07-10"
        rs.getString(5) shouldBe "02:30:00"
      }
      // A value with a zone is an instant already
      Values.toTimestamp("2024-07-10 02:30:00+09:00", cal).toInstant shouldBe
        java.time.Instant.parse("2024-07-09T17:30:00Z")
    }
  }

  test("should read a local time that a zone skips") {
    // Los Angeles has no such hour, so a java.sql.Timestamp there moves it
    Values.toLocalDateTime("2024-03-10 02:30:00") shouldBe
      java.time.LocalDateTime.of(2024, 3, 10, 2, 30)
    Values.toLocalDateTime("2024-03-10") shouldBe java.time.LocalDateTime.of(2024, 3, 10, 0, 0)
  }

  test("should read the bytes of a binary value") {
    withConnection() { c =>
      val bytes = (0 to 255).map(_.toByte)
      val hex   = bytes.map(b => f"${b & 0xff}%02x").mkString
      val rs    = c.createStatement().executeQuery(s"select from_hex('${hex}') as b, '\\x41ü' as s")
      rs.next() shouldBe true
      rs.getBytes(1).toSeq shouldBe bytes
      rs.getObject(1, classOf[Array[Byte]]).toSeq shouldBe bytes
      rs.getBytes(2).toSeq shouldBe "\\x41ü".getBytes("UTF-8").toSeq
    }
  }

  test("should run Wvlet text in auto mode, and keep its definitions") {
    withConnection() { c =>
      val s = c.createStatement()
      s.execute("model r = { from 'region.parquet' }") shouldBe false
      rows(s.executeQuery("from r agg _.count as n")) shouldBe Seq(Seq(5L))
      rows(s.executeQuery("SELECT count(*) AS n FROM r")) shouldBe Seq(Seq(5L))
    }
  }

  test("should reject Wvlet text with language=sql") {
    withConnection("language" -> "sql") { c =>
      val e = intercept[SQLException](c.createStatement().executeQuery("from 'region.parquet'"))
      e.getSQLState shouldBe "42000"
    }
  }

  test("should name the tables of other schemas as queries do") {
    withConnection() { c =>
      val s = c.createStatement()
      s.execute("create schema sales")
      s.execute("from [[1]] as t(id) save to orders")
      s.execute("from [[1]] as t(id) save to sales.orders")
      val md    = c.getMetaData
      val names = rows(md.getTables(null, null, "%", null)).map(_(2))
      names shouldBe Seq("orders", "sales.orders")
      rows(md.getColumns(null, null, "%", null)).map(_(2)) shouldBe names
      names.foreach(n => rows(s.executeQuery(s"select * from ${n}")) shouldBe Seq(Seq(1L)))
    }
  }

  test("should list models and saved tables with their columns") {
    withConnection("init" -> "setup.wv") { c =>
      val md     = c.getMetaData
      val tables = rows(md.getTables(null, null, "%", null)).map(r => (r(2), r(3)))
      tables shouldBe Seq(("nation_table", "TABLE"), ("nation", "VIEW"), ("region", "VIEW"))
      rows(md.getTables(null, null, "reg%", Array("VIEW"))).map(_(2)) shouldBe Seq("region")
      rows(md.getTables(null, null, "%", Array("TABLE"))).map(_(2)) shouldBe Seq("nation_table")
      val cols = rows(md.getColumns(null, null, "region", null)).map(r => (r(3), r(4), r(16)))
      cols shouldBe
        Seq(
          ("r_regionkey", Types.INTEGER, 1),
          ("r_name", Types.VARCHAR, 2),
          ("r_comment", Types.VARCHAR, 3)
        )
      rows(md.getColumns(null, null, "NATION_TABLE", "N\\_%")).map(_(3)) shouldBe
        Seq("n_nationkey", "n_name")
      rows(md.getSchemas) shouldBe Seq.empty
      rows(md.getCatalogs) shouldBe Seq.empty
      rows(md.getPrimaryKeys(null, null, "nation")) shouldBe Seq.empty
      rows(md.getTableTypes) shouldBe Seq(Seq("TABLE"), Seq("VIEW"))
      rows(md.getTypeInfo).map(_(0)) shouldContain "BIGINT"
    }
  }

  test("should bind prepared statement parameters") {
    withConnection("init" -> "setup.wv") { c =>
      val ps = c.prepareStatement(
        "select n_name, '?' as q from nation where n_regionkey = ? and n_name <> ? -- ?\norder by n_name"
      )
      ps.getParameterMetaData.getParameterCount shouldBe 2
      ps.setInt(1, 1)
      ps.setString(2, "BRAZIL's")
      rows(ps.executeQuery()).map(_(0)) shouldBe
        Seq("ARGENTINA", "BRAZIL", "CANADA", "PERU", "UNITED STATES")
      ps.setString(2, "CANADA")
      rows(ps.executeQuery()).map(_(0)) shouldBe Seq("ARGENTINA", "BRAZIL", "PERU", "UNITED STATES")
      ps.clearParameters()
      intercept[SQLException](ps.executeQuery()).getSQLState shouldBe "07001"
    }
  }

  test("should answer Spark's JDBC source queries") {
    withConnection("init" -> "setup.wv") { c =>
      // Spark reads the schema with a query that returns no rows, then the rows with its own
      // column list and filters, quoting identifiers with double quotes
      val probe = c
        .prepareStatement(
          "SELECT * FROM (select n_nationkey, n_name from nation) SPARK_GEN_SUBQ_0 WHERE 1=0"
        )
        .executeQuery()
      val md = probe.getMetaData
      (1 to md.getColumnCount).map(i => (md.getColumnName(i), md.getColumnType(i))) shouldBe
        Seq(("n_nationkey", Types.INTEGER), ("n_name", Types.VARCHAR))
      probe.next() shouldBe false
      val s = c.prepareStatement(
        """SELECT "n_nationkey","n_name" FROM nation WHERE ("n_nationkey" IS NOT NULL) AND ("n_nationkey" < 3)"""
      )
      s.setFetchSize(1000)
      rows(s.executeQuery()).map(_(0)) shouldBe Seq(0, 1, 2)
    }
  }

  test("should report errors as SQLExceptions with a SQLSTATE") {
    withConnection() { c =>
      val s = c.createStatement()
      intercept[SQLException](s.executeQuery("select * from no_such_table")).getSQLState shouldBe
        "42S02"
      intercept[SQLException](s.executeQuery("SELECT FROM WHERE")).getSQLState shouldBe "42000"
    }
  }

  test("should fail to connect when the init script fails") {
    val e = intercept[SQLException] {
      DriverManager.getConnection(s"jdbc:wvlet:${project}?init=no_such_file.wv")
    }
    e.getSQLState shouldBe "08001"
    e.getMessage shouldContain "no_such_file.wv"
    val missing = intercept[SQLException](DriverManager.getConnection("jdbc:wvlet:/no/such/folder"))
    missing.getSQLState shouldBe "08001"
    missing.getMessage shouldContain "/no/such/folder"
  }

  test("should apply maxRows and close results") {
    withConnection("init" -> "setup.wv") { c =>
      val s = c.createStatement()
      s.setMaxRows(2)
      rows(s.executeQuery("select n_name from nation")).size shouldBe 2
      s.close()
      s.isClosed shouldBe true
      intercept[SQLException](s.executeQuery("select 1"))
    }
  }

  // Runs for minutes unless cancelled
  private val slow =
    "from tpch.sf1.lineitem as a join tpch.sf1.lineitem as b on a.l_orderkey < b.l_partkey and a.l_comment < b.l_comment agg _.count as c"

  /** Runs [[slow]] on a thread of its own, and returns once the engine works on it */
  private def startSlow(c: Connection, s: Statement): CompletableFuture[Void] =
    // Other suites of this JVM can fill the common pool, and a cancel before the start does nothing
    val call = CompletableFuture.runAsync(
      () => s.executeQuery(slow),
      r => Thread(r, "slow-query").start()
    )
    val connection = c.unwrap(classOf[WvletConnection])
    val deadline   = System.nanoTime() + 30_000_000_000L
    while !connection.isRunning(s) && System.nanoTime() < deadline do
      Thread.sleep(10)
    connection.isRunning(s) shouldBe true
    Thread.sleep(500)
    call

  test("should cancel a running statement from another thread") {
    withConnection() { c =>
      val s    = c.createStatement()
      val call = startSlow(c, s)
      s.cancel()
      val e = intercept[ExecutionException](call.get(60, TimeUnit.SECONDS))
      e.getCause match
        case se: SQLException =>
          se.getSQLState shouldBe "57014"
        case other =>
          fail(s"Expected a SQLException, but got ${other}")
      rows(s.executeQuery("select 1 as x")).map(_.map(_.toString)) shouldBe Seq(Seq("1"))
    }
  }

  test("should stop a query that runs past its timeout") {
    withConnection() { c =>
      val s = c.createStatement()
      s.setQueryTimeout(1)
      val e = intercept[java.sql.SQLTimeoutException](s.executeQuery(slow))
      e.getSQLState shouldBe "57014"
      rows(s.executeQuery("select 1 as x")).map(_.map(_.toString)) shouldBe Seq(Seq("1"))
    }
  }

  test("should not cancel another statement's query") {
    withConnection() { c =>
      val idle = c.createStatement()
      val s    = c.createStatement()
      val call = startSlow(c, s)
      idle.cancel()
      Thread.sleep(500)
      call.isDone shouldBe false
      s.cancel()
      intercept[ExecutionException](call.get(60, TimeUnit.SECONDS))
    }
  }

  test("should find ? parameters outside strings, identifiers, and comments") {
    import wvlet.lang.embedded.QueryLanguage.Auto
    SqlParameters.count("select '?', \"?\", ? -- ?\n /* ? */ from t where a = ?", Auto) shouldBe 2
    def bind(sql: String, values: Any*): String =
      SqlParameters.bind(sql, values.zipWithIndex.map((v, i) => i + 1 -> v).toMap, Auto).text
    bind("select ?, ?", "it's", null) shouldBe "select 'it''s', null"
    bind("select ?", java.sql.Date.valueOf("2024-01-02")) shouldBe
      "select cast('2024-01-02' as date)"
    bind("select ?", java.sql.Timestamp.valueOf("2024-01-02 03:04:05.5")) shouldBe
      "select cast('2024-01-02 03:04:05.5' as timestamp)"
    bind("select 10-?", java.lang.Integer.valueOf(-5)) shouldBe "select 10-(-5)"
    intercept[SQLException](bind("select ?", java.lang.Double.NaN)).getSQLState shouldBe "22023"
    intercept[SQLException](bind("select ?")).getSQLState shouldBe "07001"
  }

  test("should run a prepared statement in the language its parameters were found in") {
    val c = DriverManager.getConnection("jdbc:wvlet:")
    try
      // To Wvlet, the whole text is a doc comment
      val ps    = c.prepareStatement("--- a\nSELECT ? AS x FROM (VALUES (1)) AS t(a)\n--- b\n")
      val value = "x\n---\nselect 2"
      ps.setString(1, value)
      val rs = ps.executeQuery()
      rs.next() shouldBe true
      rs.getString(1) shouldBe value
      ps.close()
    finally
      c.close()
  }

  test("should match JDBC name patterns") {
    WvletDatabaseMetaData.matches(null, "x") shouldBe true
    WvletDatabaseMetaData.matches("%", "nation") shouldBe true
    WvletDatabaseMetaData.matches("nat_on", "nation") shouldBe true
    WvletDatabaseMetaData.matches("n\\_a", "n_a") shouldBe true
    WvletDatabaseMetaData.matches("n\\_a", "nxa") shouldBe false
    WvletDatabaseMetaData.matches("NATION", "nation") shouldBe true
  }

  test("should parse URLs") {
    WvletDriverImpl.parseUrl("jdbc:wvlet:") shouldBe ("", Map.empty)
    WvletDriverImpl.parseUrl("jdbc:wvlet:data?init=a%20b.wv&language=sql") shouldBe
      ("data", Map("init" -> "a b.wv", "language" -> "sql"))
    WvletDriver().acceptsURL("jdbc:duckdb:") shouldBe false
  }

  private def withSpillingConnection[A](body: (Connection, Path) => A): A =
    val dir = Files.createTempDirectory("wvlet-jdbc-spill")
    withConnection("language" -> "sql") { c =>
      c.unwrap(classOf[WvletConnection]).backend.embedded.get.setResultSpill(1L, Some(dir.toString))
      body(c, dir)
    }

  private def spillFolders(dir: Path): Seq[Path] =
    Using.resource(Files.list(dir))(
      _.iterator().asScala.filter(_.getFileName.toString.startsWith("wvlet-spill-")).toList
    )

  private val lineitemQuery =
    s"select l_orderkey, l_comment from '${data}/lineitem.parquet' order by l_orderkey, l_linenumber"

  test("should read a result larger than the memory budget from disk") {
    withSpillingConnection { (c, dir) =>
      val st = c.createStatement()
      val rs = st.executeQuery(lineitemQuery)
      spillFolders(dir).size shouldBe 1
      rs.isBeforeFirst shouldBe true
      var n    = 0
      var last = 0L
      while rs.next() do
        n += 1
        rs.getRow shouldBe n
        val k = rs.getLong(1)
        (k >= last) shouldBe true
        last = k
      n shouldBe 60175
      rs.isAfterLast shouldBe true
      rs.close()
      spillFolders(dir) shouldBe Nil
      st.close()
    }
  }

  test("should delete a spilled result when its statement runs again or closes") {
    withSpillingConnection { (c, dir) =>
      val st = c.createStatement()
      st.executeQuery(lineitemQuery).next() shouldBe true
      st.executeQuery(lineitemQuery).next() shouldBe true
      spillFolders(dir).size shouldBe 1
      st.close()
      spillFolders(dir) shouldBe Nil
    }
  }

  test("should fail to read a spilled result after its connection closed") {
    val dir = Files.createTempDirectory("wvlet-jdbc-spill")
    val c   = DriverManager.getConnection(s"jdbc:wvlet:${project}?language=sql")
    c.unwrap(classOf[WvletConnection]).backend.embedded.get.setResultSpill(1L, Some(dir.toString))
    val rs = c.createStatement().executeQuery(lineitemQuery)
    rs.next() shouldBe true
    c.close()
    spillFolders(dir) shouldBe Nil
    val e = intercept[SQLException] {
      rs.next()
    }
    e.getSQLState shouldBe "24000"
  }

  test("should keep only maxRows rows without writing to disk") {
    withSpillingConnection { (c, dir) =>
      val st = c.createStatement()
      st.setMaxRows(5)
      val rs = st.executeQuery(lineitemQuery)
      spillFolders(dir) shouldBe Nil
      rows(rs).size shouldBe 5
    }
  }

  test("should run a statement's tests on every row under maxRows") {
    withConnection("language" -> "wvlet") { c =>
      val st = c.createStatement()
      st.setMaxRows(5)
      val rs = st.executeQuery(s"from '${data}/nation.parquet'\ntest _.size should be 25")
      rows(rs).size shouldBe 5
      rs.isClosed shouldBe true
      rs.isBeforeFirst shouldBe false
    }
  }

  private def withStreamingConnection[A](body: (Connection, Path) => A): A =
    val dir = Files.createTempDirectory("wvlet-jdbc-stream")
    withConnection("language" -> "sql", "stream_results" -> "true") { c =>
      c.unwrap(classOf[WvletConnection]).backend.embedded.get.setResultSpill(1L, Some(dir.toString))
      body(c, dir)
    }

  test("should stream a result without writing to disk") {
    withStreamingConnection { (c, dir) =>
      val st = c.createStatement()
      val rs = st.executeQuery(lineitemQuery)
      var n  = 0
      while rs.next() do
        n += 1
      n shouldBe 60175
      spillFolders(dir) shouldBe Nil
      st.close()
    }
  }

  test("should return a streamed result before its query ends") {
    withStreamingConnection { (c, _) =>
      val st = c.createStatement()
      val rs = st.executeQuery(
        s"select a.l_orderkey from '${data}/lineitem.parquet' a join '${data}/lineitem.parquet' b on a.l_orderkey < b.l_orderkey"
      )
      rs.next() shouldBe true
      st.close()
    }
  }

  test("should keep a streamed result readable while other statements run") {
    withStreamingConnection { (c, dir) =>
      val rs = c.createStatement().executeQuery(lineitemQuery)
      rs.next() shouldBe true
      rows(c.createStatement().executeQuery(s"select n_name from '${data}/nation.parquet'"))
        .size shouldBe 25
      Using.resource(c.getMetaData.getTables(null, null, "%", null))(_.next())
      spillFolders(dir).size shouldBe 1
      var n = 1
      while rs.next() do
        n += 1
      n shouldBe 60175
      rs.close()
      spillFolders(dir) shouldBe Nil
    }
  }

  test("should fail a streamed result's next read after its statement is cancelled") {
    withStreamingConnection { (c, _) =>
      val st = c.createStatement()
      val rs = st.executeQuery(lineitemQuery)
      rs.next() shouldBe true
      st.cancel()
      val e = intercept[SQLException](rs.next())
      e.getSQLState shouldBe "57014"
      rows(st.executeQuery("select 1 as x")).map(_.map(_.toString)) shouldBe Seq(Seq("1"))
    }
  }

  test("should reject an invalid stream_results value") {
    intercept[SQLException](withConnection("stream_results" -> "yes")(_ => ()))
  }

  test("should accept history=false and reject other text") {
    withConnection("history" -> "false")(_.createStatement().execute("select 1")) shouldBe true
    intercept[SQLException](withConnection("history" -> "no")(_ => ())).getMessage shouldContain
      "Invalid history"
  }

  test("should call a function registered through the connection") {
    WvletJdbcUdfUsage.shout() shouldBe "HELLO!"
  }

  test("should report invalid function registrations as SQLExceptions") {
    withConnection() { conn =>
      val w = conn.unwrap(classOf[WvletConnection])
      intercept[SQLException] {
        w.registerFunction(
          wvlet.lang.engine.udf.UserFunction.define("bad name").scalar[String]("string", () => "x")
        )
      }
      w.functionNames.isEmpty shouldBe true
    }
  }

  // Profiles as in ~/.wvlet/profiles.json: `mem` has an in-memory OLTP store, `disk` one in a folder
  private lazy val profileDir: Path =
    val dir = Files.createTempDirectory("wvlet-jdbc-profile")
    val ddl =
      "create table accounts (id bigint primary key, name text, balance bigint); " +
        "create index on accounts (name);"
    Files.writeString(
      dir.resolve("profiles.json"),
      s"""{"profiles": [
         |  {"name": "mem", "connectors": [
         |    {"name": "app", "type": "oltp", "properties": {"ddl": "${ddl}"}}]},
         |  {"name": "disk", "connectors": [
         |    {"name": "app", "type": "oltp",
         |     "properties": {"ddl": "${ddl}", "path": "${dir.resolve("store")}"}}]},
         |  {"name": "broken", "connectors": [{"name": "app", "type": "oltp"}]}
         |]}""".stripMargin
    )
    dir

  private def connectProfile(params: String): Connection = WvletDriverImpl(name =>
    Profile.getProfile(name, profileDir.toString)
  ).connect(s"jdbc:wvlet:${project}?${params}", Properties())

  private val addAccounts =
    "append to app.accounts on id { from [[1, 'a', 100], [2, 'b', 200], [3, 'c', 300]] as " +
      "t(id, name, balance) }"

  test("should read and write OLTP tables of the URL's profile") {
    Seq("", "&stream_results=true").foreach { params =>
      Using.resource(connectProfile(s"profile=mem&init=setup.wv${params}")) { c =>
        val st = c.createStatement()
        st.execute(addAccounts)
        st.execute("from app.accounts where id = 2 update balance = balance + 5")
        rows(st.executeQuery("select name, balance from app.accounts where id >= 2 order by id"))
          .shouldBe(Seq(Seq("b", 205L), Seq("c", 300L)))
        // Beside the folder's files and the init file's models
        rows(
          st.executeQuery(
            "select n.n_name, a.balance from nation n join app.accounts a " +
              "on n.n_nationkey = a.id where a.name = 'a'"
          )
        ) shouldBe Seq(Seq("ARGENTINA", 100L))
        val ps = c.prepareStatement("select balance from app.accounts where id = ?")
        Seq(1L -> 100L, 3L -> 300L).foreach { (id, balance) =>
          ps.setLong(1, id)
          rows(ps.executeQuery()) shouldBe Seq(Seq(balance))
        }
      }
    }
  }

  test("should share an OLTP store folder between connections of one process") {
    val a = connectProfile("profile=disk")
    val b = connectProfile("profile=disk")
    val q = "select sum(balance) from app.accounts"
    a.createStatement().execute(addAccounts)
    rows(b.createStatement().executeQuery(q)).map(_.map(_.toString)) shouldBe Seq(Seq("600"))
    a.close()
    b.createStatement().execute("from app.accounts where id = 1 update balance = 1")
    b.close()
    Using.resource(connectProfile("profile=disk")) { c =>
      rows(c.createStatement().executeQuery(q)).map(_.map(_.toString)) shouldBe Seq(Seq("501"))
    }
  }

  test("should connect to a server with HTTPS, except on this machine") {
    def uri(authority: String, props: (String, String)*) = WvletDriverImpl().serverUri(
      authority,
      props.toMap.get
    )
    uri("wvlet.example.com") shouldBe "https://wvlet.example.com:443"
    uri("wvlet.example.com:8443") shouldBe "https://wvlet.example.com:8443"
    uri("wvlet.example.com", "ssl" -> "false") shouldBe "http://wvlet.example.com:9090"
    uri("localhost") shouldBe "http://localhost:9090"
    uri("localhost", "ssl" -> "true") shouldBe "https://localhost:443"
  }

  test("should report a profile that is missing or can't open") {
    val missing = intercept[SQLException](connectProfile("profile=nope"))
    missing.getSQLState shouldBe "08001"
    missing.getMessage shouldContain "No profile 'nope'"
    val badFile = Files.createTempDirectory("wvlet-jdbc-bad-profile")
    Files.writeString(badFile.resolve("profiles.json"), "{ \"profiles\": [")
    val unreadable = intercept[SQLException](
      WvletDriverImpl(Profile.getProfile(_, badFile.toString)).connect(
        s"jdbc:wvlet:${project}?profile=mem",
        Properties()
      )
    )
    unreadable.getSQLState shouldBe "08001"
    val broken = intercept[SQLException] {
      Using.resource(connectProfile("profile=broken"))(
        _.createStatement().executeQuery("select id from app.accounts")
      )
    }
    broken.getMessage shouldContain "needs `schema`"
  }

  test("should close a statement with its result when asked to") {
    Using.resource(DriverManager.getConnection("jdbc:wvlet:")) { c =>
      val s = c.createStatement()
      s.executeQuery("select 1 as x").close()
      s.isClosed shouldBe false
      s.closeOnCompletion()
      s.executeQuery("select 1 as x")
      // Another run replaces the open result, and the statement stays usable
      val rs = s.executeQuery("select 2 as x")
      s.isClosed shouldBe false
      rs.next() shouldBe true
      rs.getInt(1) shouldBe 2
      rs.close()
      s.isClosed shouldBe true

      val noColumns = c.createStatement()
      noColumns.closeOnCompletion()
      noColumns.executeQuery("from [[1]] as t(x) save to closed_with_result").close()
      noColumns.isClosed shouldBe true
    }
  }

end WvletJdbcTest
