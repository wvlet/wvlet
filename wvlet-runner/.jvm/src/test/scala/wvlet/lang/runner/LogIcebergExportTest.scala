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
package wvlet.lang.runner

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.embedded.WvletEmbed
import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.nio.file.Paths
import java.sql.DriverManager
import scala.jdk.CollectionConverters.*
import scala.util.Using
import scala.util.control.NonFatal

/**
  * `call export_iceberg()`: a read-only Iceberg view of an L-Store table that DuckDB's
  * `iceberg_scan` and the engine's Iceberg reader read with the same rows as the L-Store read at
  * the exported version
  */
class LogIcebergExportTest extends UniTest:
  private def newRoot(): String =
    Paths
      .get(s"target/engine-warehouse/${System.nanoTime()}-${scala.util.Random.nextInt(1000000)}")
      .toAbsolutePath
      .toString

  private def withProd[A](body: (WvletEmbed, String) => A): A =
    val e    = WvletEmbed.open(".")
    val root = newRoot()
    try
      e.query(s"create database '${root}' as prod")
      body(e, root)
    finally
      e.close()

  private def call(e: WvletEmbed, q: String): String =
    val rows = e.query(s"${q}\nselect tool, status, content").rows
    rows.size shouldBe 1
    rows.head(1) shouldBe "ok"
    rows.head(2).toString

  private def pathOf(content: String): String =
    wvlet.uni.json.JSON.parse(content) match
      case wvlet.uni.json.JSON.JSONObject(fields) =>
        fields
          .collectFirst { case ("path", wvlet.uni.json.JSON.JSONString(p)) =>
            p
          }
          .getOrElse(fail(s"no path in ${content}"))
      case _ =>
        fail(s"not an object: ${content}")

  private def normalize(v: Any): Any =
    v match
      case i: java.lang.Integer =>
        i.longValue
      case d: java.math.BigDecimal =>
        d.doubleValue + 0.0
      case d: java.lang.Double =>
        d + 0.0
      case d: scala.math.BigDecimal =>
        d.toDouble + 0.0
      case other =>
        other

  // Rows as strings in a stable order: engines return different classes for equal values
  private def sorted(rows: Seq[Seq[Any]]): Seq[Seq[String]] = rows
    .map(_.map(v => String.valueOf(normalize(v))))
    .sortBy(_.mkString("|"))

  // The rows DuckDB reads from the export, or None when the iceberg extension can't be loaded
  private def duckdb(path: String, columns: String, where: String = "true"): Option[Seq[Seq[Any]]] =
    Using.resource(DriverManager.getConnection("jdbc:duckdb:")) { conn =>
      Using.resource(conn.createStatement()) { stmt =>
        val loaded =
          try
            stmt.execute("install iceberg")
            stmt.execute("load iceberg")
            true
          catch
            // CI must show it, since another tool then reads no export
            case NonFatal(e) if sys.env.get("CI").forall(_.isEmpty) =>
              warn(s"DuckDB's iceberg extension is not available: ${e.getMessage}")
              false
        Option.when(loaded) {
          val rs = stmt.executeQuery(
            s"select ${columns} from iceberg_scan('${path}') where ${where}"
          )
          val n    = rs.getMetaData.getColumnCount
          val rows = Seq.newBuilder[Seq[Any]]
          while rs.next() do
            rows += (1 to n).map(i => rs.getObject(i))
          rows.result()
        }
      }
    }

  /**
    * Exports `table` (at `version` when given) and checks that DuckDB and the engine read what the
    * L-Store read at that version gives
    */
  private def exportAndCheck(
      e: WvletEmbed,
      root: String,
      table: String,
      columns: String,
      version: Option[Long] = None
  ): String =
    val content = call(
      e,
      s"call prod.export_iceberg('${table}'${version.fold("")(v => s", version: ${v}")})"
    )
    val at       = version.fold("")(v => s" at version ${v}")
    val expected = sorted(e.query(s"from prod.${table}${at} select ${columns}").rows)
    val path     = s"${root}/iceberg/${table}"
    sorted(e.query(s"from '${path}' select ${columns}").rows) shouldBe expected
    duckdb(path, columns).foreach(rows => sorted(rows) shouldBe expected)
    content

  test("export a table that DuckDB and the engine read with the same rows") {
    withProd { (e, root) =>
      e.query(
        """from [[1, 'a', 1.5, true], [2, 'b', -0.0, false], [3, null, null, null]] as t(id, name, score, ok)
          |save to prod.items""".stripMargin
      )
      e.query("from [[4, 'd', 2.5, true]] as t(id, name, score, ok)\nappend to prod.items")
      val content = exportAndCheck(e, root, "items", "id, name, score, ok")
      content shouldContain "\"files\":2"
      content shouldContain "\"rows\":4"
      content shouldContain "\"follow\":true"
      Files.exists(Paths.get(root, "iceberg/items/metadata/version-hint.text")) shouldBe true
      // Filters that DuckDB prunes by the exported bounds keep every matching row
      val path = s"${root}/iceberg/items"
      duckdb(path, "id", "name = 'b'").foreach(sorted(_) shouldBe Seq(Seq("2")))
      duckdb(path, "id", "score <= 0.0").foreach(sorted(_) shouldBe Seq(Seq("2")))
      duckdb(path, "id", "id > 3").foreach(sorted(_) shouldBe Seq(Seq("4")))
      // A table re-saved from itself, as the export's errors advise, exports its new files
      e.query("from prod.items\nsave to prod.items")
      exportAndCheck(e, root, "items", "id, name, score, ok") shouldContain "\"files\":1"
    }
  }

  test("follow deletes, renamed and added columns, and rewrites by field id") {
    withProd { (e, root) =>
      e.query("from [[1, 10, 'x'], [2, 20, 'y']] as t(id, n, note)\nsave to prod.events")
      e.query("reshape prod.events {\n  rename note as memo\n  add rank: int\n}")
      e.query("from [[3, 30, 'z', 7]] as t(id, n, memo, rank)\nappend to prod.events")
      exportAndCheck(e, root, "events", "id, n, memo, rank")
      e.query("from prod.events where memo = 'x'\ndelete")
      exportAndCheck(e, root, "events", "id, n, memo, rank")
      call(e, "call prod.rewrite_files('events', sort_by: 'id', small_bytes: 1000000)")
      exportAndCheck(e, root, "events", "id, n, memo, rank") shouldContain "\"files\":1"
    }
  }

  test("export an older version and keep its files through expiry until it is replaced") {
    withProd { (e, root) =>
      for i <- 1 to 4 do
        e.query(s"from [[${i}]] as t(id)\nsave to prod.daily")
      exportAndCheck(e, root, "daily", "id", version = Some(2)) shouldContain "\"follow\":false"
      call(e, "call prod.set_retention(days: 0, versions: 1)")
      call(e, "call prod.expire()")
      // Version 2 is expired for L-Store reads, but its exported file stays
      intercept[WvletLangException] {
        e.query("from prod.daily at version 2").rows
      }.statusCode shouldBe StatusCode.VERSION_EXPIRED
      val path = s"${root}/iceberg/daily"
      e.query(s"from '${path}'").rows shouldBe Seq(Seq(2L))
      duckdb(path, "id").foreach(sorted(_) shouldBe Seq(Seq("2")))
      // An export of an expired version fails and leaves the current export as it was
      intercept[WvletLangException] {
        call(e, "call prod.export_iceberg('daily', version: 1)")
      }
      sorted(e.query(s"from '${path}'").rows) shouldBe Seq(Seq("2"))
      // Replacing the export releases the old version's file
      exportAndCheck(e, root, "daily", "id")
      call(e, "call prod.expire()")
      e.query(s"from '${path}'").rows shouldBe Seq(Seq(4L))
      call(e, "call prod.drop_iceberg_export('daily')") shouldContain "\"dropped\":true"
      Files.exists(Paths.get(path, "export.json")) shouldBe false
      // The metadata of the replaced and dropped exports is gone, found by name; only the
      // replaced exports' claims are left, for garbage collection
      Using.resource(Files.list(Paths.get(path, "metadata")))(
        _.iterator().asScala.forall(_.getFileName.toString.endsWith("-m0.avro"))
      ) shouldBe true
    }
  }

  test("refresh an export that follows the latest version after each write") {
    withProd { (e, root) =>
      e.query("from [[1]] as t(id)\nsave to prod.logs")
      exportAndCheck(e, root, "logs", "id")
      e.query("from [[2]] as t(id)\nappend to prod.logs")
      val path = s"${root}/iceberg/logs"
      sorted(e.query(s"from '${path}'").rows) shouldBe Seq(Seq("1"), Seq("2"))
      // An export of a given version stays at it
      exportAndCheck(e, root, "logs", "id", version = Some(1))
      e.query("from [[3]] as t(id)\nappend to prod.logs")
      e.query(s"from '${path}'").rows shouldBe Seq(Seq(1L))
    }
  }

  test("keep refreshing a following export in its folder after the table is renamed") {
    withProd { (e, root) =>
      e.query("from [[1]] as t(id)\nsave to prod.raw")
      exportAndCheck(e, root, "raw", "id")
      e.query("use prod\nrename table raw to clean")
      e.query("from [[2]] as t(id)\nappend to prod.clean")
      sorted(e.query(s"from '${root}/iceberg/raw'").rows) shouldBe Seq(Seq("1"), Seq("2"))
    }
  }

  test("refresh a following export after reshape and rename, before any write") {
    withProd { (e, root) =>
      def latest(table: String): Long =
        e.query(s"from prod.system.tables where name = '${table}' select version")
          .rows
          .head
          .head
          .toString
          .toLong
      def exported(): String = String(
        Files.readAllBytes(Paths.get(root, "iceberg/events/export.json")),
        "UTF-8"
      )
      e.query("from [[1, 'x']] as t(id, note)\nsave to prod.events")
      exportAndCheck(e, root, "events", "id, note")
      e.query("reshape prod.events {\n  rename note as memo\n  add rank: int\n}")
      exported() shouldContain s"\"version\":${latest("events")}"
      sorted(e.query(s"from '${root}/iceberg/events' select id, memo, rank").rows) shouldBe
        Seq(Seq("1", "x", "null"))
      e.query("reshape prod.events {\n  cast rank as long\n}")
      exported() shouldContain s"\"version\":${latest("events")}"
      e.query("use prod\nrename table events to clean")
      exported() shouldContain s"\"version\":${latest("clean")}"
      sorted(e.query(s"from '${root}/iceberg/events' select id, memo, rank").rows) shouldBe
        Seq(Seq("1", "x", "null"))
    }
  }

  test("refresh a following export once a transaction block commits") {
    withProd { (e, root) =>
      e.query("from [[1]] as t(id)\nsave to prod.logs")
      exportAndCheck(e, root, "logs", "id")
      e.query("""transaction {
          |  from [[2]] as t(id)
          |  append to prod.logs
          |
          |  from [[3]] as t(id)
          |  append to prod.logs
          |}""".stripMargin)
      val path = s"${root}/iceberg/logs"
      sorted(e.query(s"from '${path}'").rows) shouldBe Seq(Seq("1"), Seq("2"), Seq("3"))
      duckdb(path, "id").foreach(sorted(_) shouldBe Seq(Seq("1"), Seq("2"), Seq("3")))
      // A block whose test fails is discarded and leaves the export as it was
      intercept[WvletLangException](e.query("""transaction {
            |  from [[4]] as t(id)
            |  append to prod.logs
            |
            |  from prod.logs
            |  test _.size should be 4
            |  test _.size should be 0
            |}""".stripMargin)).statusCode shouldBe StatusCode.TEST_FAILED
      e.query("from prod.logs").rows.size shouldBe 3
      sorted(e.query(s"from '${path}'").rows) shouldBe Seq(Seq("1"), Seq("2"), Seq("3"))
    }
  }

  test("export a table of a branch under the branch's folder, apart from main's export") {
    withProd { (e, root) =>
      e.query("from [[1]] as t(id)\nsave to prod.s")
      exportAndCheck(e, root, "s", "id")
      e.query("use prod")
      e.query("create branch exp")
      e.query("use branch exp")
      e.query("from [[2]] as t(id)\nappend to s")
      val content = call(e, "call prod.export_iceberg('s')")
      val path    = pathOf(content)
      path shouldContain s"${root}/branches/exp/"
      sorted(e.query(s"from '${path}'").rows) shouldBe Seq(Seq("1"), Seq("2"))
      duckdb(path, "id").foreach(sorted(_) shouldBe Seq(Seq("1"), Seq("2")))
      // Writes on the branch refresh its export, not main's
      e.query("from [[3]] as t(id)\nappend to s")
      sorted(e.query(s"from '${path}'").rows) shouldBe Seq(Seq("1"), Seq("2"), Seq("3"))
      sorted(e.query(s"from '${root}/iceberg/s'").rows) shouldBe Seq(Seq("1"))
      // Expiry keeps the files of the branch export's version, even after the branch moves on
      e.query("from [[9]] as t(id)\nsave to s")
      call(e, "call prod.drop_iceberg_export('s')") shouldContain "\"dropped\":true"
      call(e, "call prod.export_iceberg('s', version: 3)")
      e.query("from [[10]] as t(id)\nsave to s")
      call(e, "call prod.set_retention(days: 0, versions: 1)")
      call(e, "call prod.expire()")
      sorted(e.query(s"from '${path}'").rows) shouldBe Seq(Seq("1"), Seq("2"), Seq("3"))
      e.query("use branch main")
      sorted(e.query(s"from '${root}/iceberg/s'").rows) shouldBe Seq(Seq("1"))
    }
  }

  private def versionOf(content: String): Long = """"version":(\d+)"""
    .r
    .findFirstMatchIn(content)
    .map(_.group(1).toLong)
    .getOrElse(fail(s"no version in ${content}"))

  test("export a schema's table to <schema>.<table>, apart from main's table of the same name") {
    withProd { (e, root) =>
      e.query("from [[1]] as t(id)\nsave to prod.orders")
      e.query("create schema prod.sales")
      e.query("from [[10]] as t(id)\nsave to prod.sales.orders")
      exportAndCheck(e, root, "orders", "id")
      val content = exportAndCheck(e, root, "sales.orders", "id")
      content shouldContain "\"table\":\"sales.orders\""
      pathOf(content) shouldBe s"${root}/iceberg/sales.orders"
      // A write to the schema's table refreshes its export only
      e.query("from [[20]] as t(id)\nappend to prod.sales.orders")
      sorted(e.query(s"from '${root}/iceberg/sales.orders'").rows) shouldBe
        Seq(Seq("10"), Seq("20"))
      sorted(e.query(s"from '${root}/iceberg/orders'").rows) shouldBe Seq(Seq("1"))

      // Expiry keeps the files of both exports' versions after the tables are replaced
      val main  = versionOf(call(e, "call prod.export_iceberg('orders')"))
      val sales = versionOf(call(e, "call prod.export_iceberg('sales.orders')"))
      call(e, s"call prod.export_iceberg('orders', version: ${main})")
      call(e, s"call prod.export_iceberg('sales.orders', version: ${sales})")
      e.query("from [[2]] as t(id)\nsave to prod.orders")
      e.query("from [[30]] as t(id)\nsave to prod.sales.orders")
      call(e, "call prod.set_retention(days: 0, versions: 1)")
      call(e, "call prod.expire()")
      sorted(e.query(s"from '${root}/iceberg/orders'").rows) shouldBe Seq(Seq("1"))
      sorted(e.query(s"from '${root}/iceberg/sales.orders'").rows) shouldBe
        Seq(Seq("10"), Seq("20"))
      duckdb(s"${root}/iceberg/sales.orders", "id").foreach(
        sorted(_) shouldBe Seq(Seq("10"), Seq("20"))
      )
    }
  }

  test("keep a schema table's export folder after the schema is renamed, and drop it") {
    withProd { (e, root) =>
      e.query("create schema prod.sales")
      e.query("from [[1]] as t(id)\nsave to prod.sales.orders")
      exportAndCheck(e, root, "sales.orders", "id")
      e.query("rename schema prod.sales to crm")
      e.query("from [[2]] as t(id)\nappend to prod.crm.orders")
      val path = s"${root}/iceberg/sales.orders"
      sorted(e.query(s"from '${path}'").rows) shouldBe Seq(Seq("1"), Seq("2"))
      Files.exists(Paths.get(root, "iceberg/crm.orders")) shouldBe false
      // The export is dropped by its folder's name, as after a table rename
      call(e, "call prod.drop_iceberg_export('crm.orders')") shouldContain "\"dropped\":false"
      call(e, "call prod.drop_iceberg_export('sales.orders')") shouldContain "\"dropped\":true"
      Files.exists(Paths.get(path, "export.json")) shouldBe false
      // A write no longer refreshes it
      e.query("from [[3]] as t(id)\nappend to prod.crm.orders")
      Files.exists(Paths.get(path, "export.json")) shouldBe false
    }
  }

end LogIcebergExportTest
