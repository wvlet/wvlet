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
package wvlet.lang.runner.connector.trino

import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.query.QueryProgressMonitor
import wvlet.lang.connector.trino.TrinoConfig
import wvlet.lang.connector.trino.TrinoConnector
import wvlet.lang.embedded.WvletEmbed
import wvlet.uni.control.Control
import wvlet.uni.json.JSON
import wvlet.uni.json.JSON.JSONObject
import wvlet.uni.json.JSON.JSONString
import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.nio.file.Path

/**
  * Trino's Iceberg connector reads `call export_iceberg()` with the rows of the L-Store read, after
  * appends, deletes, column changes, file rewrites, transaction blocks, and expiry
  */
class LogIcebergExportTrinoTest extends UniTest:
  private val base =
    Files
      .createTempDirectory(Files.createDirectories(Path.of("target")), "trino-iceberg")
      .toAbsolutePath

  private val server = TestTrinoServer().withIcebergPlugin(base.resolve("metastore"))
  private given QueryProgressMonitor = QueryProgressMonitor.noOp

  private val connector = TrinoConnector(
    TrinoConfig(
      catalog = "iceberg",
      schema = "lstore",
      hostAndPort = server.address,
      useSSL = false,
      user = Some("test"),
      password = Some("")
    ),
    WorkEnv(".")
  )

  private val trino = connector.asSqlConnector
  trino.execute(s"create schema iceberg.lstore with (location = 'file://${base}/schema')")

  override def afterAll: Unit = Control.closeResources(trino, connector, server)

  private var registered = 0

  // Rows Trino reads from the export whose metadata file is `metadata`, as sorted strings
  private def trinoRows(metadata: String, columns: String, where: String = "true"): Seq[String] =
    registered += 1
    val name     = s"t${registered}"
    val location = metadata.stripSuffix("/").split("/metadata/").head
    val file     = metadata.split("/").last
    trino.execute(
      s"call iceberg.system.register_table(schema_name => 'lstore', table_name => '${name}', " +
        s"table_location => 'file://${location}', metadata_file_name => '${file}')"
    )
    try
      trino
        .execute(s"select ${columns} from iceberg.lstore.${name} where ${where}")
        .rows
        .map(_.values.map(_.getOrElse("null")).mkString("|"))
        .sorted
    finally trino.execute(
        s"call iceberg.system.unregister_table(schema_name => 'lstore', table_name => '${name}')"
      )

  private def wvletRows(e: WvletEmbed, q: String): Seq[String] =
    e.query(q).rows.map(_.map(v => String.valueOf(v)).mkString("|")).sorted

  private def metadataOf(content: String): String =
    JSON.parse(content) match
      case JSONObject(fields) =>
        fields
          .collectFirst { case ("metadata", JSONString(s)) =>
            s
          }
          .get
      case other =>
        fail(s"unexpected content: ${content}")

  private def exportTable(e: WvletEmbed, table: String, version: Option[Long] = None): String =
    val rows =
      e.query(
          s"call prod.export_iceberg('${table}'${version.fold("")(v => s", version: ${v}")})\n" +
            "select status, content"
        )
        .rows
    rows.head.head shouldBe "ok"
    metadataOf(rows.head(1).toString)

  // The metadata file of the export in `folder` as of now, read from its version hint
  private def currentIn(folder: String): String =
    val dir  = Path.of(folder, "metadata")
    val hint = Files.readString(dir.resolve("version-hint.text")).trim
    dir.resolve(s"v${hint}.metadata.json").toString

  private def current(root: String, table: String): String = currentIn(s"${root}/iceberg/${table}")

  private def withProd[A](body: (WvletEmbed, String) => A): A =
    val e    = WvletEmbed.open(".")
    val root = base.resolve(s"db-${System.nanoTime()}").toString
    try
      e.query(s"create database '${root}' as prod")
      body(e, root)
    finally
      e.close()

  test("read appends, deletes, column changes, and rewrites with the L-Store rows") {
    withProd { (e, root) =>
      def check(columns: String): Unit =
        trinoRows(current(root, "events"), columns) shouldBe
          wvletRows(e, s"from prod.events select ${columns}")

      e.query(
        """from [[1, 10, 'x', 1.5, true], [2, 20, 'y', -0.0, false], [3, null, null, null, null]] as t(id, n, note, score, ok)
          |save to prod.events""".stripMargin
      )
      exportTable(e, "events")
      check("id, n, note, score, ok")
      e.query("from [[4, 40, 'w', 2.5, true]] as t(id, n, note, score, ok)\nappend to prod.events")
      check("id, n, note, score, ok")
      e.query("from prod.events where note = 'x'\ndelete")
      check("id, n, note, score, ok")
      e.query("reshape prod.events {\n  rename note as memo\n  add rank: int\n  exclude ok\n}")
      e.query("from [[5, 50, 'v', 0.5, 7]] as t(id, n, memo, score, rank)\nappend to prod.events")
      check("id, n, memo, score, rank")
      e.query("call prod.rewrite_files('events', sort_by: 'id', small_bytes: 1000000)")
      check("id, n, memo, score, rank")
      // Filters Trino prunes by the exported bounds keep every matching row
      val m = current(root, "events")
      trinoRows(m, "id", "memo = 'y'") shouldBe Seq("2")
      trinoRows(m, "id", "score <= 0.0") shouldBe Seq("2")
      trinoRows(m, "id", "id > 4") shouldBe Seq("5")
    }
  }

  test("read an expired version's export, a refresh after a transaction block, and a branch") {
    withProd { (e, root) =>
      for i <- 1 to 3 do
        e.query(s"from [[${i}]] as t(id)\nsave to prod.daily")
      val older = exportTable(e, "daily", version = Some(2))
      e.query("call prod.set_retention(days: 0, versions: 1)")
      e.query("call prod.expire()")
      trinoRows(older, "id") shouldBe Seq("2")

      e.query("from [[1]] as t(id)\nsave to prod.logs")
      exportTable(e, "logs")
      e.query("""transaction {
          |  from [[2]] as t(id)
          |  append to prod.logs
          |
          |  from [[3]] as t(id)
          |  append to prod.logs
          |}""".stripMargin)
      trinoRows(current(root, "logs"), "id") shouldBe Seq("1", "2", "3")

      e.query("use prod")
      e.query("create branch exp")
      e.query("use branch exp")
      e.query("from [[4]] as t(id)\nappend to logs")
      val branch = exportTable(e, "logs").split("/metadata/").head
      branch shouldContain "/branches/exp/"
      e.query("from [[5]] as t(id)\nappend to logs")
      trinoRows(currentIn(branch), "id") shouldBe wvletRows(e, "from logs select id")
      trinoRows(current(root, "logs"), "id") shouldBe Seq("1", "2", "3")
    }
  }

end LogIcebergExportTrinoTest
