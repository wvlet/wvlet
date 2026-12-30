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
package wvlet.lang.server

import wvlet.lang.api.WvletLangException
import wvlet.lang.server.auth.ApiKeyAuthenticator
import wvlet.uni.http.HttpServer
import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.sql.Connection
import java.sql.DriverManager
import java.sql.ResultSet
import java.sql.SQLException

/** A whole server with its files, stopped and started again, as JDBC clients see it */
class SharedDatabasesServerTest extends UniTest:
  Class.forName("wvlet.lang.jdbc.WvletDriver")

  private val dir  = Files.createTempDirectory("wv-shared-server")
  private val lake = Files.createTempDirectory("wv-shared-lake")

  private def keyOf(user: String): String = s"${user}-key-0123456789"

  private val settings = Files.createDirectories(dir.resolve("home/server"))
  Files.writeString(
    settings.resolve("api-keys.json"),
    Seq("eva" -> "acme", "gus" -> "globex", "root" -> "acme")
      .map { (u, org) =>
        s"""{"sha256": "${ApiKeyAuthenticator.sha256Hex(keyOf(u))}", "user": "${u}",
           |"org": "${org}", "admin": ${u == "root"}}""".stripMargin
      }
      .mkString("""{"keys": [""", ",", "]}")
  )

  Files.writeString(
    settings.resolve("access.json"),
    """{"grants": [
      |  {"privilege": "run_job", "on": "org acme", "to": "org acme"},
      |  {"privilege": "run_job", "on": "org globex", "to": "org globex"}
      |]}""".stripMargin
  )

  private def config: WvletServerConfig = ServerFiles(settings.toString)
    .load(WvletServerOptions())
    .copy(
      workDir = Files.createDirectories(dir.resolve("work")).toString,
      jobsDir = Some(dir.resolve("jobs").toString),
      projectsDir = Some(dir.resolve("projects").toString)
    )

  private def withServer(body: (String => Connection) => Unit): Unit = WvletServer
    .testDesign(config)
    .build[HttpServer] { server =>
      body(user =>
        DriverManager.getConnection(
          s"jdbc:wvlet://localhost:${server.localPort}?token=${keyOf(user)}"
        )
      )
    }

  private def column(rs: ResultSet, name: String): Seq[String] =
    Iterator.continually(rs).takeWhile(_.next()).map(_.getString(name)).toList

  test("should show a database to the org with a grant, before and after a restart") {
    def check(connect: String => Connection): Unit =
      val eva = connect("eva")
      column(eva.createStatement().executeQuery("from sales.t"), "v") shouldBe Seq("sales row")
      column(eva.getMetaData.getTables(null, null, "%", null), "TABLE_NAME") shouldBe
        Seq("sales.main.t")
      column(eva.createStatement().executeQuery("show catalogs"), "name") shouldContain "sales"
      val gus = connect("gus")
      intercept[SQLException](gus.createStatement().executeQuery("from sales.t"))
        .getMessage
        .shouldContain("not found")
      column(gus.getMetaData.getTables(null, null, "%", null), "TABLE_NAME") shouldBe Nil
      column(gus.createStatement().executeQuery("show catalogs"), "name") shouldNotContain "sales"

    withServer { connect =>
      val c = connect("root")
      for q <- Seq(
          s"create database '${lake}/sales' as sales",
          "from [['sales row']] as r(v) save to sales.main.t",
          "grant read on database sales to user eva"
        )
      do
        c.createStatement().execute(q)
      check(connect)
    }
    withServer(check)
  }

end SharedDatabasesServerTest
