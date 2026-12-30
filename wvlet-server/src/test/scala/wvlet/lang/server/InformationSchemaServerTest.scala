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

import wvlet.lang.server.auth.ApiKeyAuthenticator
import wvlet.lang.test.WvletDITest
import wvlet.uni.http.HttpServer

import java.nio.file.Files
import java.sql.Connection
import java.sql.DriverManager
import java.sql.ResultSet

/** What two orgs on one server learn of each other's tables from information_schema */
class InformationSchemaServerTest extends WvletDITest:
  // DriverManager scans the classpath for drivers once per JVM, and sbt shares the test JVM
  Class.forName("wvlet.lang.jdbc.WvletDriver")

  private val dir                                       = Files.createTempDirectory("info-schema")
  private def write(name: String, json: String): String =
    Files.writeString(dir.resolve(name), json).toString

  private def keyOf(user: String): String = s"${user}-key-0123456789"
  private val users                       = Seq("alice" -> "acme", "dave" -> "globex")

  private val keys = (users :+ ("root" -> "acme"))
    .map { (u, org) =>
      s"""{"sha256": "${ApiKeyAuthenticator.sha256Hex(keyOf(u))}", "user": "${u}",
         |"org": "${org}", "admin": ${u == "root"}}""".stripMargin
    }
    .mkString("""{"keys": [""", ",", "]}")

  private val policy = users
    .flatMap { (u, org) =>
      Seq(
        s"""{"privilege": "run_job", "on": "org ${org}", "to": "org ${org}"}""",
        s"""{"privilege": "usage", "on": "catalog wvlet", "to": "org ${org}"}""",
        s"""{"privilege": "ownership", "on": "schema wvlet.${org}", "to": "org ${org}"}"""
      )
    }
    .mkString("""{"grants": [""", ",", "]}")

  initDesign:
    _.add(
      WvletServer.testDesign(
        WvletServerConfig(
          workDir = dir.toString,
          apiKeys = Some(write("api-keys.json", keys)),
          accessPolicy = Some(write("access.json", policy))
        )
      )
    )

  private def as[U](user: String)(body: Connection => U): U =
    val c = DriverManager.getConnection(
      s"jdbc:wvlet://localhost:${dep[HttpServer].localPort}?token=${keyOf(user)}"
    )
    try body(c)
    finally c.close()

  private def column(rs: ResultSet, name: String): Seq[String] =
    Iterator.continually(rs).takeWhile(_.next()).map(_.getString(name)).toList

  test("show each org only its own tables, in queries and in JDBC metadata") {
    val tables = users.map((_, org) => s"${org}.${org}_plans")
    as("root") { c =>
      users.foreach { (_, org) =>
        c.createStatement().execute(s"create schema if not exists ${org}")
        c.createStatement().execute(s"from [[1]] as t(${org}_id) save to ${org}.${org}_plans")
      }
      // The control
      val all = column(c.getMetaData.getTables(null, null, "%", null), "TABLE_NAME")
      tables.diff(all) shouldBe Nil
    }
    users.foreach { (user, org) =>
      val own = Seq(s"${org}.${org}_plans")
      as(user) { c =>
        def query(q: String): Seq[String] = column(
          c.createStatement().executeQuery(q),
          "table_name"
        )
        query("select table_name from information_schema.tables") shouldBe own
        query("from information_schema.columns select table_name") shouldBe own
        val md = c.getMetaData
        column(md.getTables(null, null, "%", null), "TABLE_NAME") shouldBe own
        column(md.getColumns(null, null, "%", "%"), "COLUMN_NAME") shouldBe Seq(s"${org}_id")
      }
    }
  }

end InformationSchemaServerTest
