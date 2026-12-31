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

import wvlet.lang.api.v1.query.QueryListRequest
import wvlet.lang.api.v1.query.QueryStatus
import wvlet.lang.jdbc.WvletConnection
import wvlet.lang.test.WvletDITest
import wvlet.uni.http.HttpServer

import java.net.ServerSocket
import java.sql.Connection
import java.sql.DriverManager
import java.sql.SQLException
import java.sql.SQLFeatureNotSupportedException
import java.util.Properties
import scala.util.Using

/** The JDBC driver's remote mode, `jdbc:wvlet://host`, against a live server */
class RemoteJdbcTest extends WvletDITest:
  // DriverManager scans the classpath for drivers once per JVM, and sbt shares the test JVM
  Class.forName("wvlet.lang.jdbc.WvletDriver")

  private val token = "remote-jdbc-token"

  initDesign:
    _.add(WvletServer.testDesign(WvletServerConfig(authToken = Some(token))))

  private def url(params: String = ""): String =
    s"jdbc:wvlet://localhost:${dep[HttpServer].localPort}${params}"

  private def withConnection[U](body: Connection => U): U =
    val c = DriverManager.getConnection(url(s"?token=${token}"))
    try body(c)
    finally c.close()

  test("should run a query and read typed columns") {
    withConnection { c =>
      val rs = c
        .createStatement()
        .executeQuery("from [[1, 'a', 1.5, true], [2, 'b', 2.5, false]] as t(id, name, score, ok)")
      val md = rs.getMetaData
      (1 to md.getColumnCount).map(md.getColumnName) shouldBe Seq("id", "name", "score", "ok")
      rs.next() shouldBe true
      rs.getLong("id") shouldBe 1L
      rs.getString("name") shouldBe "a"
      rs.getDouble("score") shouldBe 1.5
      rs.getBoolean("ok") shouldBe true
      rs.next() shouldBe true
      rs.getInt(1) shouldBe 2
      rs.next() shouldBe false
    }
  }

  test("should read a result of many batches, and stop at maxRows") {
    withConnection { c =>
      val query =
        "from unnest(range(0, 1000)) as a(x) cross join unnest(range(0, 600)) as b(y) " +
          "select x * 600 + y as i order by i"
      val rs = c.createStatement().executeQuery(query)
      var n  = 0L
      while rs.next() do
        if rs.getLong(1) != n then
          fail(s"Row ${n} was ${rs.getLong(1)}")
        n += 1
      n shouldBe 600000L

      val s = c.createStatement()
      s.setMaxRows(3)
      val limited = s.executeQuery(query)
      var m       = 0
      while limited.next() do
        m += 1
      m shouldBe 3
    }
  }

  test("should tell whether the server still answers") {
    withConnection { c =>
      c.isValid(5) shouldBe true
      c.isValid(0) shouldBe true
      intercept[SQLException](c.isValid(-1))
      c.close()
      c.isValid(5) shouldBe false
    }
    // Nothing listens on this port
    val port   = Using.resource(ServerSocket(0))(_.getLocalPort)
    val closed = DriverManager.getConnection(s"jdbc:wvlet://localhost:${port}?token=${token}")
    try closed.isValid(5) shouldBe false
    finally closed.close()
  }

  test("should keep one server session per connection") {
    withConnection { c =>
      withConnection { other =>
        c.createStatement().execute("create schema remote_jdbc_session if not exists")
        c.createStatement().execute("use schema remote_jdbc_session")
        c.createStatement().execute("from [[1]] as t(n) save to in_session")
        val rs = c.createStatement().executeQuery("from in_session")
        rs.next() shouldBe true
        intercept[SQLException](other.createStatement().executeQuery("from in_session"))
      }
    }
  }

  test("should run SQL") {
    withConnection { c =>
      c.createStatement().execute("from [[1], [2], [3]] as t(n) save to remote_jdbc_nums") shouldBe
        false
      val rs = c.createStatement().executeQuery("select count(*) from remote_jdbc_nums")
      rs.next() shouldBe true
      rs.getLong(1) shouldBe 3L
    }
  }

  test("should bind prepared statement parameters") {
    withConnection { c =>
      val ps = c.prepareStatement("select ? + 1 as v")
      ps.setInt(1, 41)
      val rs = ps.executeQuery()
      rs.next() shouldBe true
      rs.getLong(1) shouldBe 42L
    }
  }

  test("should list tables through the metadata") {
    withConnection { c =>
      c.createStatement().execute("from [[1]] as t(a) save to remote_jdbc_meta")
      val rs    = c.getMetaData.getTables(null, null, "remote_jdbc_meta", null)
      val names = Iterator.continually(rs).takeWhile(_.next()).map(_.getString("TABLE_NAME")).toSeq
      names shouldBe Seq("remote_jdbc_meta")
    }
  }

  test("should report query errors as SQLExceptions") {
    withConnection { c =>
      val e = intercept[SQLException](
        c.createStatement().executeQuery("from table_that_does_not_exist")
      )
      e.getMessage shouldContain "table_that_does_not_exist"
    }
  }

  test("should read the token from the password property") {
    val props = Properties()
    props.setProperty("user", "anyone")
    props.setProperty("password", token)
    val c = DriverManager.getConnection(url(), props)
    try
      val rs = c.createStatement().executeQuery("select 1")
      rs.next() shouldBe true
    finally
      c.close()
  }

  test("should refuse a connection without the token at the first query") {
    val c = DriverManager.getConnection(url())
    try
      val e = intercept[SQLException](c.createStatement().executeQuery("select 1"))
      e.getSQLState shouldBe "28000"
    finally
      c.close()
  }

  test("should refuse a malformed server address without echoing the URL") {
    Seq("jdbc:wvlet://host/path?token=secret", "jdbc:wvlet://::1?token=secret").foreach { u =>
      val e = intercept[SQLException](DriverManager.getConnection(u))
      e.getSQLState shouldBe "08001"
      e.getMessage.contains("secret") shouldBe false
    }
  }

  test("should drop unread results on the server when the connection closes") {
    // Has rows early, and many minutes of work left
    val query =
      """from unnest(range(0, 200000)) as remote_jdbc_unread(i)
        |join unnest(range(0, 200000)) as b(j) on (i + j) % 1000 = 999 and i % 7 < j % 11
        |select i, j""".stripMargin
    val c  = DriverManager.getConnection(url(s"?token=${token}"))
    val rs = c.createStatement().executeQuery(query)
    rs.next() shouldBe true
    def status = dep[QueryService]
      .list(QueryListRequest())
      .queries
      .find(_.queryHead.contains("remote_jdbc_unread"))
      .map(_.status)
    status shouldBe Some(QueryStatus.RUNNING)
    c.close()
    intercept[SQLException](rs.next())
    // Well before the idle timeout of the result
    val deadline = System.nanoTime() + 30_000_000_000L
    while status.contains(QueryStatus.RUNNING) && System.nanoTime() < deadline do
      Thread.sleep(50)
    status shouldBe Some(QueryStatus.CANCELED)
  }

  test("should refuse in-process options and functions") {
    intercept[SQLException](DriverManager.getConnection(url("?init=setup.wv")))
    intercept[SQLException](DriverManager.getConnection(url("?stream_results=true")))
    withConnection { c =>
      intercept[SQLFeatureNotSupportedException](c.unwrap(classOf[WvletConnection]).functionNames)
    }
  }

end RemoteJdbcTest
