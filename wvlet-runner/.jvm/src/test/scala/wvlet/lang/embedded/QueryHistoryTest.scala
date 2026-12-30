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
package wvlet.lang.embedded

import wvlet.lang.api.WvletLangException
import wvlet.uni.io.FileSystem
import wvlet.uni.test.UniTest

import java.io.File
import java.net.URLClassLoader
import java.nio.file.Files
import java.nio.file.Paths
import java.nio.file.attribute.PosixFilePermissions
import scala.util.Using

class QueryHistoryTest extends UniTest:
  private def tempDir(): String = FileSystem.createTempDirectory("wvlet-history").path

  private def withHistory[A](folder: String, config: WvletEmbedConfig = WvletEmbedConfig())(
      body: WvletEmbed => A
  ): A = Using.resource(WvletEmbed.open(config, Some(QueryHistory.in(folder))))(body)

  private def read(folder: String, query: String): Seq[WvletEmbedRow] =
    val config = WvletEmbedConfig().withHistory(false)
    Using.resource(WvletEmbed.open(config)) { e =>
      e.query(s"import database '${folder}' as history")
      e.query(query).rows
    }

  private val all = "from history.queries order by id"

  // sbt loads the tests with a class loader, so java.class.path alone lacks them
  private def classpath: String = Iterator
    .iterate[ClassLoader](getClass.getClassLoader)(_.getParent)
    .takeWhile(_ != null)
    .collect { case u: URLClassLoader =>
      u.getURLs.toSeq
    }
    .flatten
    .map(u => Paths.get(u.toURI).toString)
    .toSeq
    .appended(sys.props("java.class.path"))
    .distinct
    .mkString(File.pathSeparator)

  test("should record queries, their rows, and their failures") {
    val folder = s"${tempDir()}/history"
    withHistory(folder, WvletEmbedConfig().withClient("test")) { e =>
      e.query("from [[1], [2]] as t(a)")
      e.query("select 1 as x", QueryLanguage.Sql)
      intercept[WvletLangException](e.query("from no_such_table"))
      e.openQuery("from [[1], [2], [3]] as t(a)").close()
    }
    val rows = read(folder, all)
    rows.map(_.getString("query")) shouldBe
      Seq(
        "from [[1], [2]] as t(a)",
        "select 1 as x",
        "from no_such_table",
        "from [[1], [2], [3]] as t(a)"
      )
    rows.map(_.getString("status")) shouldBe Seq("succeeded", "succeeded", "failed", "succeeded")
    rows.map(_.get("row_count")) shouldBe Seq(2L, 1L, null, 3L)
    rows.map(_.getString("language")) shouldBe Seq("wvlet", "sql", "wvlet", "wvlet")
    rows.map(_.getString("client")).distinct shouldBe Seq("test")
    rows(2).getString("error_code") shouldBe "TABLE_NOT_FOUND"
    rows(2).getString("error") shouldContain "no_such_table"
    val today = java.time.LocalDateTime.now(java.time.ZoneOffset.UTC)
    rows.head.getTimestamp("started_at").isAfter(today.minusMinutes(5)) shouldBe true
    rows.forall(_.getLong("duration_ms") >= 0) shouldBe true
  }

  test("should count the rows read from a stream") {
    val folder = s"${tempDir()}/history"
    withHistory(folder) { e =>
      val c = e.openQuery("from [[1], [2], [3]] as t(a)", stream = true)
      c.next()
      c.close()
      e.openQuery("from [[1], [2], [3]] as t(a)", stream = true).toResult
    }
    read(folder, all).map(_.get("row_count")) shouldBe Seq(1L, 3L)
  }

  test("should hide secrets and the values of parameters") {
    val folder = s"${tempDir()}/history"
    withHistory(folder) { e =>
      val t = "from [[1, 'a']] as t(id, s)"
      e.query(s"${t} where s = ?", Seq("my-private-value"))
      intercept[WvletLangException](
        e.query(s"${t} select cast(? as int) as i", Seq("my-private-value"))
      )
      intercept[WvletLangException](e.query(s"${t} where s = ?", Seq("my-private-value", 2)))
      e.query("select 'x' as password, {password: 'hunter2hunter2'} as o")
    }
    val rows = read(folder, all)
    rows.size shouldBe 4
    val text = rows.map(_.mkString(" ")).mkString("\n")
    text shouldNotContain "my-private-value"
    text shouldNotContain "hunter2"
    rows.head.getString("query") shouldContain "where s = ?"
  }

  test("should hide values in every form that an error quotes") {
    val folder = s"${tempDir()}/history"
    withHistory(folder) { e =>
      def fails(q: String, params: Any*): Unit = intercept[WvletLangException](e.query(q, params))
      val t                                    = "from [[1]] as t(id)"
      fails(s"${t} select cast(? as int) as i", Some("my-private-value"))
      fails(s"${t} select cast(? as int) as i", "O'Private")
      fails(s"${t} select ? as i", TypedParameter("timestamp", "1990-01-02T25:99"))
      // The model keeps the value, and a later call without parameters fails with it
      e.query(s"model m = { ${t} select cast(? as int) as i }", Seq("my-private-value"))
      fails("from m")
      fails(s"${t} select cast(? as int) as i, no_such_column", "first private\nsecond private")
      val quoting = QueryRecord.of(
        "from m",
        Seq("first private\nsecond private"),
        QueryLanguage.Wvlet,
        "",
        None,
        0,
        0,
        None,
        Some(Exception("no_such_column\nsecond private' and no_such_column = 1"))
      )
      quoting.error.get shouldBe "no_such_column\n***' and no_such_column = 1"
    }
    val errors = read(folder, all)
      .map(_.get("error"))
      .collect { case s: String =>
        s
      }
    errors.size shouldBe 5
    val text = errors.mkString("\n")
    text shouldNotContain "rivate"
    text shouldNotContain "1990-01-02"
    text shouldContain "***"
  }

  test("should hide the secrets of URLs") {
    val folder = s"${tempDir()}/history"
    withHistory(folder) { e =>
      e.query("select 'postgres://user:hunter2@host/db' as a")
      e.query("select 'https://host/x.parquet?X-Amz-Signature=hunter2' as a")
    }
    read(folder, all).map(_.getString("query")).mkString shouldNotContain "hunter2"
  }

  test("should record a cancelled stream, also when it is only closed") {
    val folder = s"${tempDir()}/history"
    withHistory(folder) { e =>
      val c = e.openQuery("from range(100000000) as t(i)", stream = true)
      c.next()
      c.cancel()
      c.close()
      val wrapped = java
        .sql
        .SQLException("wrapped", wvlet.lang.api.StatusCode.QUERY_CANCELLED.newException("stopped"))
      val r = QueryRecord.of("q", Nil, QueryLanguage.Sql, "", None, 0, 0, None, Some(wrapped))
      (r.status, r.errorCode) shouldBe ("cancelled", Some("QUERY_CANCELLED"))
    }
    read(folder, all).map(_.getString("status")) shouldBe Seq("cancelled")
  }

  test("should keep the folder private") {
    val folder = s"${tempDir()}/history"
    withHistory(folder)(_.query("select 1"))
    PosixFilePermissions.toString(Files.getPosixFilePermissions(Paths.get(folder))) shouldBe
      "rwx------"
  }

  test("should never fail a query when the history can't be written") {
    val file = Files.createTempFile("wvlet-history", ".txt")
    withHistory(s"${file}/history") { e =>
      e.query("select 1 as x").rows shouldBe Seq(Seq(1L))
    }
    val readOnly = Paths.get(tempDir())
    Files.setPosixFilePermissions(readOnly, PosixFilePermissions.fromString("r-x------"))
    withHistory(s"${readOnly}/history")(_.query("select 1 as x").rows shouldBe Seq(Seq(1L)))
  }

  test("should start again after the folder is deleted") {
    val folder = s"${tempDir()}/history"
    withHistory(folder)(_.query("select 1 as x"))
    FileSystem.deleteRecursively(wvlet.uni.io.IOPath.parse(folder))
    withHistory(folder)(_.query("select 2 as x"))
    read(folder, all).map(_.getString("query")) shouldBe Seq("select 2 as x")
  }

  test("should turn off") {
    WvletEmbedConfig.fromJson("""{"history":false,"client":"python"}""") shouldBe
      WvletEmbedConfig().withHistory(false).withClient("python")
    // Tests must not write to the history of who runs them
    QueryHistory.ofUser shouldBe None
  }

  test("should delete old records, and the oldest of too many") {
    val folder                              = s"${tempDir()}/history"
    val now                                 = System.currentTimeMillis()
    def recordAt(daysAgo: Int): QueryRecord = QueryRecord.of(
      s"day ${daysAgo}",
      Nil,
      QueryLanguage.Wvlet,
      "test",
      None,
      now - daysAgo * 24 * 3600 * 1000L,
      1,
      None,
      None
    )
    val store = QueryHistoryStore(folder)
    store.append(Seq(recordAt(100), recordAt(91), recordAt(80), recordAt(1)))
    store.cleanUpIfDue(now)
    read(folder, all).size shouldBe 4
    val later = now + 2 * 24 * 3600 * 1000L
    store.cleanUpIfDue(later)
    read(folder, all).map(_.getString("query")) shouldBe Seq("day 80", "day 1")
    store.append(Seq(recordAt(95)))
    // Not again on the same day, also in another process
    QueryHistoryStore(folder).cleanUpIfDue(later + 1000)
    read(folder, all).size shouldBe 3
    QueryHistoryStore(folder, maxBytes = 1).cleanUp(now)
    read(folder, all).map(_.getString("query")) shouldBe Seq("day 1")
  }

  test("should record from several processes at once") {
    val folder  = s"${tempDir()}/history"
    val java    = Paths.get(sys.props("java.home"), "bin", "java").toString
    val workers = (1 to 3).map { i =>
      ProcessBuilder(
        java,
        "-Xmx512m",
        "-cp",
        classpath,
        "wvlet.lang.embedded.QueryHistoryTestWriter",
        folder,
        s"p${i}"
      ).inheritIO().start()
    }
    workers.map(_.waitFor()) shouldBe Seq(0, 0, 0)
    read(folder, "from history.queries group by client agg _.count as n order by client").map(
      _.toVector
    ) shouldBe Seq(Vector("p1", 40L), Vector("p2", 40L), Vector("p3", 40L))
  }

end QueryHistoryTest

/** Records 40 queries, writing after every 4th */
object QueryHistoryTestWriter:
  def main(args: Array[String]): Unit =
    val history = QueryHistory.in(args(0))
    val config  = WvletEmbedConfig().withClient(args(1))
    Using.resource(WvletEmbed.open(config, Some(history))) { e =>
      for i <- 1 to 40 do
        e.query(s"select ${i} as i")
        if i % 4 == 0 then
          history.flush()
    }
