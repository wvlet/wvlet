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

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.catalog.Profile
import wvlet.uni.test.UniTest

/** An embedded engine with a profile reads and writes the tables of an `oltp` connector */
class WvletEmbedProfileTest extends UniTest:
  private val app = ConnectorConfig(
    name = "app",
    `type` = "oltp",
    properties = Map(
      "ddl" -> "create table accounts (id bigint primary key, name text, balance bigint);"
    )
  )

  private val engine = WvletEmbed.open("target/embed-profile-test", Profile("app", Seq(app)))

  override def afterAll: Unit = engine.close()

  private def rows(q: String): IndexedSeq[IndexedSeq[Any]] = engine.query(q).rows

  test("should write and read the tables of an oltp connector") {
    engine.query(
      "append to app.accounts on id { from [[1, 'a', 100], [2, 'b', 200], [3, 'c', 300]] as " +
        "t(id, name, balance) }"
    )
    rows("from app.accounts where id = 2 select name, balance") shouldBe
      IndexedSeq(IndexedSeq("b", 200L))
    val r = engine.query("from app.accounts order by id select id")
    r.columns.map(_.name) shouldBe IndexedSeq("id")
    r.rows shouldBe IndexedSeq(IndexedSeq(1L), IndexedSeq(2L), IndexedSeq(3L))
  }

  test("should run point reads of one shape on a cached plan") {
    rows("from app.accounts where id = 1 select name") shouldBe IndexedSeq(IndexedSeq("a"))
    val hits = engine.cachedPlanHits
    rows("from app.accounts where id = 2 select name") shouldBe IndexedSeq(IndexedSeq("b"))
    rows("from app.accounts where id = 3 select name") shouldBe IndexedSeq(IndexedSeq("c"))
    engine.cachedPlanHits shouldBe hits + 2
    engine.query("from app.accounts where id = 1 update balance = balance + 5")
    engine.query("from app.accounts where id = 2 update balance = balance + 7")
    engine.cachedPlanHits shouldBe hits + 3
    rows("from app.accounts where id in (1, 2) select balance order by id") shouldBe
      IndexedSeq(IndexedSeq(105L), IndexedSeq(207L))
  }

  test("should commit a transaction block, or discard it when it fails") {
    engine.query("""transaction {
        |  append to app.accounts on id { from [[10, 'x', 1]] as t(id, name, balance) }
        |  from app.accounts where id = 10 update balance = balance + 1
        |}""".stripMargin)
    rows("from app.accounts where id = 10 select balance") shouldBe IndexedSeq(IndexedSeq(2L))
    val e = intercept[WvletLangException] {
      engine.query("""transaction {
          |  append to app.accounts on id { from [[11, 'y', 1]] as t(id, name, balance) }
          |  from app.accounts where id = 11
          |  test _.size should be 0
          |}""".stripMargin)
    }
    e.statusCode shouldBe StatusCode.TEST_FAILED
    rows("from app.accounts where id = 11 select id") shouldBe IndexedSeq.empty
  }

  test("should keep the engine's own tables and definitions beside the connector") {
    engine.query("from [[1, 'a'], [2, 'b'], [3, 'c']] as t(id, name) save to local_accounts")
    engine.query("model picked = { from local_accounts where id >= 2 select id, name }")
    rows("from picked order by id select id") shouldBe IndexedSeq(IndexedSeq(2L), IndexedSeq(3L))
    engine.query("model picked = { from local_accounts where id >= 3 select id, name }")
    rows("from picked select id") shouldBe IndexedSeq(IndexedSeq(3L))
    // A cached point read still runs after definitions change
    rows("from app.accounts where id = 3 select balance") shouldBe IndexedSeq(IndexedSeq(300L))
    rows("from app.accounts where id = 2 select balance") shouldBe IndexedSeq(IndexedSeq(207L))
  }

  test("should read the connector's tables through models and save them to engine tables") {
    engine.query("model rich = { from app.accounts where balance >= 207 select id, name }")
    rows("from rich order by id select name") shouldBe IndexedSeq(IndexedSeq("b"), IndexedSeq("c"))
    rows("from rich select count(*) as n") shouldBe IndexedSeq(IndexedSeq(2L))
    engine.query("from app.accounts where id <= 2 select id, name save to saved_accounts")
    rows("from saved_accounts order by id select name") shouldBe
      IndexedSeq(IndexedSeq("a"), IndexedSeq("b"))
    engine.query("from rich save to saved_rich")
    rows("from saved_rich order by id select id") shouldBe
      IndexedSeq(IndexedSeq(2L), IndexedSeq(3L))
  }

  test("should empty the plan cache on a SQL statement other than a query") {
    rows("from app.accounts where id = 1 select name") shouldBe IndexedSeq(IndexedSeq("a"))
    val hits = engine.cachedPlanHits
    engine.query("use main", QueryLanguage.Sql)
    rows("from app.accounts where id = 2 select name") shouldBe IndexedSeq(IndexedSeq("b"))
    engine.cachedPlanHits shouldBe hits
  }

  test("should spool the last query's rows, and return them to a streaming cursor") {
    val c = engine.openQuery("from app.accounts order by id select id", stream = true)
    try c.toList.map(_.head) shouldBe List(1L, 2L, 3L, 10L)
    finally c.close()
    val h = engine.openQuery("from app.accounts order by id select id", maxRows = 2)
    try h.toList.size shouldBe 2
    finally h.close()
  }

  test("should fail on a table the connector doesn't have") {
    intercept[WvletLangException] {
      engine.query("from app.missing")
    }
  }

  test("should keep a connector that is named like the embedded engine") {
    val dir     = java.nio.file.Files.createTempDirectory(java.nio.file.Path.of("target"), "embed")
    val profile = Profile(
      "lake",
      Seq(
        ConnectorConfig(name = "duck", `type` = "duckdb", default = true),
        ConnectorConfig(
          name = "wvlet",
          `type` = "wvlet",
          properties = Map("lstore" -> dir.resolve("lake").toString)
        )
      )
    )
    def withEngine[A](body: WvletEmbed => A): A =
      val e = WvletEmbed.open(dir.toString, profile)
      try body(e)
      finally e.close()
    withEngine { e =>
      e.query("from [[1, 'memory']] as t(id, kept_in) save to t")
      e.query("use wvlet")
      e.query("from [[2, 'lake']] as t(id, kept_in) save to t")
      e.query("from t").rows shouldBe IndexedSeq(IndexedSeq(2L, "lake"))
    }
    withEngine { e =>
      // The embedded engine is still the default one, with its tables in memory
      intercept[WvletLangException](e.query("from t"))
      e.query("use wvlet")
      e.query("from t").rows shouldBe IndexedSeq(IndexedSeq(2L, "lake"))
    }
  }

end WvletEmbedProfileTest
