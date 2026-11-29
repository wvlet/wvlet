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
package wvlet.lang.engine

import wvlet.lang.compiler.*
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.lang.model.plan.Relation
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.nio.file.Paths
import java.sql.DriverManager
import scala.util.Using

/**
  * Counts below an outer join (`outer_count_pushdown`) grouped by a declared unique key, which may
  * hold several NULLs: they form one group
  */
class EngineOuterCountsTest extends UniTest:
  private val dir     = Paths.get("target/engine-test/outer-counts").toAbsolutePath
  private val options = OptimizerOptions().withValidatePlans(true)

  private lazy val engine: WvletEngine =
    Files.createDirectories(dir)
    Class.forName("org.duckdb.DuckDBDriver")
    Using.resource(DriverManager.getConnection("jdbc:duckdb:")) { conn =>
      Using.resource(conn.createStatement()) { st =>
        def copy(name: String, sql: String): Unit = st.execute(
          s"copy (${sql}) to '${dir.resolve(name + ".parquet")}' (format parquet)"
        )
        // Users 0 to 99 have a key, and users 100 to 102 have none; 'members' holds only the keys
        copy("users", "select case when i < 100 then i end as k, i as id from range(103) t(i)")
        copy("members", "select i as k, i as id from range(100) t(i)")
        // Every key twice, and rows without one
        copy(
          "twice",
          "select case when i < 200 then i % 100 end as k, i as id from range(203) t(i)"
        )
        copy("vips", "select i as k from range(3) t(i)")
        // Ten events for each of users 0 to 89, every other one with a NULL value
        copy(
          "events",
          "select i % 90 as ek, case when i % 2 = 0 then i end as v from range(900) t(i)"
        )
      }
    }
    val e = WvletEngine(baseDir = dir.toString, optimizer = options)
    Seq(
      "users"   -> Seq(Seq("k")),
      "members" -> Seq(Seq("k")),
      "vips"    -> Seq(Seq("k")),
      "twice"   -> Nil,
      "events"  -> Nil
    ).foreach { (t, keys) =>
      e.catalog.registerParquet(t, dir.resolve(s"${t}.parquet").toString, keys)
    }
    e

  end engine

  private val compiler = Compiler(CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv(".")))

  private def withQuery[A](query: String)(f: Context ?=> Relation => A): A =
    val unit      = CompilationUnit.fromWvletString(query)
    val r         = compiler.compileSingleUnit(unit)
    given Context = r.context
    val q         = EngineTPCHBench.queryOf(unit).getOrElse(fail(s"No query in ${query}"))
    f(GenSQL.expand(q, summon[Context]))

  private def rows(e: WvletEngine, query: String): Seq[String] =
    withQuery(query)(q => e.execute(q).rows.map(_.mkString(",")).toSeq.sorted)

  private def plan(e: WvletEngine, query: String): String = withQuery(query)(q => e.explain(q))

  private val off = engine.withOptimizer(options.withDisabled(Optimization.OuterCountPushdown))

  private def query(t: String) =
    s"""from ${t}
       |left join events on k = ek
       |group by k
       |select k, count(*) as n, count(v) as vs
       |""".stripMargin

  /** The aggregations the rewrite adds to the plan, which returns the rows it returns when off */
  private def check(query: String): (Seq[String], Int) =
    val r = rows(engine, query)
    r shouldBe rows(off, query)
    def aggregations(e: WvletEngine) = plan(e, query).linesIterator.count(_.contains("HashAgg("))
    (plan(engine, query) == plan(off, query)) shouldBe !fires(query)
    (r, aggregations(engine) - aggregations(off))

  private def fires(query: String): Boolean = plan(engine, query).contains("__count")

  test("group the NULLs of a declared unique key into one group") {
    fires(query("users")) shouldBe true
    val (r, added) = check(query("users"))
    added shouldBe 1
    r.size shouldBe 101
    r.filter(_.startsWith("null,")) shouldBe Seq("null,3,0")
  }

  test("project the counts of a key without NULLs, counting unmatched rows but not their values") {
    fires(query("members")) shouldBe true
    val (r, added) = check(query("members"))
    added shouldBe 0
    r.size shouldBe 100
    r.contains("95,1,0") shouldBe true
    r.contains("0,10,10") shouldBe true
    r.contains("1,10,0") shouldBe true
  }

  test("count a match once per duplicate of a preserved key") {
    fires(query("twice")) shouldBe true
    val (r, added) = check(query("twice"))
    added shouldBe 1
    r.contains("0,20,20") shouldBe true
    r.contains("95,2,0") shouldBe true
    r.contains("null,3,0") shouldBe true
  }

  test("not count every row of the other side for a preserved side with few of its keys") {
    fires(query("vips")) shouldBe false
    check(query("vips"))
  }

end EngineOuterCountsTest
