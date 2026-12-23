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

/** Join builds grouped by their keys under an aggregation (`count_join_duplicates`) */
class EngineCountJoinDuplicatesTest extends UniTest:
  private val dir     = Paths.get("target/engine-test/count-join-duplicates").toAbsolutePath
  private val options = OptimizerOptions().withValidatePlans(true)

  private lazy val engine: WvletEngine =
    Files.createDirectories(dir)
    Class.forName("org.duckdb.DuckDBDriver")
    Using.resource(DriverManager.getConnection("jdbc:duckdb:")) { conn =>
      Using.resource(conn.createStatement()) { st =>
        def copy(name: String, sql: String): Unit = st.execute(
          s"copy (${sql}) to '${dir.resolve(name + ".parquet")}' (format parquet)"
        )
        // 'sales' is larger than the tables below, so that they are the builds of their joins
        copy(
          "sales",
          """select i as id, i % 7 as grp, i % 60 as item, i % 40 as store,
            |  case when i % 3 = 0 then null else (i % 100)::decimal(7,2) end as price,
            |  (i % 5)::decimal(38,2) as wide, (i % 5)::bigint as qty, (i % 5)::double as ratio
            |from range(20000) t(i)""".stripMargin
        )
        // Items 0 to 49, a different number of rows each, and rows without an item
        copy(
          "hits",
          """select case when i % 11 = 0 then null else (i * i) % 50 end as hit_item, i as day,
            |  i % 3 as hit_kind
            |from range(1100) t(i)""".stripMargin
        )
        copy("visits", "select i % 30 as visit_store, i as visit from range(600) t(i)")
        copy("items", "select i as item_id, i % 4 as class from range(60) t(i)")
      }
    }
    val e = WvletEngine(baseDir = dir.toString, optimizer = options)
    Seq("sales", "hits", "visits", "items").foreach { t =>
      e.catalog.registerParquet(t, dir.resolve(s"${t}.parquet").toString, Nil)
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

  private lazy val off = engine.withOptimizer(
    options.withDisabled(Optimization.CountJoinDuplicates)
  )

  /** Whether a build is counted for `query`, which returns the rows it returns when off */
  private def counted(query: String): Boolean =
    val r = rows(engine, query)
    r.nonEmpty shouldBe true
    r shouldBe rows(off, query)
    withQuery(query)(q => engine.explain(q)).contains("__weight")

  test("count a build's rows per key under decimal sums and counts, with NULLs in both inputs") {
    counted("""from sales join hits on item = hit_item
              |group by grp
              |select grp, sum(price * qty) as s, count(*) as n, count(price) as p,
              |  min(price) as lo, max(price) as hi, count(distinct store) as stores
              |""".stripMargin) shouldBe true
  }

  test("multiply the counts of two builds, through projections, filters and lookups") {
    counted("""from {
              |  from sales join hits on item = hit_item join visits on store = visit_store
              |  join items on item = item_id
              |  where class < 3
              |  select grp, class, price * 2 as double_price
              |}
              |group by grp, class
              |select grp, class, sum(double_price) as s, count(*) as n
              |""".stripMargin) shouldBe true
  }

  test("count a CTE's rows per key") {
    counted("""with often as {
              |  from hits group by hit_item, day where count(*) > 0 select hit_item as i, day as d
              |}
              |from {
              |  from sales join often on item = often.i group by grp select grp, sum(price) as s
              |  concat { from sales join often on store = often.i group by grp select grp, sum(price) as s }
              |}
              |select grp, s
              |""".stripMargin) shouldBe true
  }

  test("return 0 for a count over no rows, and NULL for a sum") {
    val query =
      """from sales join hits on item = hit_item
                  |where id * 2 < -1
                  |select count(*) as n, sum(price) as s
                  |""".stripMargin
    counted(query) shouldBe true
    rows(engine, query) shouldBe Seq("0,null")
    // No row of the group has a price
    val noPrice =
      """from sales join hits on item = hit_item
                    |where price is null
                    |group by grp
                    |select grp, count(price) as p, count(*) as n
                    |""".stripMargin
    counted(noPrice) shouldBe true
    rows(engine, noPrice).forall(_.split(",")(1) == "0") shouldBe true
  }

  test("not count a build that the aggregation reads, that repeats few keys, or an unsafe sum") {
    Seq(
      "from sales join hits on item = hit_item group by grp select grp, max(day) as d, count(*) as n",
      "from sales join hits on item = hit_item group by day select day, count(*) as n",
      "from sales join items on item = item_id group by grp select grp, count(*) as n",
      "from sales join hits on item = hit_item group by grp select grp, sum(qty) as s",
      "from sales join hits on item = hit_item group by grp select grp, sum(ratio) as s",
      "from sales join hits on item = hit_item group by grp select grp, sum(wide) as s",
      "from sales join hits on item = hit_item and grp > hit_kind group by grp select grp, count(*) as n",
      "from sales join hits on item = hit_item group by grp select grp, max(price) as p",
      "from sales left join hits on item = hit_item group by grp select grp, count(*) as n"
    ).foreach { q =>
      if counted(q) then
        fail(s"Counted the build of: ${q}")
    }
  }

end EngineCountJoinDuplicatesTest
