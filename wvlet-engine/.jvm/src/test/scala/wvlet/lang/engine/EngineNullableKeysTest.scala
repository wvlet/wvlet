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
import wvlet.lang.engine.catalog.*
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.lang.model.plan.Relation
import wvlet.lang.engine.vector.*
import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.nio.file.Paths
import java.nio.file.StandardCopyOption
import java.sql.DriverManager
import scala.util.Using

/**
  * A declared unique key may hold several NULLs, which no unique constraint rejects: the rewrites
  * that read declared keys must not take the rows with a NULL key as one row, or as one per group
  */
class EngineNullableKeysTest extends UniTest:
  private val dir     = Paths.get("target/engine-test/nullable-keys").toAbsolutePath
  private val options = OptimizerOptions().withValidatePlans(true)

  private val engine: WvletEngine =
    Files.createDirectories(dir)
    Class.forName("org.duckdb.DuckDBDriver")
    Using.resource(DriverManager.getConnection("jdbc:duckdb:")) { conn =>
      Using.resource(conn.createStatement()) { st =>
        def copy(name: String, sql: String): Unit = st.execute(
          s"copy (${sql}) to '${dir.resolve(name + ".parquet")}' (format parquet)"
        )
        // Users 100 to 102 have no k and no email
        val users =
          """select case when i < 100 then i end as k, i as id, 'n' || i as nm, i % 7 as g,
            |  case when i < 100 then 'e' || i end as email from range(103) t(i)""".stripMargin
        copy("users", users)
        copy("full_users", s"select * from (${users}) where k is not null")
        // Ten sales per user
        copy("sales", "select i % 103 as uid, i as amt, i % 2 as yr from range(2060) t(i)")
      }
    }
    val e = WvletEngine(baseDir = dir.toString, optimizer = options)
    e.catalog.registerParquet("sales", dir.resolve("sales.parquet").toString)
    Seq("users", "full_users").foreach(t =>
      e.catalog
        .registerParquet(
          t,
          dir.resolve(s"${t}.parquet").toString,
          Seq(Seq("id"), Seq("k"), Seq("email"))
        )
    )
    e

  private val compiler = Compiler(CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv(".")))

  private def withQuery[A](query: String)(f: Context ?=> Relation => A): A =
    val unit      = CompilationUnit.fromWvletString(query)
    val r         = compiler.compileSingleUnit(unit)
    given Context = r.context
    val q         = EngineTPCHBench.queryOf(unit).getOrElse(fail(s"No query in ${query}"))
    f(GenSQL.expand(q, summon[Context]))

  private def without(o: Optimization): WvletEngine = engine.withOptimizer(options.withDisabled(o))

  private def rows(e: WvletEngine, query: String): Seq[String] =
    withQuery(query)(q => e.execute(q).rows.map(_.mkString(",")).toSeq.sorted)

  private def check(o: Optimization, query: String): Seq[String] =
    val r = rows(engine, query)
    r shouldBe rows(without(o), query)
    r

  /** Whether the optimization changes the query's plan, which keeps its rows */
  private def fires(o: Optimization, query: String): Boolean =
    check(o, query)
    def plan(e: WvletEngine) = withQuery(query)(q => e.explain(q))
    plan(engine) != plan(without(o))

  private def grouped(t: String) = s"from ${t}\ngroup by k, nm\nselect k, nm, count(*) as n"

  test("group by a nullable unique key and another column") {
    val r = check(Optimization.DependentGroupKeys, grouped("users"))
    r.count(_.startsWith("null,")) shouldBe 3
  }

  // Without the collapse of one-row partitions, which would drop the windows first
  private val windows = options.withDisabled(Optimization.CollapseWindowFrames)

  test("keep the keys of a window partitioned by a nullable unique key") {
    val e       = engine.withOptimizer(windows)
    val byName  = "from users\nselect id, sum(id) over (partition by k, nm) as n"
    val ordered = "from users\nselect id, row_number() over (partition by k order by nm desc) as n"
    rows(e, byName).filter(_.startsWith("10")).contains("100,100") shouldBe true
    rows(e, ordered).filter(Set("100,3", "101,2", "102,1")).size shouldBe 3
  }

  test("not take a partition by a nullable unique key as one row") {
    check(
      Optimization.CollapseWindowFrames,
      "from users\nselect id, count(*) over (partition by k) as n"
    ).contains("100,3") shouldBe true
  }

  test("not filter below a window partitioned by a nullable unique key") {
    val q = "from users\nselect k, nm, count(*) over (partition by k) as n\nwhere nm = 'n100'"
    rows(engine, q) shouldBe Seq("null,n100,3")
  }

  test("merge the eager partial sums of rows whose group key is NULL") {
    val q =
      """from sales, users
        |where uid = id
        |group by email
        |select email, sum(amt) as s, count(*) as n""".stripMargin
    val r = check(Optimization.EagerAggregation, q)
    r.count(_.startsWith("null,")) shouldBe 1
  }

  test("keep the groups of a shared CTE by a nullable unique string key") {
    val q =
      """with t as {
        |  from sales, users
        |  where uid = id
        |  group by email, yr
        |  select email, yr, sum(amt) as s
        |}
        |from t as a, t as b, t as c
        |where a.email = b.email and a.yr = 0 and b.yr = 1 and a.email = 'e1' and c.email is null
        |select a.email as e, c.yr as y, c.s as s""".stripMargin
    check(Optimization.CTEDeterminingJoinKeys, q).size shouldBe 2
  }

  test("keep the rewrites for a declared key without NULLs") {
    val t = "full_users"
    fires(Optimization.DependentGroupKeys, grouped(t)) shouldBe true
    fires(
      Optimization.CollapseWindowFrames,
      s"from ${t}\nselect id, count(*) over (partition by k) as n"
    ) shouldBe true
  }

  test("keep the rewrites for a nullable key that an inner join drops the NULLs of") {
    val q =
      """from sales, users
        |where uid = k
        |group by k, nm
        |select k, nm, count(distinct amt) as s""".stripMargin
    fires(Optimization.DependentGroupKeys, q) shouldBe true
  }

  test("know the columns without NULLs from statistics and rows") {
    def source(name: String) = ParquetSource(name, dir.resolve(s"${name}.parquet").toString)
    source("users").noNulls("id") shouldBe true
    source("users").noNulls("k") shouldBe false
    source("full_users").noNulls("k") shouldBe true
    source("users").noNulls("no_such_column") shouldBe false
    val schema = Schema(IndexedSeq(Field("a", PType.Int64), Field("b", PType.Int64)))
    val batch  = Batch(
      Array(
        LongVec(PType.Int64, Array(1L, 2L), null),
        LongVec(PType.Int64, Array(1L, 0L), Array(false, true))
      ),
      2
    )
    val mem = MemTable("m", schema, Seq(batch))
    mem.noNulls("a") shouldBe true
    mem.noNulls("b") shouldBe false
  }

  test("know the columns without NULLs of a folder of files, some without the column") {
    val folder = dir.resolve("folder")
    Files.createDirectories(folder)
    Seq("users", "full_users").foreach(t =>
      Files.copy(
        dir.resolve(s"${t}.parquet"),
        folder.resolve(s"${t}.parquet"),
        StandardCopyOption.REPLACE_EXISTING
      )
    )
    val s = ParquetSource("folder", folder.toString)
    s.noNulls("id") shouldBe true
    s.noNulls("k") shouldBe false
  }

  test("generate benchmark tables without NULLs in their key columns") {
    val sources: Seq[TableSource] = TpchGen.sources(0.01) ++ TpcdsGen.sources(0.01)
    sources.foreach { t =>
      val mem = MemTable(t.name, t.schema, t.scan(ScanSpec()).toSeq)
      t.uniqueKeys
        .flatten
        .foreach { c =>
          t.noNulls(c) shouldBe true
          mem.noNulls(c) shouldBe true
        }
    }
  }

end EngineNullableKeysTest
