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

import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.Context
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.nio.file.Path
import java.sql.DriverManager
import scala.util.Using

/**
  * The SQL generated for a pipeline with window functions must return the rows of running it one
  * operator at a time, each step on DuckDB over the file the step before it wrote. The engine,
  * which runs the plan rather than the SQL, must return the same rows
  */
class WindowFoldingTest extends UniTest:
  Class.forName("org.duckdb.DuckDBDriver")

  private val dir      = Files.createTempDirectory("window-folding")
  private val conn     = DriverManager.getConnection("jdbc:duckdb:")
  private val compiler = Compiler(
    CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv(dir.toString))
  )

  private val engine = WvletEngine(baseDir = dir.toString)
  private val input  = dir.resolve("t.parquet")

  // Rows out of order, with a duplicate
  exec(s"""copy (select * from (values (4, 'a', 3), (1, 'b', 1), (3, 'a', 2), (2, 'b', 2),
          |  (6, 'a', 3), (5, 'c', 1), (8, 'c', 4), (7, 'b', 1), (7, 'b', 1)) as t(id, g, v))
          |to '${input}' (format parquet)""".stripMargin)

  override def afterAll: Unit =
    conn.close()
    Using.resource(Files.list(dir))(_.forEach(Files.delete(_)))
    Files.delete(dir)

  private def exec(sql: String): Unit = Using.resource(conn.createStatement())(_.execute(sql))

  // DuckDB's HUGEINT becomes a DOUBLE in Parquet
  private def text(v: Any): String = String.valueOf(v).stripSuffix(".0")

  private def rows(sql: String): List[String] =
    Using.resource(conn.createStatement()) { st =>
      val rs = st.executeQuery(sql)
      val n  = rs.getMetaData.getColumnCount
      Iterator
        .continually(rs)
        .takeWhile(_.next())
        .map(r => (1 to n).map(i => text(r.getObject(i))).mkString(","))
        .toList
    }

  private def compiled[A](query: String)(f: Context ?=> CompilationUnit => A): A =
    val unit      = CompilationUnit.fromWvletString(query)
    val r         = compiler.compileSingleUnit(unit)
    given Context = r.context
    f(unit)

  private def sqlOf(query: String): String =
    compiled(query)(u =>
      GenSQL.generateSQLFromRelation(EngineTPCHBench.queryOf(u).get, addHeader = false).sql
    )

  private def stepwise(ops: Seq[String]): List[String] =
    val last =
      ops
        .zipWithIndex
        .foldLeft(input) { case (in, (op, i)) =>
          val out = dir.resolve(s"step${i}.parquet")
          exec(s"copy (${sqlOf(s"from '${in}'\n${op}")}) to '${out}' (format parquet)")
          out
        }
    rows(s"select * from '${last}'")

  /**
    * Compare the rows of the pipeline `ops`, also by order if it is `ordered`
    * @param blocks
    *   the number of SELECT blocks the pipeline folds into
    */
  private def check(blocks: Int, ops: String*)(
      ordered: Boolean = false,
      onEngine: Boolean = true
  ): Unit =
    val query                                   = s"from '${input}'\n${ops.mkString("\n")}"
    val sql                                     = sqlOf(query)
    def arrange(rs: List[String]): List[String] =
      if ordered then
        rs
      else
        rs.sorted
    val expected                                       = arrange(stepwise(ops))
    def same(name: String, actual: List[String]): Unit =
      if arrange(actual) != expected then
        fail(s"${name}: ${ops.mkString(" | ")}\n${sql}\nexpected ${expected}\nactual   ${actual}")
    same("DuckDB", rows(sql))
    if onEngine then
      same(
        "engine",
        compiled(query)(u =>
          engine
            .execute(GenSQL.expand(EngineTPCHBench.queryOf(u).get, summon[Context]))
            .rows
            .map(_.map(text).mkString(","))
            .toList
        )
      )
    val actualBlocks = "\\bselect\\b".r.findAllIn(sql).size
    if actualBlocks != blocks then
      fail(s"expected ${blocks} SELECT blocks for ${ops.mkString(" | ")}, but got:\n${sql}")

  end check

  private val sum   = "select id, g, v, sum(v) over (partition by g) as s"
  private val lists = Seq(
    sum,
    "select id, g, v, v.lag over (order by id, g) as s",
    "select id, g, v, sum(v) over (partition by g) + 1 as s",
    "select *, count(*) over (partition by g) as s",
    "select distinct id, g, v, sum(v) over (partition by g) as s",
    "select id, g, v, if count(*) over (partition by g) > 3 then 1 else 0 as s",
    "select id, g, v, sql\"count(*) over (partition by g)\" as s",
    "add sum(v) over (partition by g) as s"
  )

  test("filter after a windowed select") {
    lists.foreach { list =>
      check(2, list, "where v > 1")()
      check(2, list, "where s > 3")()
      check(2, "where id > 1", list, "where v > 1")()
    }
    check(2, sum, "exclude s", "where v > 1")()
    check(2, sum, "rename s as z", "where v > 1")()
    check(2, "order by id", sum, "where v > 1")(ordered = true)
  }

  test("fold a filter on the columns that every window partitions by") {
    val two = s"${sum}, count(*) over (partition by v, g) as c"
    check(1, sum, "where g > 'a'")()
    check(1, two, "where g in ('a', 'b') and g is not null")()
    check(1, "add sum(v) over (partition by g) as s", "where g = 'b'")()
    check(1, "select distinct g, sum(v) over (partition by g) as s", "where g > 'a'")()
    check(2, two, "where v > 1")()
    check(2, two, "where g > 'a' and v > 1")()
    check(2, sum, "where 1 = 0")()
    // The filter reads another g than the window
    check(2, "select id, v as g, sum(v) over (partition by g) as s", "where g > 1")()
  }

  test("window over limited rows") {
    lists.foreach { list =>
      check(2, "order by id, v", "limit 4", list)()
      check(3, "order by id, v", "limit 6", list, "where v > 1")()
    }
    check(2, "order by id, v", "limit 6", sum, "where g = 'a'")()
    check(2, "order by id, v", "limit 4", "add row_number() over () as s")(ordered = true)
  }

  test("window that numbers sorted rows") {
    Seq(
      "row_number() over ()",
      "v.lag over ()",
      "v.first_value over (partition by g)",
      "sum(v) over (rows[,0])",
      "sql\"row_number() over ()\""
    ).foreach { w =>
      check(2, "order by id desc, g", s"select id, ${w} as s")()
      check(3, "order by id desc, g", s"select id, v, ${w} as s", "where v > 1")()
    }
    // These don't follow the order of their input
    check(1, "order by id desc", "select id, sum(v) over () as s")(ordered = true)
    check(1, "order by id desc", "select id, sum(v) over (partition by g) as s")(ordered = true)
    check(1, "order by id desc", "select id, sum(v) over (order by id) as s")()
  }

  // Trino, Snowflake, and Hive drop the ORDER BY of a subquery, so the windows carry the order
  private val trino = Compiler(
    CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv(dir.toString), dbType = DBType.Trino)
  )

  private def trinoSqlOf(query: String): String =
    val unit      = CompilationUnit.fromWvletString(query)
    val r         = trino.compileSingleUnit(unit)
    given Context = r.context
    GenSQL.generateSQLFromRelation(EngineTPCHBench.queryOf(unit).get, addHeader = false).sql

  test("number sorted rows where a subquery drops its order") {
    Seq(
      "row_number() over ()",
      "v.lag over ()",
      "v.first_value over (partition by g)",
      "v.last_value over (partition by g)",
      "sum(v) over (rows[,0])",
      "rank() over ()",
      "sum(v) over ()"
    ).foreach { w =>
      for ops <- Seq(
          Seq("order by id desc, g, v", s"select id, ${w} as s"),
          Seq("order by id desc, g, v", "where v > 1", s"select id, ${w} as s"),
          Seq("order by id desc, g, v", "limit 6", s"select id, ${w} as s")
        )
      do
        val sql      = trinoSqlOf(s"from '${input}'\n${ops.mkString("\n")}")
        val expected = stepwise(ops).sorted
        val actual   = rows(sql).sorted
        if actual != expected then
          fail(s"${ops.mkString(" | ")}\n${sql}\nexpected ${expected}\nactual   ${actual}")
    }
  }

  test("order by a window") {
    // The engine has no windows in sort keys
    def byWindow(blocks: Int, ops: String*): Unit =
      check(blocks, ops*)(ordered = true, onEngine = false)
    val key = "order by sum(v) over (partition by g) desc, id, v"
    byWindow(1, key)
    byWindow(1, key, "limit 3")
    byWindow(1, key, "select id, g")
    byWindow(1, "where v > 1", key)
    byWindow(2, key, "where v < 3")
    byWindow(2, "dedup", key)
    byWindow(2, "select distinct id, g, v", key)
    byWindow(2, "limit 3", key)
    byWindow(1, sum, key)
    // SQL requires the key of a SELECT DISTINCT to be in its select list
    byWindow(1, "select distinct v, sum(v) over () as s", "order by sum(v) over (), v")
  }

  test("order by a window over computed columns") {
    // The window reads the computed v, as running one operator at a time does
    check(2, "select id, g, 10 - v as v", "order by sum(v) over (partition by g), id")(ordered =
      true
    )
    check(1, "select id, g, v", "order by sum(v) over (partition by g), id")(ordered = true)
    check(
      2,
      "select id, g, 10 - v as v, row_number() over (order by id) as rn",
      "order by sum(v) over (partition by g), id"
    )(ordered = true)
  }

  test("keep the meaning of SQL's ORDER BY, whose windows read the input") {
    val sql = s"select id, g, 10 - v as v from '${input}' order by sum(v) over (partition by g), id"
    val expected  = rows(sql)
    val unit      = CompilationUnit.fromSqlString(sql)
    val r         = compiler.compileSingleUnit(unit)
    given Context = r.context
    val q         = EngineTPCHBench.queryOf(unit).get
    rows(GenSQL.generateSQLFromRelation(q, addHeader = false).sql) shouldBe expected
    engine
      .execute(GenSQL.expand(q, summon[Context]))
      .rows
      .map(_.map(text).mkString(","))
      .toList shouldBe expected
  }

  test("fold the operators that SQL evaluates after the window") {
    check(1, sum, "order by s, id")(ordered = true)
    check(1, sum, "order by id, v", "limit 3")(ordered = true)
    check(1, sum, "dedup")()
    check(1, "where v > 1", sum)()
    check(1, "select *, row_number() over (order by id) as s", "dedup")()
  }

  test("nest a window that SQL would evaluate late") {
    check(2, "dedup", sum)()
    check(2, "select distinct id, g, v", sum)()
    check(2, sum, "select distinct g, v")()
    check(2, sum, "group by g agg v.sum as t")()
    check(2, sum, "agg v.sum as t")()
    check(2, sum, "group by g where g > 'a' select g, count(*) as c")()
    check(2, sum, "count")()
    check(2, sum, "sample reservoir (100%)")()
    check(2, "sample reservoir (100%)", sum)()
    check(2, "group by g, id, v agg v.sum as n", sum)()
  }

  test("window over aggregated rows") {
    Seq(
      "group by g agg v.sum as t, sum(sum(v)) over () as s",
      "group by g select g, v.sum as t, rank() over (order by sum(v)) as s",
      "group by g where g > 'a' select g, v.sum as t, sum(sum(v)) over () as s"
    ).foreach { a =>
      check(1, a)()
      check(1, a, "order by s desc, g")(ordered = true)
      check(1, a, "order by g", "limit 1")(ordered = true)
      check(1, "where v > 1", a)()
      check(2, a, "where s > 1")()
      check(2, a, "where g > 'b'")()
      check(2, "order by id, v", "limit 4", a)()
    }
    check(1, "agg v.sum as t, sum(sum(v)) over () as s")()
    check(2, "agg v.sum as t, sum(sum(v)) over () as s", "where t > 100")()
  }

end WindowFoldingTest
