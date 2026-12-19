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
package wvlet.lang.compiler.fusion

import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.analyzer.duckdb.DuckDB
import wvlet.lang.compiler.analyzer.duckdb.DuckDBSqlConnector
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.lang.compiler.codegen.WvletGenerator
import wvlet.lang.compiler.query.QueryProgressMonitor
import wvlet.uni.test.UniTest

/**
  * Run every query and its rewrite over an extracted model on DuckDB, and compare their rows. The
  * data has NULLs in filter and key columns, and groups that only one query's filter keeps.
  */
class ModelExtractionDuckDBTest extends UniTest:
  private given QueryProgressMonitor = QueryProgressMonitor.noOp

  private val setup = List(
    """create table t as select * from (values
      |  (1, 10, 1, 5, 'x'), (1, 20, 2, 1, 'x'), (2, null, 1, 4, 'y'), (2, 5, null, 7, 'x'),
      |  (3, 7, 3, null, 'x'), (null, 3, 1, 9, 'y'), (4, 8, 2, 2, 'y')
      |) as v(a, b, c, d, e)""".stripMargin,
    """create table s as select * from (values
      |  (1, 100, 1.5), (2, 200, 2.5), (1, 300, null), (3, 400, 4.0), (9, 500, 1.0)
      |) as v(dk, i, p)""".stripMargin,
    """create table d as select * from (values
      |  (1, 2000, 12, 'd1'), (2, 2001, 12, 'd2'), (3, 2000, 1, 'd3')
      |) as v(k, y, m, dt)""".stripMargin
  )

  private val inputs = List(
    // Grouped, with different filters: masks and group counts
    ExtractionInput(
      "g1.sql",
      "select a, sum(b) as s, count(*) as n from t where c = 1 group by a",
      true
    ),
    ExtractionInput(
      "g2.sql",
      "select a, max(b) as m, count(b) as nb from t where d > 3 group by a",
      true
    ),
    ExtractionInput(
      "g3.wv",
      "from t where e = 'y' group by a agg b.avg as avg_b, _.count as cnt",
      false
    ),
    ExtractionInput(
      "g4.sql",
      "select a as k, count_if(b > 5) as big from t as x where x.c = 2 group by 1 having count(*) > 0 order by k limit 3",
      true
    ),
    // Over all rows
    ExtractionInput(
      "s1.sql",
      "select count(*) as c1, avg(b) as a1 from t where c between 1 and 1",
      true
    ),
    ExtractionInput(
      "s2.sql",
      "select count(*) as c2, min(d) as m2 from t where c between 2 and 3",
      true
    ),
    // Over joined tables
    ExtractionInput(
      "j1.sql",
      "select d.y, sum(s.p) as total from s join d on s.dk = d.k where d.y = 2000 group by d.y",
      true
    ),
    ExtractionInput(
      "j2.wv",
      "from s as x join d as z on x.dk = z.k where z.m = 12 select x.i, z.dt",
      false
    ),
    ExtractionInput("j3.sql", "select s.i, d.m from s join d on s.dk = d.k order by s.i desc", true)
  )

  private def compile(wv: String): String =
    val compiler = Compiler(CompilerOptions(workEnv = WorkEnv("."), dbType = DBType.DuckDB))
    val unit     = CompilationUnit.fromWvletString(wv)
    val result   = compiler.compileSingleUnit(unit)
    result.reportAllErrors
    GenSQL.generateSQL(unit)(using result.context)

  private def rows(conn: DuckDBSqlConnector, sql: String): List[String] =
    conn.execute(sql).rows.map(_.values.map(_.getOrElse("NULL")).mkString("|")).toList.sorted

  test("return the same rows from each query and its rewrite") {
    if !DuckDB.canExecute then
      ignore("DuckDB is not available on this platform")
    val report = ModelExtractor.extract(inputs)
    debug(report.render)
    report.models.map(_.kind).toSet shouldBe Set(FusionKind.Aggregate, FusionKind.Rows)
    report.models.flatMap(_.queries).size shouldBe inputs.size

    val conn = DuckDBSqlConnector.withNewSession()
    try
      setup.foreach(conn.execute)
      val gen = WvletGenerator()
      for
        m <- report.models
        q <- m.queries
      do
        val input    = inputs.find(_.name == q.block.source.name).get
        val original =
          if input.isSQL then
            input.text
          else
            compile(input.text)
        val rewritten = compile(s"${gen.print(m.modelDef)}\n\n${gen.print(q.rewritten)}")
        val expected  = rows(conn, original)
        expected.nonEmpty shouldBe true
        if rows(conn, rewritten) != expected then
          fail(
            s"${input.name} differs through ${m
                .name}:\n${rewritten}\nexpected ${expected}, got ${rows(conn, rewritten)}"
          )
    finally
      conn.close()
  }

end ModelExtractionDuckDBTest
