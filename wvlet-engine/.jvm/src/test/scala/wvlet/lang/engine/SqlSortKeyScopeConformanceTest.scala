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
import wvlet.lang.engine.generated.DifferentialRunner
import wvlet.lang.engine.generated.DuckDB
import wvlet.lang.engine.generated.Ran
import wvlet.uni.test.UniTest

/**
  * The names in SQL's ORDER BY over a SELECT whose aliases hide input columns: an expression reads
  * the input column, and a bare name the alias. Rows are compared with DuckDB's, in order
  */
class SqlSortKeyScopeConformanceTest extends UniTest:

  private val t = "(values (1, 'a', 10), (3, 'b', 20), (2, 'a', 30), (4, NULL, NULL)) t(id, k, x)"

  private def onEngine(sql: String): List[Seq[Any]] =
    val unit = CompilationUnit.fromSqlString(sql)
    val r    = Compiler(
      CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv("."), dbType = DBType.Wvlet)
    ).compileSingleUnit(unit)
    r.failureReport.headOption.foreach((_, e) => throw e)
    val rel = GenSQL.expand(EngineTPCHBench.queryOf(unit).get, r.context)
    DifferentialRunner.engineRows(WvletEngine().execute(rel)(using r.context)).rows.toList

  test("return DuckDB's rows in order") {
    val conn = DuckDB.connect()
    try
      val failures = List(
        "SELECT id, -id AS x FROM t ORDER BY x + 0",
        "SELECT id, -id AS x FROM t ORDER BY -x, id",
        "SELECT id, -id AS x FROM t ORDER BY abs(x) DESC",
        "SELECT id, -id AS x FROM t ORDER BY x",
        "SELECT id, -id AS x FROM t ORDER BY (x)",
        "SELECT id, -id AS x FROM t ORDER BY t.x",
        "SELECT id, -id AS x FROM t ORDER BY row_number() OVER (ORDER BY x)",
        "SELECT id, -id AS x FROM t ORDER BY CASE WHEN x > 15 THEN 0 ELSE 1 END, id",
        "SELECT id, -id AS x, id * 2 AS d FROM t ORDER BY x % 4, d + 0",
        "SELECT id AS x, x AS id FROM t ORDER BY x + id DESC NULLS LAST LIMIT 2",
        "SELECT x + 1 AS x FROM t ORDER BY x + 1 DESC NULLS LAST",
        "SELECT k, -sum(x) AS x FROM t GROUP BY k ORDER BY sum(x) DESC NULLS LAST",
        "SELECT id, sum(x) OVER (ORDER BY id) AS x FROM t ORDER BY -x NULLS LAST",
        // A function and a table of an alias's name
        "SELECT id, abs(id) AS abs, -id AS x FROM t ORDER BY abs(x) NULLS LAST, id",
        "SELECT id, id * 2 AS t, -id AS x FROM t ORDER BY t.x + 0 NULLS LAST",
        "SELECT -id AS id, sum(x) AS x FROM t GROUP BY t.id ORDER BY id + 0",
        "SELECT k, -sum(x) AS x FROM t GROUP BY k QUALIFY count(*) OVER () > 1 ORDER BY sum(x) + 1 DESC NULLS LAST",
        "SELECT sum(x) AS x FROM t ORDER BY 1",
        "SELECT id, x FROM t ORDER BY x + 0 DESC NULLS LAST"
      ).flatMap { q =>
        val sql      = q.replace("FROM t", s"FROM ${t}")
        val expected =
          DifferentialRunner.duckdb(conn, sql, 10000) match
            case Ran.Ok(r) =>
              r.rows.toList
            case other =>
              fail(s"${other}: ${sql}")
        val actual = scala.util.Try(onEngine(sql))
        Option.when(!actual.toOption.contains(expected))(s"${q}\n${actual}\nexpected ${expected}")
      }
      if failures.nonEmpty then
        fail(failures.mkString("\n"))
    finally
      conn.close()
    end try
  }

end SqlSortKeyScopeConformanceTest
