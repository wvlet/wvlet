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
  * A SQL aggregate after `group by` (`max(s)`) has the type of the column's values, so that its
  * methods are those of the values, on the engine and as generated SQL
  */
class GroupedSqlAggregateTest extends UniTest:

  private val rows =
    "from [['a', 4, 'x', [1, 2]], ['a', 9, 'y', [3]], ['b', 1, 'z', [4]]] as t(k, n, s, xs)\ngroup by k\n"

  private val cte =
    "with t(k, n, s, xs) as (values ('a', 4, 'x', [1, 2]), ('a', 9, 'y', [3]), ('b', 1, 'z', [4])) "

  private def compiled(flow: String, db: DBType): (CompilationUnit, Context) =
    val unit = CompilationUnit.fromWvletString(rows + flow)
    val r    = Compiler(CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv("."), dbType = db))
      .compileSingleUnit(unit)
    r.failureReport.headOption.foreach((_, e) => throw e)
    (unit, r.context)

  private def duckdb(sql: String): List[String] =
    val conn = DuckDB.connect()
    try
      DifferentialRunner.duckdb(conn, sql, 10000) match
        case Ran.Ok(r) =>
          r.rows.map(_.mkString(",")).sorted.toList
        case other =>
          throw IllegalStateException(s"${other}\n${sql}")
    finally conn.close()

  private def engine(flow: String): List[String] =
    val (unit, context) = compiled(flow, DBType.Wvlet)
    given Context       = context
    val q               = EngineTPCHBench.queryOf(unit).get
    DifferentialRunner
      .engineRows(WvletEngine().execute(GenSQL.expand(q, context)))
      .rows
      .map(_.mkString(","))
      .sorted
      .toList

  private def generated(flow: String): List[String] =
    val (unit, context) = compiled(flow, DBType.DuckDB)
    duckdb(GenSQL.generateSQL(unit)(using context))

  for (flow, sql) <- List(
      "agg max(s).concat('z') as c"       -> "select k, max(s) || 'z' as c from t group by k",
      "agg any_value(k).concat('z') as c" -> "select k, k || 'z' as c from t group by k",
      "agg max(s).upper as c"             -> "select k, upper(max(s)) as c from t group by k",
      "agg max(n).abs as c"               -> "select k, abs(max(n)) as c from t group by k",
      "agg max(xs).size as c"             -> "select k, len(max(xs)) as c from t group by k"
    )
  do
    test(s"return DuckDB's rows for ${flow}") {
      val expected = duckdb(cte + sql)
      engine(flow) shouldBe expected
      generated(flow) shouldBe expected
    }

end GroupedSqlAggregateTest
