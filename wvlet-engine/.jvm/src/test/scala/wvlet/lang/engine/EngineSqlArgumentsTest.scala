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
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.lang.model.plan.Relation
import wvlet.uni.test.UniTest

/** NULL comparisons, is true, trim, and argument names of .sql input on the engine */
class EngineSqlArgumentsTest extends UniTest:
  private val conformance = EngineConformance.tpch(OptimizerOptions().withValidatePlans(true))

  override def afterAll: Unit = conformance.close()

  private def sql(q: String)(body: Context ?=> Relation => Unit): Unit =
    val unit     = CompilationUnit(SourceFile.fromString("q.sql", q))
    val compiler = Compiler(
      CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv("."), dbType = DBType.Wvlet)
    )
    val r         = compiler.compileSingleUnit(unit)
    given Context = r.context
    body(EngineTPCHBench.queryOf(unit).getOrElse(fail(s"No query in ${q}")))

  // SqlArgumentComparisonTest checks the SQL generated for these against DuckDB
  for q <- Seq(
      "select n_name = null as a, n_name <> null as b, null = n_name as c from nation",
      "select count(*) as c from nation where n_name = null",
      "select count(*) as c from nation where not (n_name <> null)",
      "select count(*) as c from nation n join region r on n.n_regionkey = r.r_regionkey and r.r_name = null",
      "select count(*) as c from nation n left join region r on r.r_name = null",
      "select n_name from nation where not exists (select 1 from region where r_regionkey = n_regionkey and r_name = null)",
      "select case when n_name = null then 1 else 2 end as c from nation",
      "select trim(n_name, 'AEIOU') as a, trim('A' from n_name) as b from nation"
    )
  do
    test(s"return DuckDB's rows for ${q}") {
      sql(q) { rel =>
        val result =
          try
            conformance.compare(q, rel)
          catch
            case e: Exception =>
              fail(s"${e.getMessage}\n${q}")
        if !result.matched || result.message.startsWith("skipped") then
          fail(s"${result.message}\n${q}")
      }
    }

  // SqlIsTrueTest checks the SQL generated for these against DuckDB
  for c <- Seq("is true", "is not true", "is false", "is not false") do
    for q <- Seq(
        s"select n_name, (r_regionkey = 1) ${c} as c from nation left join region on n_regionkey = r_regionkey and r_regionkey < 3",
        s"select n_name from nation left join region on n_regionkey = r_regionkey and r_regionkey < 3 where (r_regionkey = 1) ${c}",
        s"select count_if((r_regionkey = 1) ${c}) as c from nation left join region on n_regionkey = r_regionkey and r_regionkey < 3",
        s"select n_name from nation where (select r_name = 'ASIA' from region where r_regionkey = n_regionkey and r_regionkey < 3) ${c}"
      )
    do
      test(s"return DuckDB's rows for ${q}") {
        sql(q) { rel =>
          val result = conformance.compare(q, rel)
          if !result.matched || result.message.startsWith("skipped") then
            fail(s"${result.message}\n${q}")
        }
      }

  for q <- Seq(
      "select upper(s => n_name) from nation",
      "select sum(x := n_nationkey) from nation",
      "select lag(x => n_nationkey) over (order by n_nationkey) from nation"
    )
  do
    test(s"reject the argument name of ${q}") {
      sql(q) { rel =>
        intercept[Exception] {
          conformance.engine.execute(rel)
        }.getMessage shouldContain "have no argument named"
      }
    }

end EngineSqlArgumentsTest
