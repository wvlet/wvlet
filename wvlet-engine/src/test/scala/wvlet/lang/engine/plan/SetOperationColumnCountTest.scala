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
package wvlet.lang.engine.plan

import wvlet.lang.engine.BenchmarkQueries
import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.Context
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.lang.engine.WvletEngine
import wvlet.uni.test.UniTest

/** SQL files aren't checked by the typer, so the engine reports what no engine can run */
class SetOperationColumnCountTest extends UniTest:
  private val compiler = Compiler(
    CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv("."), dbType = DBType.Wvlet)
  )

  private def run(sql: String): Unit =
    val unit = CompilationUnit.fromSqlString(sql)
    val r    = compiler.compileSingleUnit(unit)
    r.reportAllErrors
    given Context = r.context
    val q = BenchmarkQueries.queryOf(unit).getOrElse(fail(s"No query: ${unit.executionPlan}"))
    WvletEngine().execute(GenSQL.expand(q, summon[Context]))

  test("report the operator and both column counts") {
    for op <- List("union all", "union", "intersect", "except") do
      val e = intercept[WvletLangException](run(s"select 1, 2 ${op} select 3"))
      e.getMessage shouldContain
        s"${op} needs the same number of columns on both sides, but got 2 and 1"
  }

end SetOperationColumnCountTest
