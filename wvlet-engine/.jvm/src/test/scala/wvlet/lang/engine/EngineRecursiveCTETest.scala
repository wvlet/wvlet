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

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.*
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.uni.test.UniTest

class EngineRecursiveCTETest extends UniTest:
  private val compiler = Compiler(CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv(".")))

  private val engines = Seq(
    "shared CTEs"  -> WvletEngine(),
    "inlined CTEs" ->
      WvletEngine(optimizer = OptimizerOptions().withDisabled(Optimization.ShareCTEs))
  )

  private def rows(e: WvletEngine, sql: String): Seq[Seq[Any]] =
    val unit           = CompilationUnit.fromSqlString(sql)
    val r              = compiler.compileSingleUnit(unit)
    given ctx: Context = r.context
    e.execute(EngineTPCHBench.queryOf(unit).getOrElse(fail("No query"))).rows.toSeq

  for
    (name, engine) <- engines
    sql            <- Seq(
      "with recursive t(n) as (select 1 union all select n + 1 from t where n < 5) select * from t",
      "with recursive t as (select 1 as n union all select n + 1 from t) select n from t union all select n from t",
      "with recursive x as (select n from y), y as (select n from x) select * from x",
      "with a as (select x from a) select * from a",
      "with recursive t(n) as (select 1 union all select n + 1 from t) select 1 as a order by (select max(n) from t)"
    )
  do
    test(s"should report a CTE that reads itself (${name}): ${sql}") {
      val e = intercept[WvletLangException](rows(engine, sql))
      e.statusCode shouldBe StatusCode.NOT_IMPLEMENTED
      e.getMessage shouldContain "recursive CTEs are not supported"
    }

  for (name, engine) <- engines do
    test(s"should read a CTE several times and from other CTEs (${name})") {
      rows(
        engine,
        "with a as (select 1 as x), b as (select x + 1 as x from a) select x from a union all select b.x from b, b c"
      ).map(_.head.toString).sorted shouldBe Seq("1", "2")
      rows(engine, "with recursive a(n) as (select 1) select n from a").size shouldBe 1
    }

end EngineRecursiveCTETest
