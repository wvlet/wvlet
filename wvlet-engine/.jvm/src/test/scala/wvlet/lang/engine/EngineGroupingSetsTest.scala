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
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.model.plan.Relation
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.lang.engine.generated.DifferentialRunner
import wvlet.lang.engine.generated.KnownDifferences
import wvlet.uni.test.UniTest

/** ROLLUP / CUBE / grouping() queries on the engine must return the same rows as DuckDB */
class EngineGroupingSetsTest extends UniTest:
  private val conformance = EngineConformance(
    "wvlet-engine/.jvm/src/test/resources/engine-spec/grouping-sets",
    Nil,
    _ => (),
    OptimizerOptions().withValidatePlans(true)
  )

  // One aggregation per grouping set over the whole input, as without `chain_grouping_sets`
  private val unchained = EngineConformance(
    "wvlet-engine/.jvm/src/test/resources/engine-spec/grouping-sets",
    Nil,
    _ => (),
    OptimizerOptions().withValidatePlans(true).withDisabled(Optimization.ChainGroupingSets)
  )

  private val runner = DifferentialRunner()

  override def afterAll: Unit =
    conformance.close()
    unchained.close()
    runner.close()

  private val expectedQueries = Map("rollup.wv" -> 8, "chained.wv" -> 6)

  for
    (c, label) <- Seq(conformance -> "", unchained -> " without chain_grouping_sets")
    unit       <- c.units
  do
    test(s"${unit.sourceFile.fileName}${label}") {
      val results = c.run(unit)
      results.size shouldBe expectedQueries(unit.sourceFile.fileName)
      results.foreach { r =>
        debug(s"${r.name}: ${r.message}")
        if !r.matched || r.message.startsWith("skipped") then
          fail(s"${r.name}: ${r.message}")
      }
    }

  test("group each grouping set by its non-constant keys only") {
    val compiler = Compiler(CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv(".")))
    val unit     = CompilationUnit.fromWvletString("""from 'spec/tpch/data/lineitem.parquet'
        |group by rollup(l_returnflag, l_linestatus)
        |select l_returnflag, l_linestatus, cnt = _.count""".stripMargin)
    val r         = compiler.compileSingleUnit(unit)
    given Context = r.context
    val q         = EngineTPCHBench.queryOf(unit).getOrElse(fail("No query"))
    val plan      = WvletEngine().explain(q)
    debug(plan)
    // The NULL keys outside a set and the grouping id are added after aggregating
    """Agg[^\n]*keys=\[[^\]]*lit\(""".r.findFirstIn(plan) shouldBe None
    plan shouldContain "lit(null:string)"
  }

  test("GROUP BY DISTINCT drops duplicate grouping sets") {
    val compiler = Compiler(CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv(".")))
    def compiled(groupBy: String): (Relation, Context) =
      val unit = CompilationUnit.fromSqlString(
        s"select l_returnflag, count(*) as c from 'spec/tpch/data/lineitem.parquet' ${groupBy}"
      )
      val r = compiler.compileSingleUnit(unit)
      (EngineTPCHBench.queryOf(unit).getOrElse(fail("No query")), r.context)
    // ROLLUP(a) twice gives the sets (a), (a), (a), (); DISTINCT keeps (a), (), as ROLLUP(a)
    val (expected, expectedCtx) = compiled("group by rollup(l_returnflag)")
    val (q, ctx)  = compiled("group by distinct rollup(l_returnflag), rollup(l_returnflag)")
    val reference = conformance.referenceOf(expected)(using expectedCtx)
    val r         =
      conformance.compareTo(reference, "group by distinct")(
        conformance.engine.execute(q)(using ctx)
      )
    if !r.matched || r.message.startsWith("skipped") then
      fail(r.message)
  }

  test("keep keys apart that bind to the same expression, as DuckDB does") {
    Seq(
      "select x, x::integer, grouping(x, x::integer), count(*) " +
        "from (values (1, 10), (1, 20), (null, 5), (2, null), (2, null)) t(x, y) " +
        "group by grouping sets ((x), (x::integer), (), (x))",
      "select grouping(1 + 1, 2 + 0), count(*) from (values (1), (2)) t(x) " +
        "group by grouping sets ((1 + 1), (2 + 0), ())",
      "select 1, x, grouping(x), count(*) from (values (1), (2)) t(x) " +
        "group by grouping sets ((1), (x), ())",
      "select t.x, x, grouping(t.x, x), count(*) from (values (1), (2)) t(x) group by rollup (x)"
    ).foreach { q =>
      val (duckdb, engine) = runner.results(
        KnownDifferences.Entry("", "", KnownDifferences.Language.Sql, q, "", "")
      )
      engine shouldBe duckdb
    }
  }

end EngineGroupingSetsTest
