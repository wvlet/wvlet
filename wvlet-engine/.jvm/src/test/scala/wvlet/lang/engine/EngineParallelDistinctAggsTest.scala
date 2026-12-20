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
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.uni.test.UniTest

/**
  * Global aggregations with DISTINCT aggregates run grouped by the DISTINCT arguments, in parallel,
  * then over the distinct rows (`parallel_distinct_aggs`), with the rows DuckDB returns
  */
class EngineParallelDistinctAggsTest extends UniTest:
  private val options     = OptimizerOptions().withValidatePlans(true)
  private val conformance = EngineConformance.tpch(options)
  private val off         = options.withDisabled(Optimization.ParallelDistinctAggs)
  private val disabled    = conformance.engine.withOptimizer(off)

  override def afterAll: Unit = conformance.close()

  private val compiler = Compiler(CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv(".")))

  /** The query matches DuckDB with the rewrite on and off; returns its plans with it on and off */
  private def check(query: String): (String, String) =
    val on = conformance.compareSql(query)
    on.matched shouldBe true
    on.message.startsWith("skipped") shouldBe false
    val unit      = CompilationUnit.fromSqlString(query)
    val r         = compiler.compileSingleUnit(unit)
    given Context = r.context
    val q         = EngineTPCHBench.queryOf(unit).getOrElse(fail(s"No query in ${query}"))
    val rel       = GenSQL.expand(q, summon[Context])
    conformance.compare(query, rel, target = disabled).matched shouldBe true
    val plan = conformance.engine.explain(rel)
    debug(plan)
    (plan, disabled.explain(rel))

  /** The number of aggregations in a plan */
  private def aggs(plan: String): Int = "HashAgg|PartitionedAgg".r.findAllIn(plan).size

  test("run count(distinct) with other aggregates grouped by the distinct value") {
    val (on, offPlan) = check("""select
        |  count(distinct l_partkey) as parts,
        |  count(*) as n,
        |  count(l_partkey) as c,
        |  sum(l_quantity) as q,
        |  avg(l_extendedprice) as p,
        |  min(l_shipdate) as first
        |from lineitem
        |""".stripMargin)
    (aggs(on) > aggs(offPlan)) shouldBe true
  }

  test("count each DISTINCT call's FILTER rows per distinct value") {
    check("""select
        |  count(distinct l_suppkey) filter (where l_quantity < 10) as a,
        |  count(distinct l_suppkey) filter (where l_quantity > 40) as b,
        |  sum(distinct l_suppkey) as c,
        |  count(l_suppkey) filter (where l_returnflag = 'R') as d,
        |  avg(l_quantity) filter (where l_quantity > 40) as e
        |from lineitem
        |""".stripMargin)
  }

  test("return 0 counts and NULL sums over no rows") {
    check("""select count(distinct l_partkey) as a, count(*) as n, sum(l_quantity) as q
        |from lineitem
        |where l_quantity < 0
        |""".stripMargin)
  }

  test("group by a nullable DISTINCT argument") {
    check("""select
        |  count(distinct case when l_quantity < 20 then null else l_quantity end) as a,
        |  count(distinct case when l_quantity < 20 then null else l_quantity end)
        |    filter (where l_linenumber = 1) as b,
        |  count(*) as n
        |from lineitem
        |""".stripMargin)
  }

  test("keep aggregates that don't split into partials on one aggregation") {
    val (on, offPlan) = check(
      """select count(distinct l_partkey) as a, count(distinct l_suppkey) as b
        |from lineitem
        |""".stripMargin
    )
    on shouldBe offPlan
  }

end EngineParallelDistinctAggsTest
