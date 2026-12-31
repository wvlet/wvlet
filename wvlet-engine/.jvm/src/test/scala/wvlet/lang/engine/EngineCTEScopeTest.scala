package wvlet.lang.engine

import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.uni.test.UniTest

/** A name means the CTE, table, or outer CTE that the WITH clauses around it say, as in DuckDB */
class EngineCTEScopeTest extends UniTest:
  private val options     = OptimizerOptions().withValidatePlans(true)
  private val conformance = EngineConformance.tpch(options)
  private val inlined     = EngineConformance.tpch(options.withDisabled(Optimization.ShareCTEs))

  override def afterAll: Unit =
    conformance.close()
    inlined.close()

  private val queries = Seq(
    "an outer CTE after a nested one of its name, in a union" -> """with a as (select 1 as x)
        |select x from (with a as (select 2 as x) select x from a) s union all select x from a""",
    "an outer CTE before and after a nested one of its name" -> """with a as (select 1 as x)
        |select x from a union all
        |select x from (with a as (select 2 as x) select x from a) s union all
        |select x from a""",
    "an outer CTE after a nested one of its name, in a join" -> """with a as (select 1 as x)
        |select s.x, a.x as y from (with a as (select 2 as x) select x from a) s, a""",
    "an outer CTE after a scalar subquery with one of its name" -> """with a as (select 1 as x)
        |select a.x, (with a as (select 2 as x) select max(x) from a) as y,
        |  (select max(x) from a) as z
        |from a""",
    "the CTE that a definition read where it was written" ->
      """with a as (select 1 as x), b as (select * from a)
        |select x from (with a as (select 2 as x) select * from b) s""",
    "the CTE that a definition read, twice" -> """with a as (select 1 as x), b as (select * from a)
        |select s.x, b.x as y from (with a as (select 2 as x) select b.x from b, a) s, b""",
    "a table that a later CTE hides from the rest of the query" ->
      """with a as (select count(*) as x from region), region as (select 2 as x)
        |select a.x, region.x as y from a, region""",
    "a table after a nested CTE of its name" ->
      """select count(*) as x from (with region as (select 5 as x) select x from region) s
        |union all select count(*) from region""",
    "a table beside a definition that has a nested CTE of its name" ->
      """with w as (with region as (select 5 as x) select x from region)
        |select w.x, r.r_name from w, region r""",
    "a CTE with column names around a nested one of its name" -> """with a(x, y) as (select 1, 3)
        |select s.x, a.y from (with a(x) as (select 2) select x from a) s, a"""
  )

  for
    (name, sql)    <- queries
    (mode, engine) <- Seq("shared" -> conformance, "inlined" -> inlined)
  do
    test(s"should read ${name} (${mode} CTEs)") {
      val r = engine.compareSql(sql.stripMargin)
      if !r.matched then
        fail(r.message)
      r.skipped shouldBe false
    }

end EngineCTEScopeTest
