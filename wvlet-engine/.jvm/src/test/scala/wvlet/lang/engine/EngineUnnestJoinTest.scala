package wvlet.lang.engine

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.uni.test.UniTest

/** Joins with unnest(...) of a column of the left input follow their condition, or are refused */
class EngineUnnestJoinTest extends UniTest:
  private val conformance = EngineConformance.tpch(OptimizerOptions().withValidatePlans(true))

  override def afterAll: Unit = conformance.close()

  private def join(join: String): String =
    s"select t.id as a, u.* from (values (1, [1, 2]), (2, [5]), (3, [])) t(id, xs) ${join}"

  test("join the elements that an ON condition keeps") {
    for j <- Seq(
        "join unnest(t.xs) as u(x) on t.id = u.x",
        "join unnest(t.xs) as u(x) on true",
        "cross join unnest(t.xs) as u(x)",
        ", unnest(t.xs) as u(x)",
        "left join unnest(t.xs) as u(x) on true",
        // The call reads no column of the left input
        "join unnest([1, 5]) as u(id) using (id)",
        "left join unnest([1, 5]) as u(id) using (id)",
        "natural join unnest([1, 5]) as u(id)"
      )
    do
      conformance.assertSqlMatches(join(j))
  }

  for j <- Seq(
      "join unnest(t.xs) as u(id) using (id)",
      "left join unnest(t.xs) as u(id) using (id)",
      "natural join unnest(t.xs) as u(id)",
      "asof join unnest(t.xs) as u(id) on t.id >= u.id"
    )
  do
    test(s"refuse a condition that the engine can't follow: ${j}") {
      val e = intercept[WvletLangException](conformance.engineSqlRows(join(j)))
      e.statusCode shouldBe StatusCode.NOT_IMPLEMENTED
      e.getMessage shouldContain "with unnest(...)"
    }

end EngineUnnestJoinTest
