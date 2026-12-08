package wvlet.lang.engine

import wvlet.uni.test.UniTest

/** Duration literals (SQL's INTERVAL) evaluate as in DuckDB */
class EngineDurationTest extends UniTest:
  private val conformance     = EngineConformance(".", Nil, _ => ())
  override def afterAll: Unit = conformance.close()

  private def check(query: String): Unit =
    val r = conformance.compareQuery(query)
    if r.message.startsWith("skipped") || !r.matched then
      fail(s"${r.message}\n${query}")

  test("timestamp arithmetic with duration literals matches DuckDB") {
    check(
      "from [['2024-01-31 10:00:00'], ['2024-02-29 23:30:00'], [null]] as t(s)\n" +
        "select s, s.to_timestamp + '7 days':duration as a, " +
        "s.to_timestamp - '1 month':duration as b, s.to_timestamp + '2 years':duration as c, " +
        "s.to_timestamp + '6 hours':duration as d, s.to_timestamp - '30 minutes':duration as e"
    )
  }

  test("date arithmetic with duration literals matches DuckDB") {
    check(
      "from [['2024-01-31'], ['2024-02-29'], [null]] as t(s)\n" +
        "select s, s.to_date + '1 day':duration as a, s.to_date - '1 month':duration as b, " +
        "s.to_date + '2 years':duration as c, s.to_date + '6 hours':duration as d, " +
        "s.to_date - '30 minutes':duration as e, '2024-01-01':date + '1 day':duration as f"
    )
  }

  test("a date in a list of dates plus durations matches DuckDB") {
    check(
      "from [['2024-01-01'], ['2024-01-02'], [null]] as t(s)\n" +
        "select s, s.to_date in ('2024-01-01':date + '1 day':duration) as a, " +
        "s.to_date not in ('2024-01-01':date + '1 day':duration, " +
        "'2024-01-01':date + '36 hours':duration) as b, " +
        "s.to_date in ('2024-01-01':date + '1 hour':duration) as c, " +
        "s.to_date not in ('2024-01-01':date + '1 hour':duration) as d, " +
        "s.to_date in ('2024-01-01':date + '1 hour':duration, null) as e, " +
        "s.to_date not in ('2024-01-01':date + '1 day':duration, null) as f"
    )
  }

end EngineDurationTest
