package wvlet.lang.engine

import wvlet.lang.engine.generated.DifferentialRunner
import wvlet.lang.engine.generated.KnownDifferences
import wvlet.uni.test.UniTest

class EngineDateTruncTest extends UniTest:
  private val runner          = DifferentialRunner()
  override def afterAll: Unit = runner.close()

  test("should truncate a date to a unit below a day as a timestamp, as DuckDB does") {
    val dates = "(values (date '2024-01-05'), (date '1969-12-31'), (null)) t(d)"
    val wrong =
      for
        unit  <- Seq("hour", "minute", "second")
        query <- Seq(
          s"select date_trunc('${unit}', d) as x from ${dates}",
          s"select date_trunc('${unit}', date '2024-01-05') as x",
          s"select date_trunc('${unit}', d) + interval 30 minute as x from ${dates}",
          s"select date_trunc('${unit}', d) as x, count(*) as n from ${dates} where d >= date '2024-01-01' group by 1",
          s"select d, count(*) over (partition by date_trunc('${unit}', d)) as n from ${dates} where d >= date '2024-01-01'"
        )
        (d, e) = runner.results(
          KnownDifferences.Entry(query, "", KnownDifferences.Language.Sql, query, "", "")
        )
        if d != e || d.startsWith("error:")
      yield s"${query}\n  duckdb: ${d}\n  engine: ${e}"
    wrong.mkString("\n") shouldBe ""
  }

end EngineDateTruncTest
