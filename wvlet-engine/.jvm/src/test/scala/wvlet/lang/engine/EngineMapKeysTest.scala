package wvlet.lang.engine

import wvlet.lang.engine.generated.DifferentialRunner
import wvlet.lang.engine.generated.KnownDifferences
import wvlet.uni.test.UniTest

/** The keys of maps, compared with DuckDB */
class EngineMapKeysTest extends UniTest:
  private val runner          = DifferentialRunner()
  override def afterAll: Unit = runner.close()

  private def results(q: String): (String, String) = runner.results(
    KnownDifferences.Entry(q, "", KnownDifferences.Language.Sql, q, "", "")
  )

  private def same(queries: String*): Unit =
    val wrong = queries.flatMap { q =>
      val (d, e) = results(q)
      Option.when(d != e || d.startsWith("error:"))(s"${q}\n  duckdb: ${d}\n  engine: ${e}")
    }
    wrong.mkString("\n") shouldBe ""

  private def fails(message: String, queries: String*): Unit =
    val wrong = queries.flatMap { q =>
      val (d, e) = results(q)
      Option.unless(d.startsWith("error:") && e.contains(message))(
        s"${q}\n  duckdb: ${d}\n  engine: ${e}"
      )
    }
    wrong.mkString("\n") shouldBe ""

  test("should refuse a map with a key twice or a NULL key") {
    fails(
      "must be unique",
      "select cardinality(map {k1: 1, k2: 2})::int as n from (values ('a', 'b'), ('c', 'c')) t(k1, k2)",
      "select cardinality(map {1: 1, 1.0: 2})::int as n",
      "select cardinality(map {k: 1, -k: 2})::int as n from (values (0.0::double)) t(k)",
      "select cardinality(map([k, k], [1, 2]))::int as n from (values ('nan'::double)) t(k)",
      "select cardinality(map([1, 1], [2, 3]))::int as n"
    )
    fails(
      "must not be NULL",
      "select cardinality(map {k: 1})::int as n from (values ('a'), (null)) t(k)",
      "select cardinality(map([null], [1]))::int as n"
    )
    same(
      "select cardinality(map {k1: 1, k2: 2})::int as n from (values ('a', 'b'), ('c', 'd')) t(k1, k2)",
      "select cardinality(map {})::int as n"
    )
  }

  test("should take NaN once in list_distinct") {
    same(
      "select len(list_distinct(['nan'::double, 'nan'::double, 1]))::int as n",
      "select len(list_distinct([0.0::double, '-0.0'::double, null]))::int as n"
    )
  }

end EngineMapKeysTest
