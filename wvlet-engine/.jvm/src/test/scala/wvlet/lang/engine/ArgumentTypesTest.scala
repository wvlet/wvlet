package wvlet.lang.engine

import wvlet.lang.engine.generated.DifferentialRunner
import wvlet.lang.engine.generated.KnownDifferences
import wvlet.uni.test.UniTest

/** Arguments of a type that a function or LIKE never takes fail, also when they are NULL */
class ArgumentTypesTest extends UniTest:
  private val runner          = DifferentialRunner()
  override def afterAll: Unit = runner.close()

  private def results(e: String): (String, String) = runner.results(
    KnownDifferences.Entry(e, "", KnownDifferences.Language.Sql, s"select ${e} x", "", "")
  )

  for (e, message) <- List(
      ("1 in (1) like 'true'", "LIKE needs text"),
      ("1 like '1'", "LIKE needs text"),
      ("'a' not like 1", "LIKE needs text"),
      ("'2024-01-01'::date like '2024%'", "LIKE needs text"),
      ("['a'] like 'a'", "LIKE needs text"),
      ("list_distinct(null::boolean)", "needs a list"),
      ("list_reverse(null::int)", "needs a list"),
      ("list_contains(null::int, 1)", "needs a list"),
      ("array_length(null::int)", "takes a list or a map"),
      ("cardinality(1)", "takes a list or a map")
    )
  do
    test(s"fail: ${e}") {
      val (duckdb, engine) = results(e)
      duckdb shouldContain "error"
      engine shouldContain "error"
      engine shouldContain message
    }

  for e <- List(
      "null like 'a'",
      "'ab' like null",
      "(['ab'])[1] like 'a%'",
      "'{\"a\": 1}'::json like '{%'",
      "list_distinct(null)",
      "list_distinct(case when true then null end)",
      "list_reverse(null::int[])",
      "list_contains(null::int[], 1)",
      "array_length(null)",
      "cardinality(map {1: 2})"
    )
  do
    test(s"accept: ${e}") {
      val (duckdb, engine) = results(e)
      duckdb shouldNotContain "error"
      // Without the types, as an untyped NULL has another name for its type in each engine
      def values(r: String) = r.substring(r.indexOf(": ") + 2)
      values(engine) shouldBe values(duckdb)
      engine shouldNotContain "error"
    }

end ArgumentTypesTest
