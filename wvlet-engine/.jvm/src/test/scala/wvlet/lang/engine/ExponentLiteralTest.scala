package wvlet.lang.engine

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.engine.generated.DifferentialRunner
import wvlet.lang.engine.generated.KnownDifferences
import wvlet.uni.test.UniTest

/** An exponent makes a number a DOUBLE, in flow and SQL, on the engine and as SQL on DuckDB */
class ExponentLiteralTest extends UniTest:
  private val runner = DifferentialRunner()

  for e <- List(
      "2.5e1",
      "1E3",
      "1_0e2",
      "-1.5e-3",
      "0e0",
      "-0e0",
      "1e400",
      "1e-400",
      "99999999999999999999999999999999999999 + 2.5e1",
      "1e3 + 1.5",
      "1e3+1",
      "2.5e1-3",
      "1e-3+1",
      "7e0 / 2",
      "(1e3)::varchar",
      "(2.5e0)::int",
      "(3.5e0)::int",
      "(1.25e0)::decimal(5, 1)",
      "0.1e0 + 0.2e0",
      "round(2.5e0)",
      "9007199254740993e0"
    )
  do
    test(s"SQL: ${e}") {
      val (duckdb, engine) = runner.results(
        KnownDifferences.Entry(e, "", KnownDifferences.Language.Sql, s"select ${e} x", "", "")
      )
      duckdb shouldNotContain "error"
      engine.replaceFirst("^\\w+", "") shouldBe duckdb.replaceFirst("^\\w+", "")
    }

  end for

  for (flow, sql) <- List(
      ("2.5e1", "2.5e1"),
      ("1_0e2", "1e3"),
      ("1e3+1", "1001e0"),
      ("1e3d", "1e3"),
      ("1.5e1f", "1.5e1"),
      ("(2.5e1).to_string", "'25.0'"),
      ("99999999999999999999999999999999999999 + 2.5e1", "1e38"),
      ("0.1e0 + 0.2e0", "0.30000000000000004e0")
    )
  do
    test(s"flow: ${flow}") {
      val expected = FlowRows.duckdb(s"select ${sql}")
      FlowRows.engine(s"select ${flow} as x") shouldBe expected
      FlowRows.generated(s"select ${flow} as x") shouldBe expected
    }

  test("reject an exponent without digits, and a number as an ORDER BY key") {
    for sql <- List("select 2.5e x", "select 1e+", "select a from (values (1)) t(a) order by -1e0")
    do
      intercept[WvletLangException] {
        val unit   = CompilationUnit.fromSqlString(sql)
        val result = Compiler(CompilerOptions(workEnv = WorkEnv("."))).compileSingleUnit(unit)
        result.failureReport.headOption.foreach((_, e) => throw e)
      }.statusCode shouldBe StatusCode.SYNTAX_ERROR
  }

  override def afterAll: Unit = runner.close()

end ExponentLiteralTest
