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
package wvlet.lang.runner

import wvlet.lang.api.StatusCode
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.runner.connector.ConnectorProvider
import wvlet.uni.log.LogLevel
import wvlet.uni.test.UniTest

import scala.util.control.NonFatal

/** Tests of the error that a query ends with (`_.error`), on DuckDB and the engine */
class TestedErrorTest extends UniTest:

  private val workEnv = WorkEnv(".", logLevel = LogLevel.OFF)

  private def withExecutor[A](profile: Profile)(body: QueryExecutor => A): A =
    val provider = ConnectorProvider(workEnv)
    val executor = QueryExecutor(provider, profile, workEnv)
    try
      body(executor)
    finally
      executor.close()
      provider.close()

  private def runOn(executor: QueryExecutor, profile: Profile, query: String): QueryResult =
    val compiler = Compiler(
      CompilerOptions(sourceFolders = Nil, workEnv = workEnv, dbType = profile.defaultEngine.dbType)
    )
    val unit     = CompilationUnit.fromWvletString(query)
    val compiled = compiler.compileSingleUnit(unit)
    compiled.reportAllErrors
    executor.executeSingle(unit, compiled.context.withDebugRun(true))

  private def run(profile: Profile, query: String): QueryResult =
    withExecutor(profile)(runOn(_, profile, query))

  /** The error that a run ends with, returned or thrown */
  private def errorOf(profile: Profile, query: String): Option[String] =
    try
      run(profile, query).getError.map(_.getMessage)
    catch
      case NonFatal(e) =>
        Some(e.getMessage)

  for (name, profile) <- Seq(
      "DuckDB" -> Profile.defaultDuckDBProfile,
      "engine" -> WvletEngineProfiles.of()
    )
  do
    val bad = "from [['1'], ['x']] as t(a)\nselect a::int as b"

    def passes(query: String): Unit                 = errorOf(profile, query) shouldBe None
    def fails(query: String)(message: String): Unit =
      val e = errorOf(profile, query)
      e.isDefined shouldBe true
      e.get shouldContain message

    test(s"expect the error of a query: ${name}") {
      passes(s"${bad}\ntest _.error should contain 'ould not convert'")
      // Every test of a chain must hold
      passes(
        s"${bad}\ntest _.error should contain 'ould not convert'\ntest _.error should contain 'x'"
      )
      fails(s"${bad}\ntest _.error should contain 'other'")("did not contain")
    }

    test(s"fail when the query succeeds: ${name}") {
      fails("from [[1]] as t(a)\ntest _.error should contain 'x'")("succeeded")
      fails("from [[1]] as t(a)\nwhere a > 1\ntest _.error should contain 'x'")("succeeded")
    }

    test(s"fail the other tests of a failed query: ${name}") {
      val e = s"${bad}\ntest _.error should contain 'ould not convert'"
      for t <- Seq(
          "_.size should be 0",
          "_.rows should be []",
          "_.rows should not be [[1]]",
          "_.rows should not be exactly [[1]]",
          "_.columns should not contain 'a'",
          "_.output should not contain 'a'"
        )
      do
        fails(s"${e}\ntest ${t}")("The query failed")
    }

    test(s"reject tests that other errors would pass: ${name}") {
      for t <- Seq(
          "_.error should not contain 'zzz'",
          "_.error should not be 'zzz'",
          "_.error is not null",
          "_.error != 'zzz'",
          "_.error should contain ''",
          "_.error should contain ' '",
          "_.error should contain _.error",
          "'a' should be _.error"
        )
      do
        errorOf(profile, s"${bad}\ntest ${t}").isDefined shouldBe true
        errorOf(profile, s"from [[1]] as t(a)\ntest ${t}").isDefined shouldBe true
    }

    test(s"don't match the text of the query: ${name}") {
      fails(
        "from [['x']] as t(needle)\nselect needle::int as needle2\ntest _.error should contain 'needle2'"
      )("did not contain")
      fails("from [['x']] as t(a)\nselect a::int as b\ntest _.error should contain 'select'")(
        "did not contain"
      )
    }

    test(s"still fail the run for errors that aren't tested: ${name}") {
      fails(bad)("ould not convert")
      fails(s"${bad}\ntest _.size should be 2")("ould not convert")
      // The error of the first query isn't of the tested one
      fails(s"${bad}\n;\nfrom [[1]] as t(a)\ntest _.error should contain 'ould not convert'")(
        "ould not convert"
      )
      fails(s"from [[1]] as t(a)\ntest _.error should contain 'ould not convert'\n;\n${bad}")(
        "ould not convert"
      )
      // A test in the middle doesn't excuse the whole query
      fails(s"${bad}\ntest _.error should contain 'ould not convert'\nwhere b > 1")(
        "ould not convert"
      )
    }

    test(s"run the statements after an expected error: ${name}") {
      val e = s"${bad}\ntest _.error should contain 'ould not convert'"
      passes(s"${e}\n;\nfrom [[1]] as t(a)\ntest _.rows should be [[1]]")
      fails(s"${e}\n;\nfrom [[1]] as t(a)\ntest _.rows should be [[2]]")("was not equal to")
      fails(s"${e}\n;\nfrom [[1]] as t(a)\ntest _.error should contain 'ould not convert'")(
        "succeeded"
      )
      fails(s"${e}\n;\n${bad}")("ould not convert")
      // The session still works
      withExecutor(profile) { executor =>
        runOn(executor, profile, e).getError shouldBe None
        runOn(executor, profile, "from [[1]] as t(a)\ntest _.size should be 1").getError shouldBe
          None
      }
    }

    test(s"read past the displayed rows: ${name}") {
      passes("""from unnest(range(0, 5000)) as t(a)
          |select (if a < 4999 then '1' else 'x')::int as b
          |test _.error should contain 'ould not convert'""".stripMargin)
    }

    test(s"fail the run for an error in a debug block: ${name}") {
      fails(
        "from [['x']] as t(a)\ndebug { select a::int as b test _.error should contain 'other' }\nselect a"
      )("onvert")
    }

    test(s"don't expect errors that the runner's own split causes: ${name}") {
      fails("with p as { from [[1]] as t(a) }\nfrom p\ntest _.error should contain 'p'\nselect a")(
        "p"
      )
    }

    test(s"don't expect the error of a part whose statement succeeds: ${name}") {
      val part = "from [['1'], ['x']] as t(a)\nselect a, a::int as b"
      // Without the test, the filter runs before the cast
      passes(s"${part}\nwhere a = '1'")
      fails(s"${part}\ntest _.error should contain 'ould not convert'\nwhere a = '1'")(
        "ould not convert"
      )
    }

    test(s"don't expect errors of names and types: ${name}") {
      for q <- Seq(
          "from no_such_table",
          "from [[1]] as t(a)\nselect no_such_function(a) as b",
          "from [[1]] as t(a)\nselect a.no_such() as b"
        )
      do
        fails(s"${q}\ntest _.error should contain 'no_such'")("no_such")
    }

  end for

  test("expect the engine's value errors") {
    val engine = WvletEngineProfiles.of()
    for (q, text) <- Seq(
        ("from [['99999999999999999999']] as t(a)\nselect a::long as b", "out of the range"),
        ("from [[21]] as t(a)\nselect factorial(a) as b", "out of range"),
        ("from [['x']] as t(a)\nselect strptime(a, '%Y') as b", "Could not parse"),
        ("from [[9223372036854775807]] as t(a)\nselect a + 1 as b", "out of the range")
      )
    do
      (q, errorOf(engine, s"${q}\ntest _.error should contain '${text}'")) shouldBe (q, None)
    errorOf(
      engine,
      "from [[1]] as t(a)\nselect a.`out of the range`() as b\ntest _.error should contain 'out of'"
    ).isDefined shouldBe true
  }

  test("expect only errors that values cause") {
    import TestedError.Sent
    import TestedError.isDataError
    def jdbc(msg: String)   = java.sql.SQLException(msg)
    def native(msg: String) = StatusCode
      .NOT_IMPLEMENTED
      .newException(s"duckdb_query failed: ${msg}")
    for e <- Seq(jdbc, native) do
      for k <- Seq("Conversion", "Invalid Input", "Out of Range", "Constraint") do
        isDataError(Sent.Database, e(s"${k} Error: x")) shouldBe true
      for m <- Seq(
          "INTERRUPT Error: Interrupted!",
          "Out of Memory Error: x",
          "INTERNAL Error: x",
          "Not implemented Error: x",
          "Catalog Error: x",
          "Binder Error: x",
          "Parser Error: x",
          "IO Error: x",
          "Connection Error: x",
          "Invalid Input Error: closed pending query result\nError: INTERRUPT Error: Interrupted!",
          ""
        )
      do
        isDataError(Sent.Database, e(m)) shouldBe false
    isDataError(
      Sent.Database,
      StatusCode.QUERY_EXECUTION_FAILURE.newException("Trino query failed: x")
    ) shouldBe false
    StatusCode
      .values
      .filter(_ != StatusCode.INVALID_ARGUMENT)
      .foreach { c =>
        isDataError(Sent.Engine, c.newException("Could not convert 'x' to long")) shouldBe false
      }
    def engine(msg: String) = isDataError(
      Sent.Engine,
      StatusCode.INVALID_ARGUMENT.newException(msg)
    )
    engine("Could not convert 'x' to long") shouldBe true
    engine("Integer overflow: 1") shouldBe true
    engine("Unknown field or function 'Could not convert'") shouldBe false
    engine("x") shouldBe false
    engine("Unknown field or function 'out of the range' for a value") shouldBe false
    // The values in a message aren't kinds of errors
    isDataError(
      Sent.Database,
      jdbc("Conversion Error: Could not convert string 'IO Error'")
    ) shouldBe true
    isDataError(Sent.Engine, IllegalStateException("x")) shouldBe false
    isDataError(Sent.Database, RuntimeException()) shouldBe false
  }

  test("don't expect an error of preparing a query after an earlier expected one") {
    val profile  = Profile.defaultDuckDBProfile
    var prepare  = false
    val provider = ConnectorProvider(workEnv)
    val executor =
      new QueryExecutor(provider, profile, workEnv):
        override protected def executeQuery(plan: wvlet.lang.model.plan.LogicalPlan)(using
            wvlet.lang.compiler.Context
        ): QueryResult =
          if prepare then
            throw StatusCode.INVALID_ARGUMENT.newException("Could not convert")
          else
            super.executeQuery(plan)
    val q =
      "from [['x']] as t(a)\nselect a::int as b\ntest _.error should contain 'ould not convert'"
    runOn(executor, profile, q).getError shouldBe None
    prepare = true
    intercept[wvlet.lang.api.WvletLangException] {
      runOn(executor, profile, q)
    }
    executor.close()
    provider.close()
  }

  test("take the diagnosis from a message") {
    def text(msg: String) = TestedError.textOf(StatusCode.SYNTAX_ERROR.newException(msg))
    text("Conversion Error: a\n\nLINE 1: select needle\n  ^\n[sql]\nselect needle") shouldBe
      "Conversion Error: a"
    text("duckdb_query failed: Conversion Error: a") shouldBe "Conversion Error: a"
    text("a\n[sql]\nselect needle") shouldBe "a"
    text("[INVALID_ARGUMENT] a") shouldBe "a"
    TestedError.textOf(RuntimeException()) shouldBe ""
  }

end TestedErrorTest
