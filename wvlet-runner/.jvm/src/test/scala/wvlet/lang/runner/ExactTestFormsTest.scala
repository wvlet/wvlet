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

import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.runner.connector.ConnectorProvider
import wvlet.uni.log.LogLevel
import wvlet.uni.test.UniTest

/** Wrong expectations fail in the exact and unordered test forms, on DuckDB and the engine */
class ExactTestFormsTest extends UniTest:

  private def failures(profile: Profile, query: String): List[String] =
    val workEnv  = WorkEnv(".", logLevel = LogLevel.OFF)
    val compiler = Compiler(
      CompilerOptions(sourceFolders = Nil, workEnv = workEnv, dbType = profile.defaultEngine.dbType)
    )
    val unit     = CompilationUnit.fromWvletString(query)
    val compiled = compiler.compileSingleUnit(unit)
    compiled.reportAllErrors
    val provider = ConnectorProvider(workEnv)
    val executor = QueryExecutor(provider, profile, workEnv)
    try
      def collect(r: QueryResult): List[QueryResult] =
        r match
          case l: QueryResultList =>
            l.list.toList.flatMap(collect)
          case p: PlanResult =>
            collect(p.result)
          case other =>
            List(other)
      val tests = collect(executor.executeSingle(unit, compiled.context.withDebugRun(true))).filter(
        _.isTest
      )
      tests.size shouldBe 1
      tests.collect { case f: TestFailure =>
        f.msg
      }
    finally
      executor.close()
      provider.close()

  end failures

  for (name, profile) <- Seq(
      "DuckDB" -> Profile.defaultDuckDBProfile,
      "engine" -> WvletEngineProfiles.of()
    )
  do
    def fails(query: String)(message: String): Unit =
      val f = failures(profile, query)
      f.size shouldBe 1
      f.head shouldContain message

    test(s"read a field of a for-loop row that a val or a parameter names: ${name}") {
      failures(
        profile,
        "val amount = 100\nfor p in (from [[1, 2]] as r(id, amount)) {\n  from [[2], [100]] as t(v)\n  where v = p.amount\n  test _.rows should be exactly [[2]]\n}"
      ) shouldBe Nil
      failures(
        profile,
        "model m(a: any) = { from [[1, 5], [2, 6]] as t(id, v) where id = p.a select a }\nval p = {a: 1, v: 2}\nfrom m(v)\ntest _.rows should be exactly [[5]]"
      ) shouldBe Nil
    }

    test(s"fail on other values: ${name}") {
      fails("from [['1']] as t(a)\ntest _.rows should be exactly [[1]]")("was not exactly")
      fails("from [['true']] as t(a)\ntest _.rows should be exactly [[true]]")("was not exactly")
      fails("from [[1]] as t(a)\nselect a::double as b\ntest _.rows should be exactly [[1]]")(
        "was not exactly"
      )
      fails(
        "from [[1]] as t(a)\nselect '-0.0'::double as b\ntest _.rows should be exactly [[0.0::double]]"
      )("was not exactly")
      fails(
        "from [[1]] as t(a)\nselect 'NaN'::double as b\ntest _.rows should not be exactly [['NaN'::double]]"
      )("are the same")
      fails("from [[1], [2]] as t(a)\ntest _.rows should be exactly [[2], [1]]")("was not exactly")
      fails("from [[1]] as t(a)\ntest _.rows should be exactly [[1, 2]]")("was not exactly")
    }

    test(s"fail on other rows in any order: ${name}") {
      fails("from [[1], [1]] as t(a)\ntest _.rows should be {[1]}")("1 unexpected")
      fails("from [[1]] as t(a)\ntest _.rows should be exactly {[1], [1], [1]}")(
        "missing: [1] (2 times)"
      )
      fails("from [[1], [2]] as t(a)\ntest _.rows should not be {[2], [1]}")("are the same")
      fails("from [[1]] as t(a)\ntest _.columns should be {['a']}")("only _.rows")
      fails("from [[1]] as t(a)\ntest _.columns should be exactly ['a']")("only _.rows")
    }

    test(s"fail both ways on what isn't known: ${name}") {
      for op <- Seq("should be exactly", "should not be exactly") do
        fails(s"from [[1]] as t(a)\nselect {a: 1} as s\ntest _.rows ${op} [[1]]")(
          "can't be compared exactly"
        )
    }

    test(s"compare wide integers: ${name}") {
      failures(
        profile,
        "from [[1]] as t(a)\nselect (-9223372036854775807 - 1)::long as f\ntest _.rows should be exactly [[-9223372036854775808]]"
      ) shouldBe Nil
    }

    test(s"compare the types: ${name}") {
      fails("from [['a']] as t(s)\ntest _.types should be ['int']")("was not equal to")
    }

  end for

  // The engine doesn't round a cast to float to 32 bits
  test("compare floats on DuckDB") {
    failures(
      Profile.defaultDuckDBProfile,
      "from [[1]] as t(a)\nselect 0.1::float as f\ntest _.rows should be exactly [[0.1::float]]"
    ) shouldBe Nil
  }

  test("compare lists on DuckDB") {
    val q = "from [[1]] as t(a)\nselect [1, 2] as l, ['a'] as s\ntest _.rows"
    failures(Profile.defaultDuckDBProfile, s"${q} should be exactly [[[1, 2], ['a']]]") shouldBe Nil
    failures(Profile.defaultDuckDBProfile, s"${q} should be exactly [[[2, 1], ['a']]]")
      .head shouldContain "was not exactly"
  }

end ExactTestFormsTest
