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
import wvlet.uni.test.UniTest

/**
  * Run-time checks of for-loops that spec/basic cannot express: tables named by interpolation are
  * only known at run time, so reading them back in a spec would count as untyped plans in
  * TyperCoverageCheck
  */
class ForLoopRunnerTest extends UniTest:
  private val workEnv             = WorkEnv(path = ".", logLevel = logger.getLogLevel)
  private val profile             = Profile.defaultDuckDBProfile
  private val dbConnectorProvider = ConnectorProvider(workEnv)
  private val queryExecutor       = QueryExecutor(dbConnectorProvider, profile, workEnv)

  override def afterAll: Unit =
    queryExecutor.close()
    dbConnectorProvider.close()

  private def run(query: String): QueryResult =
    val compiler = Compiler(CompilerOptions(workEnv = workEnv))
    compiler.setDefaultCatalog(queryExecutor.getDBConnector(profile).getCatalog("memory", "main"))
    val unit          = CompilationUnit.fromWvletString(query)
    val compileResult = compiler.compileSingleUnit(unit)
    val result        = queryExecutor.executeSingle(unit, compileResult.context)
    result.getError.foreach(e => throw e)
    result

  private def lastRows(result: QueryResult): List[List[String]] =
    def tables(r: QueryResult): List[TableRows] =
      r match
        case l: QueryResultList =>
          l.list.toList.flatMap(tables)
        case t: TableRows =>
          List(t)
        case _ =>
          Nil
    tables(result).last.rows.map(_.values.map(v => String.valueOf(v)).toList).toList

  test("interpolate fields of a bound row into save targets") {
    val result = run("""for p in (from [[1, 'a'], [2, 'b']] as t(id, label) select id, label) {
        |  select p.id * 10 as id, p.label as label
        |  save to s`for_loop_runner_${p.label}`
        |}
        |from for_loop_runner_b""".stripMargin)
    lastRows(result) shouldBe List(List("20", "b"))
  }

  test("bind arrays, NaN, and small integers to their values") {
    val result = run(
      """for p in (from sql"select [1, 2] as xs, 'nan'::double as d, 3::smallint as n") {
        |  select p.xs[2] as x, p.d.is_nan as is_nan, p.n + 1 as m
        |  save to for_loop_typed_values
        |}
        |from for_loop_typed_values""".stripMargin
    )
    lastRows(result) shouldBe List(List("2", "true", "4"))
  }

  test("read numbers that a connector returns as text") {
    import wvlet.lang.api.Span.NoSpan
    import wvlet.lang.model.DataType
    import wvlet.lang.model.expr.*
    for t <- List(DataType.ByteType, DataType.ShortType, DataType.IntType, DataType.LongType) do
      LoopValue.toLiteral("7", t, NoSpan) shouldMatch { case LongLiteral(7L, _, _) =>
      }
    for t <- List(DataType.RealType, DataType.FloatType, DataType.DoubleType) do
      LoopValue.toLiteral("1.5", t, NoSpan) shouldMatch { case DoubleLiteral(1.5, _, _) =>
      }
  }

  test("bind the columns after a repeated name to their own values") {
    val result = run("""for p in (from [[1, 'a', 10]] as t(id, x, n) select id as k, x as k, n) {
        |  select p.n as n
        |  save to for_loop_repeated_name
        |}
        |from for_loop_repeated_name""".stripMargin)
    lastRows(result) shouldBe List(List("10"))
  }

  test("read the table the previous pass saved through an interpolated expression") {
    val result = run("""from [[1]] as t(a)
        |save to for_loop_pass_0
        |
        |for i in [1, 2] {
        |  from s`for_loop_pass_${i - 1}`
        |  select a * 10 as a
        |  save to s`for_loop_pass_${i}`
        |}
        |from for_loop_pass_2""".stripMargin)
    lastRows(result) shouldBe List(List("100"))
  }

  test("stop a loop once its until query returns a row") {
    val result = run("""from [[0]] as t(n)
        |save to for_loop_until_passes
        |
        |for i in range(1, 10) until (from for_loop_until_passes where n >= 3) {
        |  select i as n
        |  append to for_loop_until_passes
        |}
        |from for_loop_until_passes
        |order by n""".stripMargin)
    lastRows(result) shouldBe List(List("0"), List("1"), List("2"), List("3"))
  }

  test("run every iteration when the until query never returns a row") {
    val result = run("""from [[0]] as t(n)
        |save to for_loop_until_all
        |
        |for i in range(1, 4) until (from for_loop_until_all where n > 100) {
        |  select i as n
        |  append to for_loop_until_all
        |}
        |from for_loop_until_all
        |agg _.count as n""".stripMargin)
    lastRows(result) shouldBe List(List("4"))
  }

  test("read the loop variable in the until query") {
    val result = run("""from [[0, 5]] as t(pass, changed)
        |save to for_loop_until_changes
        |
        |for p in [1, 2, 3, 4] until (from for_loop_until_changes where pass = p and changed = 0) {
        |  select p as pass, if p >= 2 then 0 else 1 as changed
        |  append to for_loop_until_changes
        |}
        |from for_loop_until_changes
        |agg pass.max as last_pass""".stripMargin)
    lastRows(result) shouldBe List(List("2"))
  }

end ForLoopRunnerTest
