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
import wvlet.lang.api.WvletLangException
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.runner.connector.ConnectorProvider
import wvlet.uni.test.UniTest

import java.io.ByteArrayOutputStream

/** What `explain` and `explain analyze` print on the wvlet engine and on SQL connectors */
class ExplainAnalyzeTest extends UniTest:

  private val workEnv  = WorkEnv()
  private val provider = ConnectorProvider(workEnv)

  private def session(dbType: String): (QueryExecutor, Compiler) =
    val config = ConnectorConfig(name = dbType, `type` = dbType, default = true)
    (
      QueryExecutor(provider, Profile(dbType, Seq(config)), workEnv),
      Compiler(
        CompilerOptions(sourceFolders = Nil, workEnv = workEnv, dbType = DBType.fromString(dbType))
      )
    )

  private lazy val engine = session("wvlet")
  private lazy val duckdb = session("duckdb")

  override def afterAll: Unit =
    engine._1.close()
    duckdb._1.close()
    provider.close()

  private def output(on: (QueryExecutor, Compiler), statement: String): String =
    val unit   = CompilationUnit.fromWvletString(statement)
    val result = on._2.compileSingleUnit(unit)
    if result.hasFailures then
      throw result.failureException
    val out = ByteArrayOutputStream()
    Console.withOut(out) {
      on._1.executeSingle(unit, result.context).getError.foreach(e => throw e)
    }
    out.toString

  private val totals =
    """from 'spec/tpch/data/orders.parquet' as o
      |join 'spec/tpch/data/customer.parquet' as c on o.o_custkey = c.c_custkey
      |where o.o_orderstatus = 'F'
      |group by c.c_mktsegment
      |agg _.count as n, o.o_totalprice.sum as total""".stripMargin

  test("should show the engine's physical plan with estimated rows") {
    val text = output(engine, s"explain ${totals}")
    text shouldContain "HashJoin"
    text shouldContain "estimated rows 15,000"
    text shouldNotContain "not run"
  }

  test("should run the query and show each operator's rows and time") {
    val text = output(engine, s"explain analyze ${totals}")
    text shouldContain "Returned 5 rows in"
    text shouldContain "Operator time"
    text shouldContain "row groups 1 of 1"
    // The orders with the status, counted over every copy of the scan
    text shouldContain "rows 7,304"
    text shouldNotContain "not run"
  }

  test("should fail to analyze a query of another connector instead of showing its plan only") {
    val e = intercept[WvletLangException](output(duckdb, "explain analyze from [[1]] as t(a)"))
    e.statusCode shouldBe StatusCode.NOT_IMPLEMENTED
    e.getMessage shouldContain "wvlet engine"
    output(duckdb, "explain from [[1]] as t(a)") shouldContain "Values"
  }

  test("should count the row groups of partitions that a filter skips") {
    val dir = java.nio.file.Files.createTempDirectory("explain-analyze").toString
    Seq(1, 2, 3).foreach { p =>
      java.nio.file.Files.createDirectories(java.nio.file.Path.of(dir, s"p=${p}"))
      output(engine, s"from [[1], [2]] as t(id) save to '${dir}/p=${p}/data.parquet'")
    }
    output(engine, s"explain analyze from '${dir}' where p >= 2") shouldContain
      "row groups 2 of 3"
  }

  test("should keep analyze usable as a name") {
    output(engine, "explain from [[1]] as analyze(a) select analyze.a") shouldContain "a"
  }

end ExplainAnalyzeTest
