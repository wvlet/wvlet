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
package wvlet.lang.engine

import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.model.plan.*

/**
  * The TPC-H and TPC-DS query files of spec/tpch and spec/tpcds as benchmarks and tests run them:
  * the TPC-H tables, the order of the queries, the query of a compiled unit, and q11 scaled to the
  * scale factor.
  */
object BenchmarkQueries:
  /** The TPC-H tables */
  val tpchTables: Seq[String] = Seq(
    "customer",
    "lineitem",
    "nation",
    "orders",
    "part",
    "partsupp",
    "region",
    "supplier"
  )

  private val q11Fraction = "0.0001000000"

  /**
    * The unit to benchmark at this scale factor. TPC-H q11 keeps the groups above 0.0001 / SF of
    * the total, so its constant is scaled here; spec/tpch, which other tests read, keeps SF1's.
    * Every other unit is returned as it is
    */
  def benchUnit(unit: CompilationUnit, specPath: String, sf: Double): CompilationUnit =
    if specPath != "spec/tpch" || unit.sourceFile.fileName != "q11.wv" || sf == 1.0 then
      unit
    else
      val text     = unit.sourceFile.getContentAsString
      val fraction = BigDecimal("0.0001") / BigDecimal(sf)
      val scaled   = fraction.setScale(
        math.max(10, math.min(fraction.scale, 18)),
        BigDecimal.RoundingMode.HALF_UP
      )
      require(
        text.split(q11Fraction, -1).length == 2,
        s"q11 must have the fraction ${q11Fraction} exactly once"
      )
      CompilationUnit.fromWvletString(text.replace(q11Fraction, scaled.bigDecimal.toPlainString))

  /** The number of a query file name, e.g. 24 for q24.wv */
  def queryNumber(fileName: String): Int = fileName.filter(_.isDigit).toInt

  /** The scale factor as written in paths: 1 rather than 1.0, 0.1 as is */
  def sfLabel(sf: Double): String =
    if sf == sf.floor then
      sf.toLong.toString
    else
      sf.toString

  /** The first query of a compiled unit */
  def queryOf(unit: CompilationUnit): Option[Relation] =
    def find(e: ExecutionPlan): Option[Relation] =
      e match
        case ExecuteQuery(q: Relation) =>
          Some(q)
        case ExecuteTasks(ts) =>
          ts.iterator.flatMap(find).nextOption()
        case ExecuteSave(_, q) =>
          find(q)
        case _ =>
          None
    find(unit.executionPlan)

end BenchmarkQueries
