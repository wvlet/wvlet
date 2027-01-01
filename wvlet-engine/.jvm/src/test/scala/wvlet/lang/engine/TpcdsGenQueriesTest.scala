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

import wvlet.lang.compiler.codegen.GenSQL
import wvlet.lang.engine.catalog.TpcdsGen
import wvlet.uni.test.UniTest

/**
  * Every spec/tpcds query runs on the engine over the tables [[TpcdsGen]] generates, and returns
  * rows wherever it returns rows over dsdgen's tables of the same scale factor. Values differ from
  * dsdgen's, so answers aren't compared; returning rows shows the generated data has the values and
  * correlations the query looks for. An aggregate without groups returns its row over no input too,
  * so a result of one row must also have a value wherever dsdgen's has one
  */
class TpcdsGenQueriesTest extends UniTest:
  private val sf = 0.1

  /**
    * Queries that return a value on dsdgen's tables but not on the generated ones (one row each on
    * dsdgen's), with the reason. This list must only shrink
    */
  private val knownMisses: Map[String, String] = Map(
    "q04.wv" -> "customers whose catalog, store, and web sales all grow from 2001 to 2002",
    "q23.wv" -> "best customers' catalog and web sales of frequently sold items",
    "q29.wv" -> "store returns bought again from the catalog within a few months",
    "q38.wv" -> "customers who buy in a store, from the catalog, and on the web on one day"
  )

  private val (dataDir, tables) = EngineTPCDSTest.prepareData(sf)

  // Compiles the queries; its engine reads dsdgen's tables
  private val dsdgen = EngineConformance(
    "spec/tpcds",
    Nil,
    e => tables.foreach(t => e.catalog.registerParquet(t, s"${dataDir}/${t}.parquet"))
  )

  private val generated = WvletEngine(baseDir = "spec/tpcds")
  TpcdsGen.register(generated.catalog, sf)

  override def afterAll: Unit = dsdgen.close()

  /** The columns of the first row with a value other than NULL and 0 */
  private def valuesOf(r: EngineResult): Seq[String] = r
    .toExternalRows(1)
    .flatMap(row => r.schema.names.zip(row))
    .collect {
      case (name, v) if v != null && !v.toString.toDoubleOption.contains(0.0) =>
        name
    }

  dsdgen
    .units
    .foreach { unit =>
      val file = unit.sourceFile.fileName
      test(s"should return rows for ${file} where dsdgen's tables do", Integration) {
        dsdgen.queries(unit) { (name, q) =>
          val plan     = GenSQL.expand(q, summon[wvlet.lang.compiler.Context])
          val expected = dsdgen.engine.execute(plan)
          val actual   = generated.execute(plan)
          debug(s"${name}: ${actual.numRows} rows (dsdgen: ${expected.numRows})")
          val miss =
            if expected.numRows > 0 && actual.numRows == 0 then
              Some(s"no rows, but ${expected.numRows} on dsdgen's tables")
            else if expected.numRows == 1 then
              val lost = valuesOf(expected).diff(valuesOf(actual))
              Option.when(lost.nonEmpty)(s"NULL or 0 for ${lost.mkString(", ")}")
            else
              None
          knownMisses.get(file) match
            case Some(reason) =>
              if miss.isEmpty then
                fail(s"${name} now returns values: remove it from knownMisses (${reason})")
            case None =>
              miss.foreach(m => fail(s"${name} returns ${m}"))
        }
      }
    }

end TpcdsGenQueriesTest
