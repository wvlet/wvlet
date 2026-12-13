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

import wvlet.lang.compiler.analyzer.AggregationFunctions
import wvlet.lang.engine.exec.Aggregates
import wvlet.lang.engine.generated.DuckDB
import wvlet.uni.test.UniTest

/**
  * The compiler types the arguments of every aggregate of DuckDB and the engine against the rows of
  * a group, so it must know their names
  */
class AggregateNamesTest extends UniTest:

  test("know every aggregate of the engine") {
    Aggregates.aggregateNames.filterNot(AggregationFunctions.isAggregateCall) shouldBe Set.empty
  }

  test("know every aggregate of DuckDB") {
    val conn = DuckDB.connect()
    try
      val rs = conn
        .createStatement()
        .executeQuery(
          "select distinct function_name from duckdb_functions() where function_type = 'aggregate'"
        )
      val names = Set.newBuilder[String]
      while rs.next() do
        names += rs.getString(1)
      names.result().filterNot(AggregationFunctions.isAggregateCall) shouldBe Set.empty
    finally
      conn.close()
  }

end AggregateNamesTest
