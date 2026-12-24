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

import wvlet.lang.engine.generated.DifferentialRunner
import wvlet.lang.engine.generated.KnownDifferences
import wvlet.uni.test.UniTest

/** hash() values compared with DuckDB's (the type differs: DuckDB gives UBIGINT) */
class EngineHashTest extends UniTest:
  private val runner          = DifferentialRunner()
  override def afterAll: Unit = runner.close()

  private def values(q: String): (String, String) =
    val (d, e) = runner.results(
      KnownDifferences.Entry(q, "", KnownDifferences.Language.Sql, q, "", "")
    )
    // Drop the type name before the rows
    (d.dropWhile(_ != ':'), e.dropWhile(_ != ':'))

  test("should hash NULL of any type, as DuckDB does") {
    for q <- Seq(
        "SELECT hash(NULL)",
        "SELECT hash(NULL::INTEGER)",
        "SELECT hash(NULL::VARCHAR)",
        "SELECT hash(NULL::DATE)",
        "SELECT hash(NULL::INTERVAL)",
        "SELECT hash(NULL::INTEGER[])",
        "SELECT hash(1, NULL)",
        "SELECT hash(NULL, NULL)",
        "SELECT x, hash(x) FROM (VALUES (1, NULL::INTEGER), (2, 1)) v(k, x) ORDER BY k"
      )
    do
      val (d, e) = values(q)
      e shouldBe d
  }

  test("should hash nested values wherever they are, as DuckDB does") {
    val nested = Seq(
      "[1, 2]",
      "[-1, NULL]",
      "[]::INTEGER[]",
      "NULL::INTEGER[]",
      "[[1], [], [2, 3]]",
      "['a', 'b']",
      "map([1, 2], ['a', 'b'])",
      "map([7, 8], [[1, 2], []])"
    )
    for v <- nested do
      for q <- Seq(s"SELECT hash(${v})", s"SELECT hash(7, ${v})", s"SELECT hash(${v}, ${v}, 'x')")
      do
        val (d, e) = values(q)
        (q, e) shouldBe (q, d)
  }

end EngineHashTest
