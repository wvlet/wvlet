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

/** Casts to types the engine doesn't support fail, instead of keeping the value's own type */
class EngineUnsupportedTypesTest extends UniTest:
  private val runner          = DifferentialRunner()
  override def afterAll: Unit = runner.close()

  test("should fail casts to BIGNUM, BIT, GEOMETRY, ENUM, UNION, TIMETZ, and TIME_NS") {
    Seq(
      "SELECT 12::BIGNUM"                         -> "BIGNUM",
      "SELECT '101'::BIT"                         -> "BIT",
      "SELECT BIT '101'"                          -> "BIT",
      "SELECT 'POINT(1 2)'::GEOMETRY"             -> "GEOMETRY",
      "SELECT 'x'::ENUM('a', 'b')"                -> "ENUM",
      "SELECT NULL::ENUM(1, 2)"                   -> "ENUM",
      "SELECT TRY_CAST(1 AS UNION(b VARCHAR))"    -> "UNION",
      "SELECT CAST(1 AS UNION(a INT, b VARCHAR))" -> "UNION",
      "SELECT '02:30:00+04'::TIMETZ"              -> "TIMETZ",
      "SELECT TIMETZ '02:30:00'"                  -> "TIMETZ",
      "SELECT '02:30:00>04'::TIMETZ"              -> "TIMETZ",
      "SELECT TRY_CAST('12:00:00' AS TIME_NS)"    -> "TIME_NS"
    ).foreach { (q, name) =>
      val (_, e) = runner.results(
        KnownDifferences.Entry(q, "", KnownDifferences.Language.Sql, q, "", "")
      )
      e shouldContain s"does not support ${name}"
    }
  }

end EngineUnsupportedTypesTest
