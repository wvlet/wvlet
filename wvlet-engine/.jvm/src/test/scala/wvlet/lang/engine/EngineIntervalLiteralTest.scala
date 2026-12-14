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

/** SQL interval literals with a fraction, compared with DuckDB */
class EngineIntervalLiteralTest extends UniTest:
  private val runner          = DifferentialRunner()
  override def afterAll: Unit = runner.close()

  test("should drop the fraction of an interval literal above seconds, as DuckDB does") {
    Seq(
      "SELECT INTERVAL '1.5' DAY",
      "SELECT INTERVAL '-1.5' DAY",
      "SELECT INTERVAL '0.5' DAY",
      "SELECT INTERVAL '1.7' MONTH",
      "SELECT INTERVAL '1.5' QUARTER",
      "SELECT INTERVAL '1.5' YEAR",
      "SELECT INTERVAL '1.5' WEEK",
      "SELECT INTERVAL '2.5' HOUR",
      "SELECT INTERVAL '1.5' MINUTE",
      "SELECT INTERVAL 1.5 YEAR",
      "SELECT DATE '2024-01-01' + INTERVAL '1.5' DAY"
    ).foreach { q =>
      val (d, e) = runner.results(
        KnownDifferences.Entry(q, "", KnownDifferences.Language.Sql, q, "", "")
      )
      e shouldBe d
    }
  }

  test("should keep the fraction of seconds") {
    val q      = "SELECT INTERVAL '1.5' SECOND"
    val (d, e) = runner.results(
      KnownDifferences.Entry(q, "", KnownDifferences.Language.Sql, q, "", "")
    )
    e shouldBe d
    e shouldContain "00:00:01.5"
  }

end EngineIntervalLiteralTest
