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

/** date_part('epoch', x) compared with DuckDB */
class EngineDatePartEpochTest extends UniTest:
  private val runner          = DifferentialRunner()
  override def afterAll: Unit = runner.close()

  private def results(q: String): (String, String) = runner.results(
    KnownDifferences.Entry(q, "", KnownDifferences.Language.Sql, q, "", "")
  )

  test("should keep the fraction of seconds as a double, as epoch does") {
    Seq(
      "SELECT date_part('epoch', TIMESTAMP '1969-12-31 23:59:59.125')",
      "SELECT date_part('epoch', TIMESTAMP '2000-02-29 12:34:56.125')",
      "SELECT datepart('epoch', DATE '2000-02-29')",
      "SELECT date_part('epoch', INTERVAL '1.5' SECOND)",
      "SELECT date_part('epoch', TIMESTAMP '1969-12-31 23:59:59.125') = " +
        "epoch(TIMESTAMP '1969-12-31 23:59:59.125')"
    ).foreach { q =>
      val (d, e) = results(q)
      e shouldBe d
    }
  }

end EngineDatePartEpochTest
