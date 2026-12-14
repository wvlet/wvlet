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

/** Queries DuckDB rejects, compared with DuckDB */
class EngineRejectedSyntaxTest extends UniTest:
  private val runner          = DifferentialRunner()
  override def afterAll: Unit = runner.close()

  private def results(q: String): (String, String) = runner.results(
    KnownDifferences.Entry(q, "", KnownDifferences.Language.Sql, q, "", "")
  )

  test("should reject a cast to ANY, which describes signatures, not values") {
    Seq(
      "SELECT CAST(NULL AS ANY)",
      "SELECT HASH(NULL::ANY)",
      "SELECT [1]::ANY[]",
      "SELECT HASH(NULL::POINTER)"
    ).foreach { q =>
      val (d, e) = results(q)
      d shouldContain "error"
      e shouldContain "error"
    }
  }

  test("should take exactly two arguments of ifnull, in a call and in a method chain") {
    Seq("SELECT (1).ifnull(2, 3)", "SELECT ifnull(1, 2, 3)", "SELECT ifnull(1)").foreach { q =>
      val (d, e) = results(q)
      d shouldContain "error"
      e shouldContain "error"
    }
    Seq("SELECT ifnull(NULL, 2)", "SELECT (NULL).ifnull(2)", "SELECT coalesce(NULL, NULL, 3)")
      .foreach { q =>
        val (d, e) = results(q)
        e shouldBe d
      }
  }

end EngineRejectedSyntaxTest
