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

/** arg_min / min_by and arg_max / max_by skip rows whose value is NULL, compared with DuckDB */
class EngineArgMinNullTest extends UniTest:
  private val runner          = DifferentialRunner()
  override def afterAll: Unit = runner.close()

  private val t = "(VALUES (1, NULL), (2, 3), (3, 2), (NULL, 1)) t(i, grp)"
  private val w =
    "(VALUES (1, 1, NULL), (2, 1, 3), (3, 1, 2), (4, 1, 1), (5, 2, 5), (6, 2, 4)) w(o, p, v)"

  test("should skip rows whose value is NULL in aggregates and windows") {
    Seq(
      s"SELECT arg_min(i, grp), min_by(i, grp), arg_max(i, grp), max_by(i, grp) FROM ${t}",
      "SELECT g, arg_min(i, k) FROM (VALUES (1, NULL, 1), (1, 5, 2), (2, NULL, 1)) t(g, i, k) GROUP BY g ORDER BY g",
      s"SELECT o, arg_min(v, o) OVER (ORDER BY o ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) FROM ${w} ORDER BY o",
      s"SELECT o, max_by(v, o) OVER (PARTITION BY p ORDER BY o ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM ${w} ORDER BY o",
      s"SELECT o, min_by(v, o) OVER (PARTITION BY p) FROM ${w} ORDER BY o"
    ).foreach { q =>
      val (d, e) = runner.results(
        KnownDifferences.Entry(q, "", KnownDifferences.Language.Sql, q, "", "")
      )
      e shouldBe d
    }
  }

  test("should skip NULL values in flow's min_by too") {
    val q      = "from [[1, null], [2, 3], [3, 2], [null, 1]] as t(i, grp) agg i.min_by(grp) as m"
    val oracle = s"SELECT min_by(i, grp) AS m FROM ${t}"
    val (d, e) = runner.results(
      KnownDifferences.Entry(q, "", KnownDifferences.Language.Flow, q, "", "", Some(oracle))
    )
    e shouldBe d
    e shouldContain "(3)"
  }

end EngineArgMinNullTest
