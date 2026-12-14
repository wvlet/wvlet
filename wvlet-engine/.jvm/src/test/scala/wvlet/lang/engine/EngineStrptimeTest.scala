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

/** strptime formats compared with DuckDB */
class EngineStrptimeTest extends UniTest:
  private val runner          = DifferentialRunner()
  override def afterAll: Unit = runner.close()

  private def results(q: String): (String, String) = runner.results(
    KnownDifferences.Entry(q, "", KnownDifferences.Language.Sql, q, "", "")
  )

  private def zoned(offset: String): String =
    s"SELECT try_strptime('2020-12-31 21:25:58${offset}', '%Y-%m-%d %H:%M:%S%z')"

  test("should read %z offsets of two-digit hours and minutes only") {
    Seq("+05", "+0530", "+05:30", "-0800").foreach { z =>
      val (d, e) = results(zoned(z))
      e.split(": ", 2)(1) shouldBe d.split(": ", 2)(1)
    }
    Seq("+5", "+053", "+05:3", "+0", "+000", "+05:").foreach { z =>
      val (_, e) = results(zoned(z))
      e shouldContain "(NULL)"
    }
  }

  test("should fail an empty format, also for NULL input") {
    Seq("SELECT strptime('', '')", "SELECT strptime(NULL, '')", "SELECT try_strptime(NULL, '')")
      .foreach { q =>
        val (_, e) = results(q)
        e shouldContain "empty format string"
      }
  }

  test("should try a list of formats in order") {
    Seq(
      "SELECT try_strptime('10/28/1910', ['%d-%m-%Y', '%m-%d-%Y', '%d/%m/%Y', '%m/%d/%Y'])",
      "SELECT strptime('10/28/1910', ['%d/%m/%Y', '%m/%d/%Y'])",
      "SELECT try_strptime('10/28/1910', ['%d/%m/%Y'])"
    ).foreach { q =>
      val (d, e) = results(q)
      e shouldBe d
    }
    results("SELECT strptime('2020-01-01', [])")._2 shouldContain "must not be empty"
    results("SELECT strptime('2020-01-01', ['%Y-%m-%d', NULL])")._2 shouldContain "non-NULL strings"
  }

end EngineStrptimeTest
