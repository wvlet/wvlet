/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package wvlet.lang.cli

import wvlet.uni.io.IO
import wvlet.uni.test.UniTest

/** How many rows `wvlet run` prints on the npm and Native CLIs */
class RunRowLimitTest extends UniTest:

  private def run(args: String*): List[String] =
    val dir = IO.createTempDirectory(prefix = "run-row-limit").path
    val out = java.io.ByteArrayOutputStream()
    Console.withOut(out)(WvletCli.launcher.execute((("run" +: args) ++ Seq("-w", dir)).toArray))
    out.toString.linesIterator.toList

  private val rows =
    s"from [${(1 to 100).map(i => s"[${i + 2000}]").mkString(", ")}] as t(a_wide_column)"

  test("should show the first 40 rows in a box, with the total") {
    val lines = run(rows)
    lines.count(_.matches("│ +2\\d{3} │")) shouldBe 40
    lines.exists(_.contains("100 rows")) shouldBe true
  }

  test("should check the assertions of a query on all of its rows") {
    val lines = run(s"${rows}\ntest _.size should be 100")
    lines.count(_.matches("│ +2\\d{3} │")) shouldBe 40
  }

  test("should print every row as CSV") {
    run(rows, "--format", "csv").size shouldBe 101
  }

end RunRowLimitTest
