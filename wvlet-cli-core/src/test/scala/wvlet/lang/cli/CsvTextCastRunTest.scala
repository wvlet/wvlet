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
package wvlet.lang.cli

import wvlet.lang.compiler.analyzer.duckdb.DuckDB
import wvlet.uni.io.IO
import wvlet.uni.test.UniTest

/** `zip::string` on a column of a CSV file in `wvlet run` and `wvlet build` */
class CsvTextCastRunTest extends UniTest with IncrementalBuildSupport:

  private val isScalaJS = sys.props.get("java.vm.name").contains("Scala.js")

  private def files(names: (String, String)*): String =
    val dir = IO.createTempDirectory(prefix = "csv-text-cast")
    names.foreach((name, text) => IO.writeString(dir.resolve(name), text))
    dir.path

  private val codes = "code,zip,rate\nUS,007,1.50\nJP,123,2.0\nXX,,\nYY,\"\",\"3.10\"\n"

  private def run(dir: String, query: String, args: String*): List[String] =
    runCli((Seq("run", query, "-w", dir, "--format", "csv") ++ args)*).linesIterator.toList

  private def isSame(dir: String, query: String, expected: List[String]): Unit =
    (query, run(dir, query)) shouldBe (query, expected)
    if DuckDB.canExecute then
      (query, run(dir, query, "-t", "duckdb")) shouldBe (query, expected)

  test("give the same text on the wvlet engine and DuckDB") {
    val dir = files("c.csv" -> codes)
    isSame(
      dir,
      "from 'c.csv' select code, zip::string as z, rate::string as r, rate + 0.25 as d, zip::long as n",
      List("code,z,r,d,n", "US,007,1.50,1.75,7", "JP,123,2.0,2.25,123", "XX,,,,", "YY,,3.10,3.35,")
    )
    isSame(dir, "from 'c.csv' where rate::string = '1.50' exclude zip", List("code,rate", "US,1.5"))
    isSame(
      dir,
      "with t as { from 'c.csv' } from t as a join t as b on a.code = b.code where a.rate::string = '1.50' select b.rate::string as r, b.rate",
      List("r,rate", "1.50,1.5")
    )
    isSame(
      dir,
      "from 'c.csv' where rate is not null group by rate::string as r agg _.count as n | order by r",
      List("r,n", "1.50,1", "2.0,1", "3.10,1")
    )
  }

  test("show no column that only carries a text") {
    val dir   = files("c.csv" -> "code,zip\nUS,007\n")
    val group = "from 'c.csv' where zip::string = '007' group by"
    Seq("", "duckdb")
      // The readers of DuckDB on Node.js and Native can't decode lists
      .filter(t => t.isEmpty || (DuckDB.canExecute && isScalaJVM))
      .foreach { target =>
        val args = Seq("-t", target).filter(_ => target.nonEmpty)
        Seq(s"${group} code", s"${group} zip::string", s"${group} code agg _ as items").foreach {
          q =>
            val out = run(dir, q, args*).mkString("\n")
            (q, target, out.contains("text_")) shouldBe (q, target, false)
        }
      }
  }

  test("read the same whether a model is built or not") {
    val dir = files(
      "c.csv" -> codes,
      "m.wv"  -> """model seed with { materialized: 'table' } = {
          |  from 'c.csv'
          |  add zip::string as zip
          |}
          |model plain = {
          |  from 'c.csv'
          |}
          |""".stripMargin
    )
    val query    = "from seed where code = 'US' select zip::string as z, rate::string as r"
    val expected = List("z,r", "007,1.5")
    run(dir, query) shouldBe expected
    runCli("build", "-w", dir)
    run(dir, query) shouldBe expected
    run(dir, query, "--inline") shouldBe expected
    run(dir, "from plain where code = 'US' select rate::string as r") shouldBe List("r", "1.50")
  }

end CsvTextCastRunTest
