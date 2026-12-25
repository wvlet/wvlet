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

/** FLOAT (REAL) values are 32-bit, as in DuckDB, held in doubles */
class EngineFloat32Test extends UniTest:
  private val runner = DifferentialRunner()

  private def check(queries: String*): Unit =
    val failures = queries.flatMap { q =>
      val (d, e) = runner.results(
        KnownDifferences.Entry(q, "", KnownDifferences.Language.Sql, q, "", "")
      )
      Option.when(d != e)(s"${q}\n  duckdb: ${d}\n  engine: ${e}")
    }
    if failures.nonEmpty then
      fail(failures.mkString("\n"))

  private val f = "(values (cast(0.1 as float)), (cast(0.2 as float))) t(f)"

  test("casts to FLOAT round to 32 bits") {
    check(
      "select 0.1::float as f",
      "select cast('0.1' as float) as f",
      "select cast(16777217 as float) as f",
      "select cast(cast(0.1 as double) as float) as f",
      "select cast(16777217 as real) as f",
      "select min(cast(a as float)) as m, sum(cast(a as float) * 3) as s from (values (cast(0.1 as double))) t(a)",
      "select cast(a as float) as c, count(*) as n from (values (cast(0.1 as double))) t(a) group by a"
    )
    val q      = "select cast(a as float) as f from (values (cast(1e39 as double))) t(a)"
    val (d, e) = runner.results(
      KnownDifferences.Entry(q, "", KnownDifferences.Language.Sql, q, "", "")
    )
    d shouldContain "Conversion Error"
    e shouldContain "out of the range"
  }

  test("FLOAT arithmetic is FLOAT, and DOUBLE with FLOAT is DOUBLE") {
    check(
      s"select f * 3 as x, f / 3 as y, f + 0.1 as z, f + f as w from ${f}",
      s"select f + cast(0.1 as double) as x, sqrt(f) as y from ${f}",
      s"select sum(f) as s, avg(f) as a, min(f) as m, max(f) as n from ${f}",
      s"select coalesce(f, 0.1) as c from (values (cast(null as float)), (cast(0.5 as float))) t(f)"
    )
  }

  test("FLOAT compares with numbers as FLOAT and with DOUBLE as DOUBLE") {
    check(
      s"select count(*) as c from ${f} where f = 0.1",
      s"select count(*) as c from ${f} where f = cast(0.1 as double)",
      s"select count(*) as c from ${f} where f > 0.1",
      s"select count(*) as c from ${f} where 0.2 = f"
    )
  }

  test("FLOAT text is the float's shortest digits") {
    check(s"select cast(f as varchar) as s, cast(f as double) as d from ${f}")
  }

end EngineFloat32Test
