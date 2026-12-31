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

/** RANGE window frames with `n PRECEDING` and `n FOLLOWING` bounds, as in DuckDB */
class EngineWindowRangeTest extends UniTest:
  private val runner          = DifferentialRunner()
  override def afterAll: Unit = runner.close()

  private def run(q: String): (String, String) = runner.results(
    KnownDifferences.Entry(q, "", KnownDifferences.Language.Sql, q, "", "")
  )

  private def check(queries: String*): Unit =
    val failures = queries.flatMap { q =>
      val (d, e) = run(q)
      Option.when(d != e)(s"${q}\n  duckdb: ${d}\n  engine: ${e}")
    }
    if failures.nonEmpty then
      fail(failures.mkString("\n"))

  test("should count the rows whose key is within the offsets") {
    check(
      "SELECT x, count(*) OVER (ORDER BY x RANGE BETWEEN 1 PRECEDING AND CURRENT ROW) FROM (VALUES (1),(2),(3),(5)) t(x) ORDER BY x",
      "SELECT x, count(*) OVER (ORDER BY x RANGE 1 PRECEDING) FROM (VALUES (1),(2)) t(x) ORDER BY x",
      "SELECT x, count(*) OVER (ORDER BY x RANGE BETWEEN CURRENT ROW AND 1 FOLLOWING) FROM (VALUES (1),(2)) t(x) ORDER BY x",
      "SELECT x, count(*) OVER (ORDER BY x RANGE BETWEEN UNBOUNDED PRECEDING AND 1 FOLLOWING) FROM (VALUES (1),(2),(2),(4)) t(x) ORDER BY x",
      "SELECT x, count(x) OVER (ORDER BY x RANGE BETWEEN 2 PRECEDING AND 1 PRECEDING) FROM (VALUES (1),(2),(3),(5)) t(x) ORDER BY x"
    )
  }

  test("should keep -0.0 and 0.0 in one frame") {
    check(
      "SELECT x, count(*) OVER (ORDER BY x RANGE BETWEEN CURRENT ROW AND 1 FOLLOWING) FROM (VALUES ('-0.0'::DOUBLE), (0.0::DOUBLE), (3.0::DOUBLE)) t(x) ORDER BY x",
      "SELECT x, count(*) OVER (ORDER BY x DESC RANGE BETWEEN 1 PRECEDING AND CURRENT ROW) FROM (VALUES ('-0.0'::DOUBLE), (0.0::DOUBLE), (1.0::DOUBLE)) t(x) ORDER BY x"
    )
  }

  test("should take a ROWS offset beyond the partition as its first or last row") {
    check(
      "SELECT x, last_value(x) OVER (ORDER BY x ROWS BETWEEN CURRENT ROW AND 9223372036854775807 FOLLOWING) FROM (VALUES (1),(2),(3)) t(x) ORDER BY x",
      "SELECT x, avg(x) OVER (ORDER BY x ROWS BETWEEN 1 PRECEDING AND 9223372036854775807 FOLLOWING) FROM (VALUES (1),(2),(3)) t(x) ORDER BY x",
      "SELECT x, first_value(x) OVER (ORDER BY x ROWS BETWEEN 4294967296 FOLLOWING AND UNBOUNDED FOLLOWING) FROM (VALUES (1),(2),(3)) t(x) ORDER BY x",
      "SELECT x, count(x) OVER (ORDER BY x ROWS BETWEEN 3000000000 FOLLOWING AND UNBOUNDED FOLLOWING) FROM (VALUES (1),(2),(3)) t(x) ORDER BY x",
      "SELECT x, first_value(x) OVER (ORDER BY x ROWS BETWEEN UNBOUNDED PRECEDING AND 3000000000 PRECEDING) FROM (VALUES (1),(2),(3)) t(x) ORDER BY x"
    )
  }

  test("should move the offsets along a descending sort") {
    check(
      "SELECT x, count(*) OVER (ORDER BY x DESC RANGE BETWEEN 2 PRECEDING AND 1 PRECEDING) FROM (VALUES (1),(2),(3),(5)) t(x) ORDER BY x",
      "SELECT x::INTEGER, count(*) OVER (ORDER BY x DESC RANGE BETWEEN 1 PRECEDING AND 1 FOLLOWING) FROM (VALUES (1::DECIMAL(38,1)),(2),(3)) t(x) ORDER BY x"
    )
  }

  test("should keep NULL keys apart from the offsets of other keys") {
    check(
      "SELECT x, count(*) OVER (ORDER BY x NULLS FIRST RANGE BETWEEN 1 PRECEDING AND 1 FOLLOWING) FROM (VALUES (1),(NULL),(2),(NULL),(4)) t(x) ORDER BY x NULLS FIRST",
      "SELECT x, count(*) OVER (ORDER BY x RANGE BETWEEN 1 PRECEDING AND 1 FOLLOWING) FROM (VALUES (1),(NULL),(2)) t(x) ORDER BY x"
    )
  }

  test("should read offsets of decimal, double, and date keys, in partitions") {
    check(
      "SELECT x, last_value(x) OVER (ORDER BY x RANGE BETWEEN CURRENT ROW AND 2 FOLLOWING), count(*) OVER (ORDER BY x RANGE 1 PRECEDING) FROM (VALUES (1.5),(2.5),(2.6),(4.0)) t(x) ORDER BY x",
      "SELECT x, first_value(x) OVER (ORDER BY x RANGE BETWEEN 1 PRECEDING AND UNBOUNDED FOLLOWING) FROM (VALUES (1.5::DOUBLE),(2.0),(3.0)) t(x) ORDER BY x",
      "SELECT x, count(*) OVER (ORDER BY x RANGE BETWEEN 1 PRECEDING AND 1 FOLLOWING) FROM (VALUES (DATE '2024-01-01'),(DATE '2024-01-02'),(DATE '2024-01-04')) t(x) ORDER BY x",
      "SELECT g, x, count(*) OVER (PARTITION BY g ORDER BY x RANGE BETWEEN 1 PRECEDING AND 1 FOLLOWING) FROM (VALUES (1,1),(1,2),(2,2),(2,3),(2,5)) t(g,x) ORDER BY g, x"
    )
  }

  test("should reject an offset over several ORDER BY keys or a text key") {
    Seq(
      "SELECT count(*) OVER (ORDER BY x, y RANGE 1 PRECEDING) FROM (VALUES (1, 2)) t(x, y)",
      "SELECT count(*) OVER (ORDER BY x RANGE 1 PRECEDING) FROM (VALUES ('a')) t(x)"
    ).foreach { q =>
      run(q)._2 shouldContain "error"
    }
  }

end EngineWindowRangeTest
