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

import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.DBType
import wvlet.lang.engine.generated.DifferentialRunner
import wvlet.lang.engine.generated.KnownDifferences
import wvlet.uni.test.UniTest
import wvlet.uni.util.ULID

import java.sql.DriverManager
import scala.util.Using

/** `//` compared with DuckDB, and the `DIV` of Hive and MySQL */
class EngineQuotientTest extends UniTest:
  private val runner          = DifferentialRunner()
  override def afterAll: Unit = runner.close()

  private def results(q: String): (String, String) = runner.results(
    KnownDifferences.Entry(q, "", KnownDifferences.Language.Sql, q, "", "")
  )

  private def same(queries: String*): Unit = queries.foreach { q =>
    val (d, e) = results(q)
    d.startsWith("error") shouldBe false
    (q, e) shouldBe (q, d)
  }

  test("should keep the fraction of // as DuckDB does, and truncate the quotient of integers") {
    same(
      "select 7.5 // 2 as a, 7.5 // 2.5 as b, 3 // 0.5 as c, 1 // 0.4 as d, -7.5 // 2 as e",
      "select 7 // 2 as a, -7 // 2 as b, 7::bigint // 2 as c",
      "select x // 2 as y from (values (7.5::double), (-7.5::double), (null)) t(x)",
      "select x // y as z from (values (7.5::double, 2::double), (3, 0.5)) t(x, y)",
      "select x // 2 as y, x // 0.5 as z from (values (7.5::decimal(5,1)), (-7.5::decimal(5,1))) t(x)",
      "select x // y as z from (values (7, 0.5::decimal(3,1)), (-7, 2.5::decimal(3,1))) t(x, y)",
      "select 7::decimal(10,0) // 2 as a, 7::decimal(38,0) // 2 as b, 7.5::double // 2 + 1 as c",
      "select x // 2 as y from (select 7::decimal(38,0) as x)",
      "select sum(x) // 2 as y from (values (7::decimal(10,0))) t(x)",
      "select 7::float // 2 as a, 7::float // 3 as b"
    )
  }

  test("should truncate the quotient of integers past BIGINT, which the engine holds as decimals") {
    // Their type names differ
    def rows(text: String) = text.substring(text.indexOf(':'))
    Seq(
      "select 18446744073709551615::ubigint // 2 as a, 7::hugeint // 2 as b",
      "select sum(x) // 2 as y from (values (7::bigint), (8)) t(x)",
      "select sum(x) // 2 as y, sum(x) // -2 as z from (values (18446744073709551614::ubigint)) t(x)",
      "select x // 2 as a, y // 2 as b from (select 7::hugeint as x, 7::ubigint as y)"
    ).foreach { q =>
      val (d, e) = results(q)
      (q, rows(e)) shouldBe (q, rows(d))
    }
  }

  test("should truncate the quotient of an unsigned column of a Parquet file") {
    val f = s"target/quotient-${ULID.newULIDString}.parquet"
    Using.resource(DriverManager.getConnection("jdbc:duckdb:")) { c =>
      c.createStatement().execute(s"copy (select 18446744073709551615::ubigint as x) to '${f}'")
    }
    val q = s"select x // 2 as a, max(x) // 2 as b from '${f}' group by x"
    FlowRows.engineSql(q).map(_.toString.filter(_.isDigit)) shouldBe
      FlowRows.duckdb(q).map(_.toString.filter(_.isDigit))
  }

  test("should fail for a fraction divided by zero") {
    Seq(
      "select 7.5 // 0",
      "select 7.5::double // 0",
      "select x // y from (values (7.5::double, 0::double)) t(x, y)"
    ).foreach { q =>
      val (d, e) = results(q)
      d shouldContain "error"
      e shouldContain "error"
    }
  }

  test("should compute DIV of whole numbers, and refuse one of fractions") {
    FlowRows.engineSql("select 7 DIV 2 as a, -7 div 2 as b") shouldBe
      FlowRows.duckdb("select 7 // 2 as a, -7 // 2 as b")
    Seq(
      "select 7.5 DIV 2",
      "select 7 DIV 0.5",
      "select x DIV 2 from (values (7.5::double)) t(x)",
      "select x DIV y from (values (7, 2.5::decimal(5,1))) t(x, y)"
    ).foreach { q =>
      intercept[WvletLangException](FlowRows.engineSql(q)).getMessage shouldContain "trunc(a / b)"
      intercept[WvletLangException](FlowRows.sqlFromSql(q)).getMessage shouldContain "trunc(a / b)"
    }
    Seq("7::decimal(10,0)", "-7::decimal(10,0)", "99999999999999999999").foreach { e =>
      val q                          = s"select ${e} DIV 2 as x"
      def digits(rows: List[String]) = rows.map(_.filter(c => c.isDigit || c == '-'))
      digits(FlowRows.duckdb(FlowRows.sqlFromSql(q))) shouldBe digits(FlowRows.engineSql(q))
    }
    FlowRows.sqlFromSql("select 7::hugeint DIV 2 as x") shouldContain "// 2"
    FlowRows.sqlFromSql("select 7 DIV 2 as x") shouldContain "7 // 2"
    FlowRows.sqlFromSql("select 7.5 DIV 2 as x", DBType.Hive) shouldContain "7.5 DIV 2"
  }

end EngineQuotientTest
