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

/**
  * A DECIMAL value past its type's precision fails, as in DuckDB (rule 5 of SQL semantics):
  * arithmetic and SUM past 38 digits, and explicit casts to a narrower DECIMAL, which TRY_CAST
  * makes NULL
  */
class EngineDecimalRangeTest extends UniTest:
  private val runner = DifferentialRunner()

  private def results(q: String): (String, String) = runner.results(
    KnownDifferences.Entry(q, "", KnownDifferences.Language.Sql, q, "", "")
  )

  private def check(queries: String*): Unit =
    val failures = queries.flatMap { q =>
      val (d, e) = results(q)
      Option.when(d != e)(s"${q}\n  duckdb: ${d}\n  engine: ${e}")
    }
    if failures.nonEmpty then
      fail(failures.mkString("\n"))

  private def fails(duckdb: String, engine: String, queries: String*): Unit = queries.foreach { q =>
    val (d, e) = results(q)
    d shouldContain duckdb
    e shouldContain engine
  }

  private val big = "cast('9999999999999999999999999999.9999999999' as decimal(38,10))"

  test("arithmetic and SUM past 38 digits fail") {
    fails(
      "Overflow",
      "out of the range",
      s"select a + 1 as x from (values (${big})) t(a)",
      s"select a - (-1) as x from (values (${big})) t(a)",
      s"select a * 10 as x from (values (${big})) t(a)",
      "select a * a as x from (values (cast('99999999999999999999.99' as decimal(22,2)))) t(a)",
      s"select sum(a) as x from (values (${big}), (${big})) t(a)",
      "select sum(a) as x from (values (cast('99999999999999999999999999999999999999' as decimal(38,0))), (cast(1 as decimal(38,0)))) t(a)"
    )
    check(
      s"select a + 0 as x, a - 1 as y from (values (${big})) t(a)",
      s"select case when a < 0 then a + 1 end as x from (values (${big}), (-1.5)) t(a)"
    )
  }

  test("a cast to a narrower DECIMAL fails, and TRY_CAST gives NULL") {
    fails(
      "Conversion Error",
      "Could not c",
      "select cast(a as decimal(10,2)) as x from (values (cast('9007199254740993' as bigint))) t(a)",
      "select cast(a as decimal(4,2)) as x from (values (123.456)) t(a)",
      "select cast(a as decimal(4,2)) as x from (values (99.999)) t(a)",
      "select cast(a as decimal(3,0)) as x from (values (1234::int)) t(a)",
      "select cast(a as decimal(5,2)) as x from (values (1234.5::double)) t(a)",
      "select cast(a as decimal(5,2)) as x from (values ('1234.5')) t(a)",
      "select cast(a as decimal(38,37)) as x from (values (12)) t(a)",
      "select a from (values (1234), (1)) t(a) where cast(a as decimal(4,2)) > 1.5"
    )
    check(
      "select cast(a as decimal(4,2)) as x from (values (99.994), (-99.99), (0.001)) t(a)",
      "select try_cast(a as decimal(4,2)) as x from (values (123.456), (1.5)) t(a)",
      "select try_cast(a as decimal(3,0)) as x from (values (1234), (12)) t(a)",
      "select case when a < 100 then cast(a as decimal(4,2)) end as x from (values (123.456), (1.5)) t(a)",
      "select try_cast(a as decimal(2,2)) as x from (values (true), (false)) t(a)"
    )
  }

  test("a cast of a list, struct, or map checks the DECIMAL type of its values") {
    fails(
      "Conversion Error",
      "Could not c",
      "select cast([12345.67] as decimal(4,1)[]) as x",
      "select cast([99.96] as decimal(3,1)[]) as x",
      "select cast([12345] as decimal(4,1)[]) as x",
      "select cast([[12345.67]] as decimal(4,1)[][]) as x",
      "select cast(struct_pack(a := 12345.67) as struct(a decimal(4,1))) as x"
    )
    check(
      "select cast([123.46, null] as decimal(4,1)[]) as x",
      "select try_cast([12345.67, 1.5] as decimal(4,1)[]) as x",
      "select try_cast(struct_pack(a := 12345.67, b := 1) as struct(a decimal(4,1), b int)) as x",
      "select try_cast(map([1], [12345.67]) as map(int, decimal(4,1))) as x"
    )
  }

  test("a cast of a struct keeps an INTERVAL, and doesn't make a TIME NULL") {
    check(
      "select s.t as x from (select cast(struct_pack(t := interval '1' day) as struct(t interval)) as s) q"
    )
    val q = "select try_cast(struct_pack(t := time '10:00') as struct(t time)) as x"
    results(q)._2 shouldContain "unknown type to time"
  }

  test("a DECIMAL type wider than 38 digits is an error") {
    fails(
      "width must be between 1 and 38",
      "width must be between 1 and 38",
      "select '0.1'::decimal(40) as x",
      "select null::decimal(99) as x",
      "select cast(1 as numeric(39, 2)) as x",
      "select [1]::decimal(40, 1)[] as x"
    )
    check("select 1::decimal(38, 2) as x")
  }

end EngineDecimalRangeTest
