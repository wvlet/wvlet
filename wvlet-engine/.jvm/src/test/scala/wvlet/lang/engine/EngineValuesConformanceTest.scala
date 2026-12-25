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
  * Scalar values and functions of SQL input give DuckDB's rows, or fail where DuckDB fails. Column
  * types aren't compared: some functions give untyped lists on the engine
  */
class EngineValuesConformanceTest extends UniTest:
  private val runner = DifferentialRunner()

  private def rowsOf(text: String): String =
    if text.startsWith("error:") then
      "error"
    else
      text.substring(text.indexOf(':') + 1)

  private def check(queries: String*): Unit =
    val failures = queries.flatMap { q =>
      val (d, e) = runner.results(
        KnownDifferences.Entry(q, "", KnownDifferences.Language.Sql, q, "", "")
      )
      Option.when(rowsOf(d) != rowsOf(e))(s"${q}\n  duckdb: ${d}\n  engine: ${e}")
    }
    if failures.nonEmpty then
      fail(failures.mkString("\n"))

  test("COLLATE c, which is the default") {
    check(
      "select 'B' collate c < 'a' as b, 'a' collate c = 'a' as c",
      "select min(s collate c) as m from (values ('a'), ('B')) t(s)",
      "select s from (values ('a'), ('B')) t(s) order by s collate c",
      "select s from (values ('a'), ('B'), ('c')) t(s) order by 1 collate c desc",
      "select (select s from (values ('a'), ('B')) t(s) order by 1 collate c limit 1) as f"
    )
  }

  test("COLLATE nocase, and a collated literal ORDER BY key, fail") {
    val q      = "select 'a' collate nocase = 'A' as b"
    val (d, e) = runner.results(
      KnownDifferences.Entry(q, "", KnownDifferences.Language.Sql, q, "", "")
    )
    rowsOf(d) shouldContain "true"
    e shouldContain "applies only the binary collation"
    val p       = "select s from (values ('a'), ('B')) t(s) order by 1 collate nocase"
    val (_, e2) = runner.results(
      KnownDifferences.Entry(p, "", KnownDifferences.Language.Sql, p, "", "")
    )
    e2 shouldContain "applies only the binary collation"
    val (_, e3) = runner.results(
      KnownDifferences.Entry(
        "select s from (values ('a')) t(s) order by 'x' collate c",
        "",
        KnownDifferences.Language.Sql,
        "select s from (values ('a')) t(s) order by 'x' collate c",
        "",
        ""
      )
    )
    e3 shouldContain "error"
  }

  test("nested scalar and IN subqueries compile in linear time") {
    val nested = (1 to 40).foldLeft("42")((e, _) => s"(select ${e})")
    check(
      s"select ${nested} as x",
      s"select ${nested} + a as x from (values (1), (2)) t(a)",
      s"select 42 in ${nested} as x",
      s"select a from (values (42), (2)) t(a) where a in ${nested}"
    )
  }

  test("an aggregate called as a method keeps the ORDER BY of its arguments") {
    check(
      "select (a).string_agg(',' ORDER BY a DESC) as s from (values (1), (2), (3)) t(a)",
      "select a.string_agg(',' ORDER BY a DESC) as s from (values (1), (2), (3)) t(a)",
      "select g, (a).string_agg('-' ORDER BY a) as s from (values (1, 3), (1, 1), (2, 2)) t(g, a) group by g order by g",
      "select a.string_agg(DISTINCT ',') as s from (values ('x'), ('x'), ('y')) t(a)"
    )
    // The engine can't order a window function's arguments, so it rejects them instead
    val q = "select ntile(2 ORDER BY a DESC) over (order by a) as n from (values (1), (2)) t(a)"
    val (_, e) = runner.results(
      KnownDifferences.Entry(q, "", KnownDifferences.Language.Sql, q, "", "")
    )
    e shouldContain "ORDER BY is not supported in the window function ntile"
  }

  test("LIKE with an escape") {
    check(
      "select 'a' like 'a' escape null as b",
      "select 'a' not like 'a' escape null as b",
      "select 'a%' like 'a!%' escape '!' as b",
      "select 'a' like 'a' escape '' as b",
      "select 'a' like 'a' escape 'ab' as b",
      "select 'a' like 'a' escape 'é' as b",
      "select a like p escape '!' as b from (values ('a%', 'a!%'), ('ab', 'a!%'), (null, 'a')) t(a, p)",
      "select a like p as b from (values ('a%', 'a!%'), ('ab', 'a%')) t(a, p)",
      "select a like p escape null as b from (values ('a', 'a')) t(a, p)"
    )
  }

  test("LIKE fails on a pattern that ends with its escape character") {
    check(
      "select 'a' like 'a!' escape '!' as b",
      "select 'a' not like 'a!' escape '!' as b",
      "select 'a' ilike 'A!' escape '!' as b",
      "select a like p escape '!' as b from (values ('a', 'a!')) t(a, p)",
      // An escaped escape character is a literal one
      "select 'a!' like 'a!!' escape '!' as b",
      "select 'a!b' like 'a!!b' escape '!' as b"
    )
  }

  test("IS TRUE and IS FALSE of a number") {
    check(
      "select 42 is true as a, 42 is not true as b, 0 is false as c, 0 is not false as d, 2.5 is true as e",
      "select a is true as b, a is not false as c from (values (0), (3), (null)) t(a)",
      "select a from (values (0), (3), (null)) t(a) where a is true",
      "select 'true' is true as a"
    )
  }

  test("casts of malformed text to DATE and TIMESTAMP give NULL") {
    val dates = Seq(
      "2020-01-01",
      "2020-1-1",
      " 2020-01-01 ",
      "2020/01/01",
      "2020 01 01",
      "2020.01.01",
      "2020-01/01",
      "2020-02-29",
      "2021-02-29",
      "2020-02-30",
      "2020-13-01",
      "2020-00-10",
      "2020-01-00",
      "2020-01-01x",
      "20200101",
      "2020-01-01 BC",
      "+2020-01-01",
      "2020-01-01 garbage",
      "2020-01-01 10:00:00",
      "2020-01-01T10:00:00",
      "2020-01-01 10:00:00 garbage",
      "2020-01-01 10:00:00+09",
      "٢٠٢٠-01-01"
    )
    val times = Seq(
      "2020-01-01",
      "2020-01-01 10:00",
      "2020-01-01 10",
      "2020-01-01 1:2:3",
      "2020-01-01 24:00:00",
      "2020-01-01 24:00:01",
      "2020-01-01 25:00:00",
      "2020-01-01 10:61:00",
      "2020-01-01 10:00:60",
      "2020-01-01 10:00:00.1234567",
      "2020-01-01 10:00:00.",
      "2020-01-01 10:00:00.1x",
      "2020-01-01 -10:00:00",
      "2020-01-01 10:00:00 ",
      "2020-01-01   10:00:00",
      "2020-01-01T10:00:00Z",
      "2020-01-01 10:00:00+09",
      "2020-02-30 10:00:00",
      "1111-111-1",
      "294247-01-10 04:00:54",
      "294247-01-11",
      "294247-12-31 00:00:00"
    )
    check(
      dates.map(d => s"select try_cast('${d}' as date) as x") ++
        times.map(t => s"select try_cast('${t}' as timestamp) as x") ++
        Seq(
          "select cast('2020-02-30' as date) as x",
          "select cast('2020-01-01 25:00' as timestamp) as x"
        )*
    )
  }

  // DuckDB reads these; the engine rejects them instead of overflowing later
  test("negative, BC, and far years fail") {
    for d <- Seq("-2020-01-01", "2020-01-01 (BC)", "0000-01-01", "294248-01-01", "5881580-07-10") do
      intercept[wvlet.lang.api.WvletLangException](wvlet.lang.engine.vector.ValueOps.parseDate(d))
    wvlet
      .lang
      .engine
      .vector
      .ValueOps
      .formatDate(wvlet.lang.engine.vector.ValueOps.parseDate("294247-01-10")) shouldBe
      "294247-01-10"
  }

  test("lpad and rpad count characters") {
    check(
      "select lpad(a, 3, 'x') as x, rpad(a, 3, 'x') as y from (values ('😀')) as t(a)",
      "select lpad('abc', 2, 'x') as x, rpad('abc', 2, 'x') as y",
      "select lpad('😀😀😀', 2, 'x') as x, rpad('😀😀😀', 2, 'x') as y",
      "select lpad('a', 4, '😀b') as x, rpad('a', 4, '😀b') as y",
      "select lpad('a', -1, 'x') as x, rpad('a', 0, 'x') as y",
      "select lpad('a', 3, '') as x",
      "select rpad('abc', 2, '') as x"
    )
  }

  test("string_split and split_part") {
    check(
      "select string_split('a', null) as x",
      "select string_split('a,b', '') as x",
      "select string_split(null, ',') as x",
      "select split_part('a,b', ',', -1) as a, split_part('a,b', ',', -2) as b, split_part('a,b', ',', -3) as c, split_part('a,b', ',', 0) as d, split_part('a,b', ',', 3) as e",
      "select split_part('a,b', null, 1) as a",
      "select split_part('a,b', '', 1) as a, split_part('a,b', '', -1) as b"
    )
  }

end EngineValuesConformanceTest
