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
package wvlet.lang.engine.generated

import wvlet.uni.test.UniTest

/**
  * SQL forms that SqlParser once misread, run on the engine and on DuckDB. A form is either read as
  * DuckDB reads it (same rows), or rejected with an error, never run as another query
  */
class SqlParserDuckDBTest extends UniTest:
  private val runner          = DifferentialRunner()
  override def afterAll: Unit = runner.close()

  private def run(sql: String): (String, String) = runner.results(
    KnownDifferences.Entry(sql, "", KnownDifferences.Language.Sql, sql, "", "")
  )

  /** The engine returns DuckDB's rows */
  private def sameAsDuckDB(sql: String): Unit =
    val (duckdb, engine) = run(sql)
    if duckdb.startsWith("error") then
      fail(s"DuckDB rejects ${sql}: ${duckdb}")
    engine shouldBe duckdb

  /** The engine rejects the query with `message`, whatever DuckDB does */
  private def rejected(sql: String, message: String): Unit =
    val (_, engine) = run(sql)
    engine shouldContain "error"
    engine shouldContain message

  private val lr =
    "with l(a, x) as (values (1, 'p'), (2, 'q'), (null, 'r'), (2, 's')), " +
      "r(b, a) as (values (1, 1), (1, 1), (null, 2)) "

  test("should read SEMI and ANTI JOIN as DuckDB does") {
    for kind <- Seq("semi", "ANTI") do
      sameAsDuckDB(s"${lr}select a, x from l ${kind} join r on l.a = b")
      sameAsDuckDB(s"${lr}select l.a, l.x from l ${kind} join r on l.a = r.b and r.a = 1")
      sameAsDuckDB(s"${lr}select a, x from l ${kind} join r using (a)")
      sameAsDuckDB(s"${lr}select t.x from l as t ${kind} join r as u using (a)")
      sameAsDuckDB(
        s"${lr}select count(*) as n from l ${kind} join r on l.a = b join r as s on l.a = s.a"
      )
  }

  test("should chain SEMI and ANTI JOIN and read a bare ON condition") {
    sameAsDuckDB(s"${lr}select a, x from l semi join r using (a) anti join r as s on l.a = s.b")
    sameAsDuckDB(s"${lr}select a, x from l semi join r using (a) semi join r as s using (a)")
    sameAsDuckDB(
      "with l(a) as (values (1), (2)), r(f) as (values (true), (false)) " +
        "select a from l semi join r on f"
    )
  }

  test("should reject a SEMI JOIN of two relations of the same name") {
    rejected(s"${lr}select count(*) from l semi join l using (a)", "Duplicate table name l")
    rejected(
      s"${lr}select count(*) from l as t anti join r as t using (a)",
      "Duplicate table name t"
    )
  }

  test("should reject POSITIONAL JOIN and SEMI JOIN USING over a join") {
    rejected(s"${lr}select count(*) from l positional join r", "POSITIONAL JOIN is not supported")
    rejected(
      s"${lr}select count(*) from (l cross join r as s) semi join r using (a)",
      "needs a name for each side"
    )
    rejected(s"${lr}select count(*) from l semi join r", "needs ON or USING")
  }

  test("should read IGNORE NULLS inside a call's parentheses") {
    val t = "from (values (1, null), (2, 3), (3, null)) as t(i, a)"
    sameAsDuckDB(s"select i, first_value(a ignore nulls) over (order by i) as x ${t}")
    sameAsDuckDB(s"select i, last_value(a ignore nulls) over (order by i) as x ${t}")
    sameAsDuckDB(s"select i, nth_value(a, 1 ignore nulls) over (order by i) as x ${t}")
    sameAsDuckDB(s"select i, first_value(a respect nulls) over (order by i) as x ${t}")
  }

  test("should reject IGNORE NULLS where it can't be read") {
    val t = "from (values (1, null), (2, 3)) as t(i, a)"
    rejected(s"select count(a ignore nulls) over () as x ${t}", "IGNORE NULLS")
    rejected(s"select first_value(a ignore nulls) as x ${t}", "needs an OVER clause")
    rejected(s"select first_value(a ignore nulls) ignore nulls over () as x ${t}", "given twice")
    rejected(s"select a ignore nulls as x ${t}", "IGNORE")
    // DuckDB rejects FILTER on a window function too; the OVER after FILTER is read
    rejected(
      s"select first_value(a ignore nulls) filter (where i > 1) over (order by i) as x ${t}",
      "FILTER"
    )
  }

end SqlParserDuckDBTest
