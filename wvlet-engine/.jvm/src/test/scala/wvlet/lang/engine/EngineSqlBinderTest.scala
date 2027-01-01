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

/** SQL queries whose grouping, HAVING, or subqueries the engine must read as DuckDB does */
class EngineSqlBinderTest extends DuckDBComparison:
  /** DuckDB and the engine both reject the query */
  private def bothReject(query: String): Unit =
    val (duckdb, engine) = results(query)
    duckdb shouldMatch {
      case s: String if s.startsWith("error:") =>
    }
    engine shouldMatch {
      case s: String if s.startsWith("error:") =>
    }

  test("should filter the single group with a HAVING without GROUP BY") {
    checkRows("select count(*) as n from (values (1), (2)) as t(a) having 1 = 0", "")
    checkRows("select count(*) as n from (values (1), (2)) as t(a) having 1 = 1", "(2)")
    checkRows("select max(a) as m from (values (1), (2)) as t(a) having max(a) > 1", "(2)")
    checkRows("select max(a) as m from (values (1), (2)) as t(a) having max(a) > 2", "")
    checkRows("select sum(a) from (values (1), (2)) as t(a) having sum(a) > 1 order by 1", "(3)")
    checkRows(
      "select count(*) from (values (1), (2)) as t(a) where a > 5 having count(*) = 0",
      "(0)"
    )
  }

  test("should reject a column outside aggregates with a HAVING without GROUP BY") {
    bothReject("select a from (values (1, 2), (3, 2)) as t(a, b) having true")
    bothReject("select a from (values (13), (14)) as t(a) where a = 13 having sum(a) > 11")
    bothReject("select count(i) as n from (values (5), (6)) as t(i) having t.i = 5")
  }

  test("should reject a column outside aggregates and group keys in SQL") {
    bothReject("select a, count(*) as n from (values (1), (2)) as t(a)")
    bothReject("select a + 1 as b, count(*) from (values (1), (2)) as t(a) group by a * 2")
    bothReject("select a, b, count(*) from (values (1, 2)) as t(a, b) group by a")
    bothReject("select a, count(*) from (values (1, 2)) as t(a, b) group by a having b > 0")
    bothReject("select a, count(*) from (values (1, 2)) as t(a, b) group by a order by b")
    checkRows("select a + 1, count(*) from (values (1, 2), (1, 3)) as t(a, b) group by a", "(2, 2)")
    checkRows("select t.a, max(b) from (values (1, 2), (1, 3)) as t(a, b) group by a", "(1, 3)")
  }

  test("should read a column outside aggregates as a list in flow") {
    val (_, engine) = resultsOfFlow(
      "from [[1, 2]] as t(a, b) group by a select a, b",
      "select 1, [2]"
    )
    engine shouldContain "(1, [2])"
  }

  test("should read a HAVING without GROUP BY in EXISTS as a filter of the one group") {
    checkRows(
      "select l.a from (values (1),(2)) as l(a) where exists (select count(*) from (values (1,10)) as r(b,c) having l.a > 1)",
      "(2)"
    )
  }

  test("should reject a correlated scalar subquery over groups, not aggregate its groups") {
    // DuckDB: (1, 2), (2, NULL); the engine aggregated the groups and gave (1, 1), (2, 0)
    val (_, grouped) = results(
      "select l.a, (select count(*) from (values (1,10),(1,11)) as r(b,c) group by b having b = l.a) j from (values (1),(2)) as l(a)"
    )
    grouped shouldMatch {
      case s: String if s.startsWith("error:") =>
    }
    // DuckDB: (1, 2), (2, NULL); the engine read the HAVING as a WHERE and gave (2, 0)
    val (_, ungrouped) = results(
      "select l.a, (select count(*) from (values (1,10),(1,11)) as r(b,c) having l.a = 1) j from (values (1),(2)) as l(a)"
    )
    ungrouped shouldMatch {
      case s: String if s.startsWith("error:") =>
    }
  }

  test("should reject an unknown column in the select list of a correlated EXISTS") {
    bothReject(
      "with s as (select 1 as c) select a from (values (1)) as t(a) where exists (select b from s where s.c = t.a)"
    )
    bothReject(
      "with s as (select 1 as c) select a from (values (1)) as t(a) where not exists (select b from s where s.c = t.a)"
    )
    bothReject(
      "with s as (select 1 as c) select a, exists (select b from s where s.c = t.a) from (values (1)) as t(a)"
    )
  }

  test("should reject an aggregate of outer columns only in a correlated EXISTS") {
    bothReject(
      "select l.a from (values (1),(2)) as l(a) where exists (select max(l.a) from (values (1,10)) as r(b,c) where r.b = l.a)"
    )
    bothReject(
      "select l.a, exists (select max(l.a) from (values (1,10)) as r(b,c) where r.b = l.a) as e from (values (1),(2)) as l(a)"
    )
  }

  test("should accept the select lists of correlated EXISTS that SQL accepts") {
    val l = "(values (1),(2)) as l(a)"
    val r = "(values (1,10)) as r(b,c)"
    checkRows(s"select l.a from ${l} where exists (select * from ${r} where r.b = l.a)", "(1)")
    checkRows(s"select l.a from ${l} where exists (select r.* from ${r} where r.b = l.a)", "(1)")
    checkRows(
      s"select l.a from ${l} where exists (select count(*) from ${r} where r.b = l.a)",
      "(1) (2)"
    )
    checkRows(
      s"select l.a from ${l} where exists (select max(r.c + l.a) from ${r} where r.b = l.a)",
      "(1) (2)"
    )
    checkRows(
      s"select l.a from ${l} where exists (select l.a, r.c, 1 from ${r} where r.b = l.a)",
      "(1)"
    )
    checkRows(
      s"select l.a from ${l} where exists (select b, count(c) from ${r} group by b having b = l.a)",
      "(1)"
    )
  }

  test("LIMIT and OFFSET apply in the order of the query, also with the largest limit") {
    val five = "(values (3), (1), (2), (5), (4)) t(x)"
    checkRows(s"(select x from ${five} order by x limit 3) offset 2", "(3)")
    checkRows(s"select x from (select x from ${five} order by x limit 3) offset 2", "(3)")
    checkRows(s"select x from ${five} order by x limit 3 offset 2", "(3) (4) (5)")
    checkRows(
      s"select x from ${five} order by x limit 9223372036854775807 offset 1",
      "(2) (3) (4) (5)"
    )
    checkRows(
      s"select count(*) as n from (select x from ${five} limit 9223372036854775807 offset 1)",
      "(4)"
    )
  }

end EngineSqlBinderTest
