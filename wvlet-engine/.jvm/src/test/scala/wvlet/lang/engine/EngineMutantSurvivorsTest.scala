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

import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.uni.test.UniTest

/**
  * Queries whose rows changed under a mutant of replay/mutants that no other test noticed: each
  * must return DuckDB's rows
  */
class EngineMutantSurvivorsTest extends UniTest:
  private val values = EngineConformance(".", Nil, _ => ())
  private val tpch   = EngineConformance.tpch(OptimizerOptions())

  override def afterAll: Unit =
    values.close()
    tpch.close()

  test("keep IS DISTINCT FROM and IS NOT DISTINCT FROM apart (key-06)") {
    values.assertSqlMatches("""select count(*) filter (where a is distinct from b) as x,
        |  count(*) filter (where a is not distinct from b) as y
        |from (values (1, 1), (2, 3), (3, 4), (3, null)) as t(a, b)""".stripMargin)
  }

  test("keep sum(distinct) of a group apart in shared groups (key-09)") {
    tpch.assertSqlMatches("""select n_regionkey, n_name, sum(distinct s_suppkey % 4) as d
        |from supplier, nation
        |where s_nationkey = n_nationkey and n_regionkey in (
        |  select n_regionkey from (
        |    select n_regionkey, rank() over (order by sum(distinct s_suppkey % 4) desc) as ranking
        |    from supplier, nation where s_nationkey = n_nationkey group by n_regionkey) x
        |  where ranking <= 1)
        |group by n_regionkey, n_name""".stripMargin)
  }

  test("keep the NULLs of an outer join under NOT IN of an empty subquery (null-02)") {
    tpch.assertSqlMatches(
      """select count(*) as c
        |from nation left join (select s_nationkey, s_suppkey from supplier where s_suppkey < 5) s
        |  on n_nationkey = s_nationkey
        |where not (s_suppkey in (select r_regionkey from region where r_regionkey > 100))"""
        .stripMargin
    )
  }

  test("keep the unmatched rows of a full join (side-03)") {
    tpch.assertSqlMatches("""select count(*) as c, sum(n_nationkey) as s
        |from nation full join (
        |  select n2.n_regionkey as k from nation n2
        |  join region r2 on n2.n_regionkey = r2.r_regionkey
        |  join supplier s2 on s2.s_nationkey = n2.n_nationkey) x
        |on n_regionkey = x.k""".stripMargin)
  }

  /**
    * The engine's rows as text, sorted, for queries that DuckDB can't run in the SQL that Wvlet
    * generates for it
    */
  private def rows(sql: String): Seq[Seq[String]] = values
    .engineSqlRows(sql)
    .map(_.map(v => String.valueOf(v)).toSeq)
    .sortBy(_.mkString(","))

  test("keep a window function with IGNORE NULLS apart from one without (key-04)") {
    rows("""select i, last_value(x ignore nulls) over (order by i) as a,
           |  last_value(x) over (order by i) as b
           |from (values (1, 10), (2, null), (3, 30), (4, null)) as t(i, x)""".stripMargin) shouldBe
      Seq(
        Seq("1", "10", "10"),
        Seq("2", "10", "null"),
        Seq("3", "30", "30"),
        Seq("4", "30", "null")
      )
  }

  test("keep try_cast apart from cast (key-05)") {
    values.assertSqlMatches("""select s, try_cast(s as integer) as a,
        |  case when s = '1' then cast(s as integer) end as b
        |from (values ('1'), ('x')) as t(s)""".stripMargin)
  }

  test("keep LIKE apart from NOT LIKE (key-07)") {
    values.assertSqlMatches("""select s, s like 'a%' as a, s not like 'a%' as b
        |from (values ('abc'), ('bcd'), (null)) as t(s)""".stripMargin)
  }

  test("keep IN apart from NOT IN of the same list (key-08)") {
    values.assertSqlMatches("""select x, x in (1, 2) as a, x not in (1, 2) as b
        |from (values (1), (3), (null)) as t(x)""".stripMargin)
  }

  test("filter the right side of an ASOF join after the match (side-05)") {
    // Row 2 matches (15, 'b'), which the filter drops: it must not match (5, 'a') instead
    rows("""select l.id, r.v
           |from (values (1, 10), (2, 20)) as l(id, t)
           |asof join (values (5, 'a'), (15, 'b')) as r(t, v) on l.t >= r.t
           |where r.v = 'a'""".stripMargin) shouldBe Seq(Seq("1", "a"))
  }

end EngineMutantSurvivorsTest
