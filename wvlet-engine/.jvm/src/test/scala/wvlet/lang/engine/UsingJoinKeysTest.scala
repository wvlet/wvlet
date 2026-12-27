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
package wvlet.lang.engine

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.codegen.WvletGenerator
import wvlet.lang.compiler.parser.ParserPhase
import wvlet.lang.engine.plan.ColumnNotFound
import wvlet.uni.test.UniTest

/** A key of a USING join read by the name of an input is the input's own, as on DuckDB */
class UsingJoinKeysTest extends UniTest:

  private val cte =
    """with t(id, k, b) as (values (1, 5, 1), (2, 7, 2), (3, 8, null)),
      |u(id, b) as (values (1, 1), (4, 9), (5, null)),
      |v(b, z) as (values (2, 'p'), (9, 'q'), (10, 'r')) """.stripMargin

  for sql <- List(
      "select t.id, b, t.b as x, u.b as y from t left join u using (b)",
      "select u.id, b, t.b as x, u.b as y from t right join u using (b)",
      "select t.id, u.id, b, t.b as x, u.b as y from t full join u using (b)",
      "select t.id, b, t.b as x, u.b as y from t join u using (b)",
      "select b, t.id, k, u.id as uid from (select * from t) as t full join u using (b)",
      "select u.* from t left join u using (b)",
      "select t.*, u.id from t right join u using (b)",
      "select v.* from t left join v using (b)",
      "select z, (select count(*) from t left join u using (b) where u.b is null and t.b = v.b) as n from v",
      "select z from v where exists (select u.b from t left join u using (b) where t.b = v.b)",
      "select u.b, v.b, b from ((t left join u using (b)) left join v using (b))",
      "select u.b from ((select * from t) as t left join u using (b))",
      "select t.k from t left join u using (b) where u.b is null",
      "select t.k from t left join u using (b) where u.b is not null",
      "select u.id from t right join u using (b) where t.b is null and b > 1",
      "select t.id, u.id from t full join u using (b) where u.b = 9 or t.b = 2",
      "select count(u.b), count(t.b), count(b), count(*) from t full join u using (b)",
      "select u.b, count(*) as n from t left join u using (b) group by u.b",
      "select t.k from t left join u using (b) group by t.k, u.b having u.b is null",
      "select k from t left join u using (b) order by u.b nulls first, k limit 1",
      "select u.b, v.b, b, z from t right join u using (b) left join v using (b)",
      "select t.b, u.b, v.b, b from t full join u using (b) full join v using (b)",
      "select t.b, u.b, z from t left join u using (b) join v on v.b = t.b or v.b = u.b",
      "select t.b, u.b, z from t left join u using (b), v where u.b is null and z = 'p'",
      "select b, k, z from (select k, b, u.b as c from t left join u using (b)) as x join v using (b)",
      "select x.k from (select t.k, u.b from t left join u using (b)) as x where x.b is null",
      "select distinct u.b from t left join u using (b)",
      "select u.b from t left join u using (b) union all select b from v",
      "select z from v where exists (select 1 from t left join u using (b) where u.b is null and t.b = v.b)",
      "select t.k from t left join u using (b) where exists (select 1 from v where v.b = t.b and u.b is null)",
      "select t.k from t left join u using (b) where u.b not in (select b from v) or u.b is null",
      "select t.k, sum(u.b) over (order by t.k) as s from t left join u using (b)",
      "select t.b, u.b from t left join (select b::bigint as b from u) as u using (b)"
    )
  do
    test(sql) {
      FlowRows.engineSql(cte + sql) shouldBe FlowRows.duckdb(cte + sql)
    }

  end for

  for sql <- List("select x.* from t", "select x.*", "select t.*, x.* from t left join u using (b)")
  do
    test(s"reject ${sql}") {
      intercept[ColumnNotFound](FlowRows.engineSql(cte + sql))
    }

  for sql <- List(
      "select id, b, k from t natural join u",
      "select id, b, k from t natural join (select 2 as b, 2 as ID) as w",
      "select t.id, b, z from t natural left join v",
      "select t.id, b, t.b as x, v.b as y from t natural left join v",
      "select b, k, z from t natural right outer join v",
      "select t.id, b, z from t natural full join v",
      "select count(*) from t natural inner join v where z = 'p'",
      "select k, z, m from t natural left join v natural left join (values ('p', 0)) as w(z, m)",
      "select * from (select id from t) as t natural join (select id from u) as u",
      "select z, k from (select * from t natural join v) as j",
      "select t.id, c, y from t natural join ((select id, b as y from u) as u left join (values (1, 5), (9, 7)) as w(c, k) on u.y = w.c)",
      "select x, b.id, c.k from (values (1, 5)) as a(x, k), (values (2)) as b(id) natural join (values (2, 9)) as c(id, k)",
      "select id, k, z from (select * from t) as t natural join (select * from v) as v"
    )
  do
    test(sql) {
      val expected = FlowRows.duckdb(cte + sql)
      FlowRows.engineSql(cte + sql) shouldBe expected
      FlowRows.duckdb(FlowRows.sqlFromSql(cte + sql)) shouldBe expected
    }

  end for

  for (sql, message) <- List(
      "select * from (select 1 as a) as t natural join (select 1 as a) as t" -> "give one an alias",
      "select * from (select 1 as a, 2 as a) as t natural join (select 1 as a) as u" ->
        "which an input has twice"
    )
  do
    test(s"reject ${sql}") {
      intercept[WvletLangException](FlowRows.engineSql(sql)).getMessage shouldContain message
    }

  test("write a NATURAL join as USING for a target without it") {
    val sql = "select * from t natural left join v"
    FlowRows.sqlFromSql(cte + sql) shouldContain "natural left join"
    FlowRows.sqlFromSql(cte + sql, DBType.Trino) shouldContain "using (b)"
  }

  test("list the common columns of a NATURAL join only when they are known") {
    def trino(sql: String): String = FlowRows.sqlFromSql(sql, DBType.Trino)
    for sql <- List(
        "select * from (values (1, 2)) as t(id, k) join x on t.id = x.id natural join (values (1, 3)) as w(id, c)",
        "select * from (select * from x) as p natural join (select * from y) as q"
      )
    do
      intercept[WvletLangException](trino(sql)).getMessage shouldContain "unknown columns"
    intercept[WvletLangException] {
      trino("select * from (select 1 as a) as t natural join (select 2 as b) as u")
    }.getMessage shouldContain "both inputs have"
  }

  test("match a NATURAL join after a comma and another join with the tables after the comma") {
    val sql =
      cte +
        "select u.id, t.id, c from u, t join v on t.b = v.b natural join (select 2 as id, 7 as c) as w order by 1"
    FlowRows.engineSql(sql) shouldBe FlowRows.duckdb(sql)
  }

  test("convert a NATURAL join to a join on the common columns, or fail without them") {
    def toFlow(sql: String): String = WvletGenerator(fromSQL = true).print(
      ParserPhase.parseOnly(CompilationUnit.fromSqlString(sql))
    )
    intercept[WvletLangException](toFlow("select * from t natural join u")).statusCode shouldBe
      StatusCode.NOT_IMPLEMENTED
    val values = "(values (1, 5), (2, 6)) as a(id, k)"
    for sql <- List(
        s"select * from ${values} natural left join (values (1, 7)) as b(id, z)",
        s"select x, b.id, c.k from (values (1, 5)) as a(x, k), (values (2)) as b(id) natural join (values (2, 9)) as c(id, k)",
        s"select a.id, z from ${values} natural join ((values (1, 7)) as b(id, z) left join (values (7, 5)) as c(y, k) on b.z = c.y)"
      )
    do
      FlowRows.engine(toFlow(sql)) shouldBe FlowRows.duckdb(sql)
  }

  test("reject a NATURAL join of inputs without a common column") {
    intercept[WvletLangException] {
      FlowRows.engineSql(cte + "select * from (select id from t) as t natural join v")
    }.getMessage shouldContain "both inputs have"
  }

  private val defs =
    """val t(id, k, b) = [[1, 5, 1], [2, 7, 2], [3, 8, null]]
      |val u(id, b) = [[1, 1], [4, 9], [5, null]]
      |val v(b, z) = [[2, 'p'], [9, 'q'], [10, 'r']]
      |""".stripMargin

  for (flow, sql) <- List(
      (
        "from t\nleft join u on b\nwhere u.b is null\nselect t.id",
        "select t.id from t left join u using (b) where u.b is null"
      ),
      (
        "from t\nleft join u on b\nselect b, t.id, k, u.id as uid",
        "select b, t.id, k, u.id from t left join u using (b)"
      ),
      (
        "from t\nleft join u on b\nadd u.b as y\nwhere y is null\norder by k\nlimit 1\nselect k, y",
        "select k, u.b from t left join u using (b) where u.b is null order by k limit 1"
      ),
      (
        "from t\nfull join u on b\nwhere t.b is null or u.b is null\nselect b\ndedup",
        "select distinct b from t full join u using (b) where t.b is null or u.b is null"
      ),
      (
        "from t\nleft join u on b\nleft join v on u.b = v.b\nselect b, k, z",
        "select t.b, k, z from t left join u using (b) left join v on u.b = v.b"
      ),
      (
        "from t\nleft join u on b\ngroup by k\nagg u.b.max as m",
        "select k, max(u.b) from t left join u using (b) group by k"
      )
    )
  do
    test(s"flow: ${flow.replace("\n", " | ")}") {
      val expected = FlowRows.duckdb(cte + sql)
      FlowRows.engine(defs + flow) shouldBe expected
      FlowRows.generated(defs + flow) shouldBe expected
    }

  end for

  test("return the merged key once, first, when an input's own key is read") {
    val flow = "from t\nleft join u on b\nwhere u.b is null"
    val sql  = "select b, t.id, k, u.id from t left join u using (b) where u.b is null"
    FlowRows.engine(defs + flow) shouldBe FlowRows.duckdb(cte + sql)
  }

end UsingJoinKeysTest
