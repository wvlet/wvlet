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
package wvlet.lang.engine.plan

import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.Context
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.lang.engine.WvletEngine
import wvlet.lang.model.plan.ExecuteQuery
import wvlet.lang.model.plan.ExecuteTasks
import wvlet.lang.model.plan.ExecutionPlan
import wvlet.lang.model.plan.Relation
import wvlet.uni.test.UniTest

/**
  * The value of a correlated scalar subquery for outer rows that match nothing: NULL, unless the
  * select item aggregates. The expected rows are DuckDB's (JVM, Scala.js, and Native)
  */
class ScalarSubqueryEmptyTest extends UniTest:
  private val compiler = Compiler(
    CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv("."), dbType = DBType.Wvlet)
  )

  private val outer = "(values (1), (2), (3), (cast(null as int))) as l(a)"
  private val inner = "(values (1, 10), (3, cast(null as int)), (cast(null as int), 7)) as r(b, c)"

  private def rows(unit: CompilationUnit): Seq[String] =
    val r = compiler.compileSingleUnit(unit)
    r.reportAllErrors
    given Context                                = r.context
    def find(e: ExecutionPlan): Option[Relation] =
      e match
        case ExecuteQuery(q: Relation) =>
          Some(q)
        case ExecuteTasks(ts) =>
          ts.flatMap(find).headOption
        case _ =>
          None
    val q = find(unit.executionPlan).getOrElse(fail(s"No query: ${unit.executionPlan}"))
    WvletEngine()
      .execute(GenSQL.expand(q, summon[Context]))
      .batches
      .flatMap(b => (0 until b.size).map(i => b.columns.map(_.get(i)).mkString("|")))
      .toSeq
      .sorted

  private def sql(query: String): Seq[String]  = rows(CompilationUnit.fromSqlString(query))
  private def flow(query: String): Seq[String] = rows(CompilationUnit.fromWvletString(query))

  /** The subquery's values for the keys 1 (c = 10), 2 (no row), 3 (c is NULL), and NULL */
  private def values(
      item: String,
      inner: String = inner,
      where: String = "r.b = l.a"
  ): Seq[String] = sql(
    s"select l.a, (select ${item} from ${inner} where ${where}) as v from ${outer}"
  ).map(_.split("\\|")(1))

  test("give NULL to unmatched rows for an item without an aggregate") {
    for (item, matched, nullValue) <- Seq(
        ("42", "42", "42"),
        ("'x'", "x", "x"),
        ("1 + 1", "2", "2"),
        ("case when true then 5 end", "5", "5"),
        ("coalesce(c, 0)", "10", "0"),
        ("c is null", "false", "true"),
        ("b is null", "false", "false"),
        ("not (c is null)", "true", "false"),
        ("case when c is null then 1 else 2 end", "2", "1"),
        ("concat('a', cast(c as varchar))", "a10", "a"),
        ("c is distinct from 10", "false", "true"),
        ("random() < 2", "true", "true"),
        ("(select 5)", "5", "5"),
        // Not an aggregate of this query
        ("(select count(*) from (values (1)) as z(q))", "1", "1"),
        ("distinct 42", "42", "42")
      )
    do
      (item, values(item)) shouldBe (item, Seq(matched, "null", nullValue, "null"))
      (item, values(item, s"(select * from ${inner} where c > 100) as r")) shouldBe
        (item, Seq("null", "null", "null", "null"))
  }

  test("give unmatched rows an aggregate's value over no rows") {
    for (item, expected) <- Seq(
        "count(*)"                                   -> Seq("1", "0", "1", "0"),
        "count(c)"                                   -> Seq("1", "0", "0", "0"),
        "count(*) + 1"                               -> Seq("2", "1", "2", "1"),
        "sum(c)"                                     -> Seq("10", "null", "null", "null"),
        "max(42)"                                    -> Seq("42", "null", "42", "null"),
        "coalesce(max(c), -1)"                       -> Seq("10", "-1", "-1", "-1"),
        "max(c) is null"                             -> Seq("false", "true", "true", "true"),
        "any_value(c) is null"                       -> Seq("false", "true", "true", "true"),
        "count(*) in (select 0)"                     -> Seq("false", "true", "false", "true"),
        "case when false then count(*) else 42 end"  -> Seq("42", "42", "42", "42"),
        "coalesce(sum(c) filter (where c > 100), 5)" -> Seq("5", "5", "5", "5")
      )
    do
      (item, values(item)) shouldBe (item, expected)
  }

  test("read a constant correlation key as itself over no rows") {
    // The item's 1 is also the grouping key, which is NULL in the unmatched rows' join
    values("count(*) + 1", where = "1 = l.a and r.b = 1") shouldBe Seq("2", "1", "1", "1")
    values("1", where = "1 = l.a and r.b = 1") shouldBe Seq("1", "null", "null", "null")
  }

  test("keep the NULL of unmatched rows in conditions, grouped queries, and nested subqueries") {
    val v = s"(select 42 from ${inner} where r.b = l.a)"
    sql(s"select l.a from ${outer} where ${v} is null") shouldBe Seq("2", "null")
    sql(s"select l.a from ${outer} where ${v} = 42") shouldBe Seq("1", "3")
    sql(s"select l.a from ${outer} where l.a = 1 or ${v} is null") shouldBe Seq("1", "2", "null")
    sql(s"select l.a, case when ${v} is null then 'n' else 'v' end as s from ${outer}") shouldBe
      Seq("1|v", "2|n", "3|v", "null|n")
    sql(s"select l.a, ${v} as v, count(*) as n from ${outer} group by l.a") shouldBe
      Seq("1|42|1", "2|null|1", "3|42|1", "null|null|1")
    sql(
      s"select l.a from ${outer} where l.a in (select m.k from (values (1), (2)) as m(k) where ${v
          .replace("l.a", "m.k")} is null)"
    ) shouldBe Seq("2")
  }

  test("hold EXISTS over an aggregation for every row") {
    for item <- Seq(
        "count(*)",
        "max(c)",
        "coalesce(max(c), 5)",
        "count(*) + 1, 2",
        "distinct count(*)",
        "count(*) in (select 0)",
        "sum(c) filter (where c > 99)",
        "case when true then 1 else count(*) end",
        "count(*) + l.a"
      )
    do
      for where <- Seq("r.b = l.a", "r.b < l.a") do
        val e = s"exists (select ${item} from ${inner} where ${where})"
        (item, sql(s"select l.a from ${outer} where ${e}")) shouldBe
          (item, Seq("1", "2", "3", "null"))
        (item, sql(s"select l.a from ${outer} where not ${e}")) shouldBe (item, Nil)
      val e = s"exists (select ${item} from ${inner} where r.b = l.a)"
      (item, sql(s"select l.a from ${outer} where l.a = 5 or ${e}").size) shouldBe (item, 4)
      (item, sql(s"select l.a, not ${e} as e from ${outer}")) shouldBe
        (item, Seq("1|false", "2|false", "3|false", "null|false"))
  }

  test("test the groups of EXISTS over a grouped aggregation") {
    for item <- Seq("count(*)", "max(c)", "count(*) + 1") do
      val e = s"exists (select ${item} from ${inner} group by b having b = l.a)"
      (item, sql(s"select l.a from ${outer} where ${e}")) shouldBe (item, Seq("1", "3"))
      (item, sql(s"select l.a from ${outer} where not ${e}")) shouldBe (item, Seq("2", "null"))
      (item, sql(s"select l.a from ${outer} where l.a = 5 or ${e}")) shouldBe (item, Seq("1", "3"))
  }

  test("filter the outer rows by a HAVING over outer columns in EXISTS over an aggregate") {
    for (e, expected) <- Seq(
        "exists"            -> Seq("2", "3"),
        "not exists"        -> Seq("1", "null"),
        "l.a = 5 or exists" -> Seq("2", "3")
      )
    do
      (
        e,
        sql(s"select l.a from ${outer} where ${e} (select count(*) from ${inner} having l.a > 1)")
      ) shouldBe (e, expected)
  }

  test("reject a WHERE over outer columns only in EXISTS over an aggregate") {
    for e <- Seq("exists", "not exists", "l.a = 5 or exists") do
      val ex = intercept[WvletLangException] {
        sql(s"select l.a from ${outer} where ${e} (select count(*) from ${inner} where l.a > 1)")
      }
      ex.getMessage shouldContain "a condition over outer columns only"
  }

  test("resolve a name that both relations have to the subquery in EXISTS over an aggregate") {
    sql(
      "select l.b from (values (1), (2)) as l(b) " +
        s"where exists (select count(*) from ${inner} where b = l.b)"
    ) shouldBe Seq("1", "2")
  }

  test("plan EXISTS without running the subqueries of its items") {
    sql(s"""select l.a from ${outer} where exists (
         |  select (select q from (values (1), (2)) as z(q)) from ${inner} where r.b = l.a
         |)""".stripMargin) shouldBe Seq("1", "3")
  }

  test("test the rows of EXISTS without an aggregate of its own") {
    for item <- Seq("1", "*", "c", "(select count(*) from (values (1)) as z(q))") do
      val e = s"exists (select ${item} from ${inner} where r.b = l.a)"
      (item, sql(s"select l.a from ${outer} where ${e}")) shouldBe (item, Seq("1", "3"))
  }

  test("reject unknown columns in EXISTS over an aggregation") {
    intercept[ColumnNotFound] {
      sql(
        s"select l.a from ${outer} where exists (select count(*) from ${inner} where r.nosuch = l.a)"
      )
    }.getMessage shouldContain "nosuch"
  }

  test("find a column of an outer query in the HAVING of a nested EXISTS") {
    sql("""select o.a from (values (1), (2)) as o(a) where exists (
          |  select exists (
          |    select r.b from (values (1, 5)) as r(b, c) group by r.b having max(r.c) > o.a
          |  ) as e
          |  from (values (1)) as m(x) where m.x > 0
          |)""".stripMargin) shouldBe Seq("1", "2")
  }

  test("reject subqueries of several columns") {
    for q <- Seq(
        s"select l.a, (select max(b), max(c) from ${inner} where r.b = l.a) as v from ${outer}",
        s"select l.a, (select b, c from ${inner} where r.b = l.a) + 1 as v from ${outer}",
        s"select (select 1, 2) as v",
        s"select l.a from ${outer} where l.a = (select b, c from ${inner} where r.b = l.a)",
        s"select l.a from ${outer} where l.a in (select b, c from ${inner} where r.b = l.a)",
        s"select l.a from ${outer} where l.a in (select b, c from ${inner})",
        s"select l.a from ${outer} where l.a not in (select b, c from ${inner})",
        s"select l.a from ${outer} where l.a = 9 or l.a in (select b, c from ${inner})"
      )
    do
      debug(q)
      intercept[WvletLangException](sql(q)).getMessage shouldContain
        "The subquery returns 2 columns, where one is expected"
  }

  test("evaluate a volatile value over no rows per row") {
    sql(s"""select count(distinct v) as n from (
         |  select (select count(*) + random() from ${inner} where r.b = l.a) as v
         |  from (values (20), (30), (40)) as l(a)
         |) as q""".stripMargin) shouldBe Seq("3")
  }

  test("evaluate a failing value over no rows only for unmatched rows") {
    def query(keys: String) =
      s"""select l.a, (
         |  select cast(case when count(*) = 0 then 'x' else '1' end as int) from ${inner}
         |  where r.b = l.a
         |) as v from (values ${keys}) as l(a)""".stripMargin
    sql(query("(1), (3)")) shouldBe Seq("1|1", "3|1")
    intercept[WvletLangException](sql(query("(1), (2)"))).getMessage shouldContain
      "Could not convert"
  }

  test("give NULL to unmatched rows in flow queries") {
    val l   = "[[1], [2], [3], [null]] as l(a)"
    val sub = "{ from [[1, 10], [3, null], [null, 7]] as r(b, c) where r.b = l.a select 42 }"
    flow(s"from ${l} select a, ${sub} as v") shouldBe Seq("1|42", "2|null", "3|42", "null|null")
    flow(s"from ${l} where ${sub} is null") shouldBe Seq("2", "null")
  }

end ScalarSubqueryEmptyTest
