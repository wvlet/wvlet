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
package wvlet.lang.engine.dispatch

import wvlet.lang.api.v1.query.PlanFeatures
import wvlet.lang.api.v1.query.QueryTemplate
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.lang.model.plan.Query
import wvlet.lang.model.plan.Relation
import wvlet.uni.test.UniTest

class QueryTemplatesTest extends UniTest:
  private val scope = TemplateScope("alice", "default")

  // A new compiler each time, as after a restart
  private def planOf(unit: CompilationUnit): Relation =
    val ctx = Compiler(CompilerOptions(workEnv = WorkEnv("."))).compileSingleUnit(unit).context
    GenSQL.expand(lastQueryOf(unit), ctx)

  private def lastQueryOf(unit: CompilationUnit): Relation =
    var query = Option.empty[Relation]
    unit
      .resolvedPlan
      .traverseOnce { case q: Query =>
        query = Some(q)
      }
    query.get

  private def sqlPlan(sql: String): Relation   = planOf(CompilationUnit.fromSqlString(sql))
  private def flowPlan(text: String): Relation = planOf(
    CompilationUnit.fromWvletString(text.stripMargin)
  )

  private def formOf(r: Relation): String          = NormalForm().write(r)
  private def template(r: Relation): QueryTemplate = QueryTemplates.of(r, scope)._1

  private def same(a: Relation, b: Relation): Unit =
    // The forms first, which tell what differs
    formOf(a) shouldBe formOf(b)
    template(a) shouldBe template(b)

  private def different(a: Relation, b: Relation): Unit = template(a) shouldNotBe template(b)

  private def sameSql(a: String, b: String): Unit      = same(sqlPlan(a), sqlPlan(b))
  private def differentSql(a: String, b: String): Unit = different(sqlPlan(a), sqlPlan(b))

  test("should leave out literals") {
    sameSql(
      "select id from orders where day = '2026-01-01' and price > 10",
      "select id from orders where day = '2026-12-31' and price > 2.5"
    )
    sameSql(
      "select id from orders where day >= date '2026-01-01' limit 10",
      "select id from orders where day >= cast('2026-02-01' as date) limit 500"
    )
    sameSql(
      "select id from orders where country in ('jp') and x > -1",
      "select id from orders where country in ('us', 'fr', 'de') and x > 1"
    )
    sameSql("select * from events_20260101", "select * from events_20261231")
  }

  test("should never write a literal in the normal form") {
    val form = formOf(sqlPlan("""select upper('secret1'), case when a like 'secret2%' then 'secret3' end,
          |  sum(x) filter (where k = 'secret4') over (partition by concat(b, 'secret5'))
          |from t join (values ('secret6', 987654)) as v(c, d) on t.c = v.c
          |where a in ('secret7', 'secret8') and b between 'secret9' and 987654
          |  and exists (select 1 from s where s.k = 'secret10' and s.t > timestamp '2026-01-02 03:04:05')
          |limit 987654""".stripMargin))
    form.contains("secret") shouldBe false
    form.contains("987654") shouldBe false
    form.contains("2026") shouldBe false
  }

  test("should ignore layout, case, comments, and aliases") {
    sameSql(
      "select o.id, sum(o.price) as total from orders o where o.price > 1 and o.id < 5 group by o.id",
      """SELECT x.ID, -- the order
        |  SUM(x.price) AS t
        |FROM orders AS x
        |WHERE x.id < 7 AND (x.price > 3)
        |GROUP BY x.id""".stripMargin
    )
    sameSql(
      "select a.id from a join b on a.id = b.id where a.x > 1",
      "select a.id from a, b where b.id = a.id and 1 < a.x"
    )
  }

  test("should give SQL and flow forms of a plan one template") {
    val v  = "(values (1, 'a', 2.5)) as t(id, name, price)"
    val fv = "[[1, 'a', 2.5]] as t(id, name, price)"
    same(
      sqlPlan(
        s"select name, sum(price) as s from ${v} where id > 1 group by name order by s desc limit 3"
      ),
      flowPlan(s"""from ${fv}
        |where id > 5
        |group by name
        |agg price.sum as total
        |order by total desc
        |limit 10""")
    )
    same(
      sqlPlan(s"select count(*) as n from ${v} where id = 1 and name = 'a'"),
      flowPlan(s"""from ${fv}
        |where name = 'b'
        |where id = 2
        |agg _.count as n""")
    )
    same(
      sqlPlan(s"select name, sum(price) from ${v} group by name having sum(price) > 10"),
      flowPlan(s"""from ${fv}
        |group by name
        |agg price.sum as total
        |where total > 5""")
    )
    same(
      sqlPlan(s"select id, name, price, price * 2 as twice from ${v}"),
      flowPlan(s"""from ${fv}
        |add price * 3 as triple""")
    )
    same(
      sqlPlan("select a.x, b.y from a left join b on a.id = b.id"),
      flowPlan("""from a
        |left join b on a.id = b.id
        |select a.x, b.y""")
    )
    same(
      sqlPlan(s"select distinct name from ${v}"),
      flowPlan(s"""from ${fv}
        |select name
        |dedup""")
    )
  }

  test("should give a subquery, a WITH query, and a model of one plan one template") {
    val plain = sqlPlan("select id, x + 1 from (select id, x from t where x > 1) as s where id < 5")
    same(
      plain,
      sqlPlan("with s as (select id, x from t where x > 3) select id, x + 2 from s where id < 9")
    )
    same(
      plain,
      flowPlan("""model big(n: int) = {
        |  from t
        |  where x > n
        |  select id, x
        |}
        |
        |from big(10)
        |where id < 5
        |select id, x + 1 as y""")
    )
  }

  test("should separate different plans") {
    // Each is unlike all of the others
    val plans = Seq(
      "select id from t",
      "select id from u",
      "select id from s.t",
      "select name from t",
      "select id, name from t",
      "select name, id from t",
      "select distinct id from t",
      "select id from t where id > 1",
      "select id from t where id >= 1",
      "select id from t where id < 1",
      "select id from t where id <> 1",
      "select id from t where id = 1",
      "select id from t where id is null",
      "select id from t where id > 1 or name > 1",
      "select id from t where id > 1 and name > 1",
      "select id from t limit 1",
      "select id from t order by id",
      "select id from t order by id desc",
      "select id from t order by id limit 1",
      "select id from t order by name limit 1",
      "select id from (select id from t limit 1) where id > 1",
      "select id from t where id > 1 limit 1",
      "select count(*) from t",
      "select 1 from t",
      "select 1 from (select count(*) from t)",
      "select sum(id) from t",
      "select max(id) from t",
      "select sum(distinct id) from t",
      "select sum(id) from t group by name",
      "select sum(id) from t group by name, id",
      "select sum(id) from t group by 1",
      "select sum(id) from t group by 2",
      "select sum(id) from t group by rollup(name, id)",
      "select sum(id) over (partition by name) from t",
      "select sum(id) over (order by name) from t",
      "select t.id from t join u on t.id = u.id",
      "select u.id from t join u on t.id = u.id",
      "select t.id from t left join u on t.id = u.id",
      "select t.id from t join u on t.id = u.name",
      "select t.id from t cross join u",
      "select t.id from t join t as u on t.id = u.id",
      "select id from t union all select id from u",
      "select id from t union select id from u",
      "select id from t except select id from u",
      "select id from t intersect select id from u",
      "select id from t where id in (select id from u)",
      "select id from t where id in (select id from u where id > 1)",
      "select id from t where id not in (select id from u)",
      "select id from t where id > (select max(id) from u)",
      "select id from t where id > (select min(id) from u)",
      "select id from t where exists (select 1 from u where u.id = t.id)",
      "select id from t where exists (select 1 from u where u.id = t.name)",
      "select upper(name) from t",
      "select lower(name) from t",
      "select id + 1 from t",
      "select id - 1 from t",
      "select cast(id as varchar) from t",
      "select cast(id as bigint) from t",
      "select case when id > 1 then name end from t"
    )
    val forms = plans.map(p => template(sqlPlan(p)) -> p)
    forms.groupMap(_._1)(_._2).values.filter(_.size > 1).toSeq shouldBe Seq.empty
  }

  test("should tell a filter below a window or a limit from one above it") {
    different(
      sqlPlan("select * from (select id, sum(x) over () as s from t) as w where id > 1"),
      sqlPlan("select id, sum(x) over () as s from t where id > 1")
    )
    different(
      sqlPlan("select * from (select id from t order by x limit 5) as w where id > 1"),
      sqlPlan("select id from t where id > 1 order by x limit 5")
    )
  }

  test("should tell a query read twice from a copy with another condition") {
    val body = "select a.id from s as a join s as b on a.id = b.id"
    differentSql(
      s"with s as (select id from t where x > 1) ${body}",
      s"with s as (select id from t where y > 1) ${body}"
    )
    sameSql(
      s"with s as (select id from t where x > 1) ${body}",
      s"with s as (select id from t where x > 2) ${body}"
    )
  }

  test("should stay small for a long chain of projections") {
    val steps = (1 to 60).map(_ => "add x + x as x").mkString("\n")
    val form  = formOf(flowPlan(s"from [[1]] as t(x)\n${steps}"))
    (form.length < 5000) shouldBe true
  }

  test("should separate owners, profiles, and versions") {
    val q    = sqlPlan("select 1 from t")
    val mine = QueryTemplates.of(q, scope)._1
    mine.version shouldBe QueryTemplates.Version
    mine.hash.matches("[0-9a-f]{64}") shouldBe true
    Seq(
      TemplateScope("bob", "default"),
      TemplateScope("alice", "prod"),
      TemplateScope("alicede", "fault")
    ).foreach(s => QueryTemplates.of(q, s)._1 shouldNotBe mine)
  }

  test("should name a flow stage by its project, flow, and stage") {
    val s = QueryTemplates.ofStage("sales", "daily", "load", scope)
    s shouldBe QueryTemplates.ofStage("sales", "daily", "load", scope)
    s shouldNotBe QueryTemplates.ofStage("sales", "daily", "report", scope)
    s shouldNotBe QueryTemplates.ofStage("salesdaily", "", "load", scope)
    s shouldNotBe QueryTemplates.ofStage("sales", "daily", "load", TemplateScope("bob", "default"))
  }

  test("should count the parts of a plan") {
    QueryTemplates
      .of(
        sqlPlan("""select a.id, sum(b.x), rank() over (order by a.id)
            |from a join b on a.id = b.id
            |where a.id in (select id from c)
            |group by a.id order by a.id""".stripMargin),
        scope
      )
      ._2 shouldBe PlanFeatures(scans = 3, joins = 1, aggregates = 1, sorts = 1, windows = 1)
  }

  // The last query of each file of a folder that compiles
  private def corpus(folder: String): Seq[(String, Relation)] =
    val compiler = Compiler(
      CompilerOptions(sourceFolders = List(folder), workEnv = WorkEnv(folder))
    )
    compiler
      .localCompilationUnits
      .toSeq
      .flatMap { u =>
        try
          val ctx   = compiler.compileSingleUnit(u).context
          var query = Option.empty[Relation]
          u.resolvedPlan
            .traverseOnce { case q: Query =>
              query = Some(q)
            }
          query.map(q => u.sourceFile.fileName -> GenSQL.expand(q, ctx))
        catch
          case e: Exception =>
            None
      }

  test("should keep the hash of a query over builds and platforms") {
    // When this changes, raise QueryTemplates.Version
    template(
      sqlPlan(
        "select a.k, sum(a.v) as s from a join b on a.id = b.id where b.d > date '2026-01-01' group by a.k"
      )
    ) shouldBe QueryTemplate(1, "9b991052e24d2c2eff2eb101e461a295d82b0f839b122601a41efd2a133c445e")
  }

  test("should tell the columns of VALUES apart") {
    val v = "(values (1, 2)) as t(a, b)"
    differentSql(s"select a from ${v}", s"select b from ${v}")
    differentSql(s"select a from ${v} where b > 1", s"select a from ${v} where a > 1")
  }

end QueryTemplatesTest
