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

import wvlet.lang.api.v1.query.TemplateScope
import wvlet.lang.api.v1.query.PlanFeatures
import wvlet.lang.api.v1.query.QueryTemplate
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.lang.api.Span
import wvlet.lang.model.expr.NameExpr
import wvlet.lang.model.plan.PartitioningHint
import wvlet.lang.model.plan.PartitionWriteMode
import wvlet.lang.model.plan.PartitionWriteOption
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

  // Two inputs whose columns are known
  private val a = "(values (1, 2, 3)) as a(id, k, x)"
  private val b = "(values (1, 2, 3)) as b(id, k, x)"

  test("should tell a function over all rows from one over the rows of a limit or a group") {
    differentSql(
      "select id, sum(x) over () from t limit 5",
      "select id, sum(x) over () from (select id, x from t limit 5) s"
    )
    val groups =
      "(select k, count(*) c from t group by k) p join (select k, count(*) c from u group by k) q on p.k = q.k"
    differentSql(s"select p.c from ${groups}", s"select q.c from ${groups}")
    differentSql(
      "select p.n from (select row_number() over (order by k) n from t) p cross join (select row_number() over (order by k) n from t) q",
      "select q.n from (select row_number() over (order by k) n from t) p cross join (select row_number() over (order by k) n from t) q"
    )
  }

  test("should tell an expression below an outer join from one above it") {
    differentSql(
      s"select b.y from ${a} left join (select id, coalesce(x, 0) as y from ${b}) b on a.id = b.id",
      s"select coalesce(b.x, 0) from ${a} left join ${b} on a.id = b.id"
    )
    differentSql(
      s"select a.y from (select id, coalesce(x, 0) as y from ${a}) a right join ${b} on a.id = b.id",
      s"select coalesce(a.x, 0) from ${a} right join ${b} on a.id = b.id"
    )
    // An inner join has no rows without a match
    sameSql(
      s"select b.y from ${a} join (select id, coalesce(x, 0) as y from ${b}) b on a.id = b.id",
      s"select coalesce(b.x, 0) from ${a} join ${b} on a.id = b.id"
    )
  }

  test("should write what VALUES reads") {
    differentSql(
      "select v.x from t cross join lateral (values (t.a), (t.b)) as v(x)",
      "select v.x from t cross join lateral (values (t.c), (t.d)) as v(x)"
    )
    val max = sqlPlan("select x from (values ((select max(id) from t))) as v(x)")
    different(max, sqlPlan("select x from (values ((select min(id) from u))) as v(x)"))
    QueryTemplates.of(max, scope)._2.scans shouldBe 1
    sameSql("select x from (values (1), (2)) as v(x)", "select x from (values (-3)) as v(x)")
  }

  test("should tell the tables of unknown columns apart") {
    differentSql(
      "select x.a from (select * from t) x join (select * from u) y on x.id = y.id",
      "select x.a from (select * from t) y join (select * from u) x on x.id = y.id"
    )
    differentSql(
      "select 1 from t where exists (select 1 from (select * from u) s where k > 1)",
      "select 1 from t where exists (select 1 from (select * from u) s where t.k > 1)"
    )
    sameSql("select s.id from (select * from t) s", "select r.id from (select * from t) r")
    different(flowPlan("from t add a + 1 as b"), flowPlan("from t add to left a + 1 as b"))
    same(flowPlan("from t add a + 1 as b"), sqlPlan("select *, a + 1 as b from t"))
  }

  test("should read the names of ORDER BY and QUALIFY as SQL does") {
    Seq(a, "a").foreach { t =>
      differentSql(
        s"select 0 - x as x from ${t} order by x + 1 limit 5",
        s"select * from (select 0 - x as x from ${t}) s order by x + 1 limit 5"
      )
      differentSql(
        s"select 0 - x as x, row_number() over (order by k) r from ${t} qualify x > 1",
        s"select * from (select 0 - x as x, row_number() over (order by k) r from ${t}) s where x > 1"
      )
    }
    // A bare name is the output column in both
    sameSql(
      s"select 0 - x as x from ${a} order by x limit 5",
      s"select * from (select 0 - x as x from ${a}) s order by x limit 5"
    )
  }

  test("should tell the columns of a join apart") {
    val join =
      s"from ${a.replace("(values (1, 2, 3))", "[[1, 2, 3]]")} " +
        s"join ${b.replace("(values (1, 2, 3))", "[[1, 2, 3]]")} on a.k = b.k"
    different(
      flowPlan(s"${join} rename a.id as bid select bid"),
      flowPlan(s"${join} rename b.id as bid select bid")
    )
    Seq("full", "right").foreach { kind =>
      differentSql(
        s"select k from ${a} ${kind} join ${b} using (k)",
        s"select a.k from ${a} ${kind} join ${b} on a.k = b.k"
      )
    }
    sameSql(
      s"select k from ${a} join ${b} using (k)",
      s"select a.k from ${a} join ${b} on a.k = b.k"
    )
    differentSql(
      "select a.x from a natural join b cross join c",
      "select a.x from a cross join b natural join c"
    )
  }

  test("should tell the parts of raw SQL apart") {
    val vals = "val x = 'p'\nval y = 'q'\n"
    different(
      flowPlan(vals + "from sql\"select * from t where a = '${x}' and b = '${y}'\""),
      flowPlan(vals + "from sql\"select * from t where a = '${x}' or c = '${y}'\"")
    )
    different(
      flowPlan("from sql\"select a, b from t order by 1 limit 5\""),
      flowPlan("from sql\"select a, b from t order by 2 limit 5\"")
    )
    same(
      flowPlan("from sql\"select a, b from t where a > 1 order by f(a, 3), 2 desc limit 5\""),
      flowPlan("from sql\"select a, b from t where a > 7 order by f(a, 4), 2 desc limit 9\"")
    )
  }

  test("should tell files apart, but not the days or signatures of one") {
    def file(path: String) = flowPlan(s"from '${path}'")
    different(file("data/Orders.parquet"), file("data/orders.parquet"))
    different(
      file("https://h.example/export.csv?table=orders"),
      file("https://h.example/export.csv?table=customers")
    )
    different(file("s3://b/day?/orders.parquet"), file("s3://b/day?/users.parquet"))
    same(
      file("https://h.example/a.csv?table=orders&X-Amz-Date=1&X-Amz-Signature=abc"),
      file("https://h.example/a.csv?table=orders&X-Amz-Date=2&X-Amz-Signature=def")
    )
    same(file("s3://b/2026-01-01/a.parquet"), file("s3://b/2026-12-31/a.parquet"))
  }

  test("should tell the arguments of a call and the parameters of a lambda apart") {
    val firstOf = "def first_of(xs: any*): any = coalesce(xs)\n"
    different(
      flowPlan(s"${firstOf}from t select first_of(a, b) as c"),
      flowPlan(s"${firstOf}from t select first_of(b, a) as c")
    )
    differentSql(
      "select transform(xs, x -> x + 1) from t",
      "select transform(xs, x -> t.x + 1) from t"
    )
    sameSql("select transform(xs, x -> x + 1) from t", "select transform(xs, y -> y + 2) from t")
  }

  test("should tell the order apart that an aggregate or a subquery reads") {
    val byTime  = flowPlan("from t order by ts agg name.array_agg as names")
    val byPrice = flowPlan("from t order by price agg name.array_agg as names")
    different(byTime, byPrice)
    different(byTime, flowPlan("from t agg name.array_agg as names"))
    differentSql("select * from (select x from t order by x) s", "select x from t")
  }

  test("should tell which table a table name stands for") {
    differentSql(
      "select count(x.*) from t x left join u y on x.id = y.id",
      "select count(x.*) from t y left join u x on x.id = y.id"
    )
    differentSql(
      "select to_json(x) from t x join u y on x.id = y.id",
      "select to_json(x) from t y join u x on x.id = y.id"
    )
    sameSql(
      "select to_json(x) from t x join u y on x.id = y.id",
      "select to_json(p) from t p join u q on p.id = q.id"
    )
    different(
      flowPlan("from t as x join u as y on x.id = y.id sample 10 select x.a"),
      flowPlan("from t as y join u as x on x.id = y.id sample 10 select x.a")
    )
  }

  test("should tell calls apart that change the number of rows") {
    val all = "select count(*) from t"
    val xs  = "select count(*) from (select unnest(xs) as x from t) s"
    differentSql(xs, all)
    differentSql(xs, "select count(*) from (select unnest(ys) as x from t) s")
    differentSql("select count(*) from (select collect_set(x) as x from t) s", all)
  }

  test("should not take a name that an inner table may have from an outer query") {
    differentSql(
      "select 1 from t where exists (select 1 from a join b on a.id = b.id where k > 1)",
      "select 1 from t where exists (select 1 from a join b on a.id = b.id where t.k > 1)"
    )
    differentSql(
      "select 1 from t where exists (select 1 from (select a from u) where b = 1)",
      "select 1 from t where exists (select 1 from u where b = 1)"
    )
  }

  test("should keep the key columns of a join below another join") {
    val joins = s"from ${a} left join ${b} using (k) cross join c"
    differentSql(s"select b.* ${joins}", s"select b.id, b.x ${joins}")
  }

  test("should tell the files of lists and raw SQL apart") {
    different(
      flowPlan("from read_parquet(['orders.parquet'])"),
      flowPlan("from read_parquet(['users.parquet'])")
    )
    def raw(sql: String) = flowPlan(s"from sql\"${sql}\"")
    different(
      raw("select count(*) from read_parquet('orders.parquet')"),
      raw("select count(*) from read_parquet('users.parquet')")
    )
    different(raw("select * from 'a.csv'"), raw("select * from 'b.csv'"))
    same(
      raw("select * from log_20260101 where d = 'x/y'"),
      raw("select * from log_20261231 where d = 'z'")
    )
  }

  test("should keep the positions in the keys of raw SQL") {
    def raw(sql: String) = flowPlan(s"from sql\"${sql}\"")
    val nested           = "select a, b, c from t order by coalesce(trim(a), 'x'),"
    different(raw(s"${nested} 2 limit 5"), raw(s"${nested} 3 limit 5"))
    different(
      raw("select a, b, count(*) from t group by 1 order by 3"),
      raw("select a, b, count(*) from t group by 2 order by 3")
    )
    same(
      raw("select a from t group by 1 having count(*) > 5 limit 5, 10"),
      raw("SELECT a  FROM t -- a comment, 7\n GROUP BY 1 HAVING count(*) > 6 LIMIT 6, 20")
    )
  }

  test("should read long raw SQL") {
    val text = "it''s " * 20000
    val list = (1 to 20000).map(i => s"f(c${i})").mkString(", ")
    same(
      flowPlan(s"from sql\"select * from t where doc = '${text}' order by ${list}\""),
      flowPlan(s"from sql\"select * from t where doc = 'x' order by ${list}\"")
    )
    // Without its last quote
    formOf(flowPlan("from sql\"select 'x\"")).nonEmpty shouldBe true
  }

  test("should tell the output columns apart that HAVING reads") {
    differentSql(
      "select sum(a) as p, sum(b) as q from t group by k having p > 1",
      "select sum(a) as q, sum(b) as p from t group by k having p > 1"
    )
  }

  test("should tell how a query distributes its rows") {
    val hint = PartitioningHint(
      sqlPlan("select * from t"),
      List(
        PartitionWriteOption(PartitionWriteMode.HIVE_DISTRIBUTE_BY, List(NameExpr.fromString("a")))
      ),
      Span.NoSpan
    )
    different(hint, sqlPlan("select * from t"))
  }

  test("should keep the hash of a query over builds and platforms") {
    // When this changes, raise QueryTemplates.Version
    template(
      sqlPlan(
        "select a.k, sum(a.v) as s from a join b on a.id = b.id where b.d > date '2026-01-01' group by a.k"
      )
    ) shouldBe QueryTemplate(1, "1a478ba0fa8dbd96f3b8de049a1c880dd03249a22393947762a146246ed80989")
  }

  test("should tell the columns of VALUES apart") {
    val v = "(values (1, 2)) as t(a, b)"
    differentSql(s"select a from ${v}", s"select b from ${v}")
    differentSql(s"select a from ${v} where b > 1", s"select a from ${v} where a > 1")
  }

end QueryTemplatesTest
