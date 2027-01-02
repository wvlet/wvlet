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
package wvlet.lang.compiler.fusion

import wvlet.lang.api.Span.NoSpan
import wvlet.lang.compiler.codegen.WvletGenerator
import wvlet.lang.model.DataType
import wvlet.lang.model.expr.*
import wvlet.uni.test.UniTest

class QueryFusionTest extends UniTest:
  private def sql(name: String, q: String) = ExtractionInput(name, q, isSQL = true)
  private def wv(name: String, q: String)  = ExtractionInput(name, q, isSQL = false)

  private def extract(inputs: ExtractionInput*): ExtractionReport = ModelExtractor.extract(inputs)

  private def modelText(m: FusedModel): String = WvletGenerator().print(m.modelDef)

  private def queryText(m: FusedModel, name: String): String = WvletGenerator().print(
    m.queries.find(_.block.source.name == name).get.rewritten
  )

  test("share one aggregation for queries with the same filter and keys") {
    val r = extract(
      sql("q1.sql", "select a, sum(b) as s from t where c = 1 group by a"),
      sql("q2.sql", "select a, max(b) as m from t where c = 1 group by a")
    )
    r.models.size shouldBe 1
    val m = r.models.head
    m.kind shouldBe FusionKind.Aggregate
    m.name shouldBe "t_by_a"
    val text = modelText(m)
    text shouldContain "where c = 1"
    text shouldContain "sum(b) as s"
    text shouldContain "max(b) as m"
    // No mask when the filters are the same
    text.contains("count_if") shouldBe false
    queryText(m, "q2.sql") shouldContain "select a, m"
  }

  test("mask the aggregates of queries whose filters differ, and restore their groups") {
    val r = extract(
      sql("q1.sql", "select a, sum(b) as s from t where c = 1 group by a"),
      sql("q2.sql", "select a, count(*) as n from t where d > 3 group by a")
    )
    val m    = r.models.head
    val text = modelText(m)
    text shouldContain "where (c = 1 or d > 3)"
    text shouldContain "sum(if c = 1 then"
    text shouldContain "count_if(d > 3) as n"
    // The formatter parenthesizes `=` in a call, which would otherwise name an argument
    text shouldContain "count_if((c = 1)) as rows_q1"
    queryText(m, "q1.sql") shouldContain "where rows_q1 > 0"
    // q2's count is its group count too, so the model computes it once
    queryText(m, "q2.sql") shouldContain "where n > 0"
  }

  test("keep the conjuncts all queries share outside the disjunction") {
    val r = extract(
      sql("q1.sql", "select a, sum(b) as s from t where e = 'x' and c = 1 group by a"),
      sql("q2.sql", "select a, sum(b) as s2 from t where c = 2 and e = 'x' group by a")
    )
    modelText(r.models.head) shouldContain "where e = 'x' and (c = 1 or c = 2)"
  }

  test("keep an or of a filter apart from the next filter") {
    val filters = "from t where a = 1 or b = 2 where c = 3 group by e"
    val r       = extract(
      wv("q1.wv", s"${filters} agg b.sum as s"),
      wv("q2.wv", s"${filters} agg b.max as m")
    )
    modelText(r.models.head) shouldContain "where (a = 1 or b = 2) and c = 3"
  }

  test("fuse aggregations over all rows without a group count") {
    val r = extract(
      sql("q1.sql", "select count(*) as c1, avg(b) as a1 from t where c between 1 and 20"),
      sql("q2.sql", "select count(*) as c2, avg(b) as a2 from t where c between 21 and 40")
    )
    val m    = r.models.head
    val text = modelText(m)
    m.name shouldBe "t_totals"
    text shouldContain "count_if(c between 1 and 20) as c1"
    text.contains("rows_q1") shouldBe false
    queryText(m, "q1.sql") shouldBe "from t_totals\nselect c1, a1"
  }

  test("fuse .wv and .sql queries, aliases, and grouping ordinals alike") {
    val r = extract(
      sql("q1.sql", "select x.a, sum(x.b) as s from t as x where x.c = 1 group by 1"),
      wv("q2.wv", "from t where c = 2 group by a agg b.max as m, _.count as n")
    )
    r.models.size shouldBe 1
    val text = modelText(r.models.head)
    text shouldContain "group by a"
    text shouldContain "max(if c = 2 then"
    text shouldContain "count_if((c = 2)) as n"
  }

  test("join and filter once for queries over the same joined tables") {
    val r = extract(
      sql(
        "j1.sql",
        "select d.y, sum(s.p) from s join d on s.dk = d.k where d.y = 2000 group by d.y order by 1"
      ),
      wv("j2.wv", "from s as x join d as z on x.dk = z.k where z.m = 12 select x.i, z.dt")
    )
    r.models.size shouldBe 1
    val m = r.models.head
    m.kind shouldBe FusionKind.Rows
    val text = modelText(m)
    text shouldContain "join d on s.dk = d.k"
    text shouldContain "where (d.y = 2000 or d.m = 12)"
    text shouldContain "d.y = 2000 as in_q1"
    text shouldContain "s.i as i"
    queryText(m, "j1.sql") shouldContain "where in_q1"
    queryText(m, "j1.sql") shouldContain "group by y"
    queryText(m, "j2.wv") shouldContain "select i, dt"
  }

  test("share a join on a quoted column under other aliases") {
    def query(o: String) =
      s"""select c.a, sum(${o}.v) as s from orders ${o} join c on ${o}."OrderKey" = c.k group by c.a"""
    extract(sql("q1.sql", query("o")), sql("q2.sql", query("x"))).models.size shouldBe 1
  }

  test("leave out queries that fusion can't handle, with the reason") {
    val r = extract(
      sql("outer.sql", "select * from s left join d on s.dk = d.k"),
      sql("lone.sql", "select a from u where c = 1"),
      sql("v1.sql", "select a, sum(b) from t where random() < 0.5 group by a"),
      sql("v2.sql", "select a, sum(b) from t where c = 1 group by a")
    )
    r.models shouldBe Nil
    val reasons = r.skipped.toMap
    reasons("outer.sql") shouldContain "LeftOuterJoin"
    reasons("lone.sql") shouldContain "no other query"
    reasons.contains("v1.sql") shouldBe true
  }

  test("don't mask an aggregate that fusion doesn't know") {
    val r = extract(
      sql("q1.sql", "select a, sum(b) as s1, array_agg(b) as l from t where c = 1 group by a"),
      sql("q2.sql", "select a, sum(b) as s from t where c = 2 group by a"),
      sql("q3.sql", "select a, max(b) as m from t where c = 3 group by a")
    )
    r.models.size shouldBe 1
    r.models.head.queries.map(_.block.source.name) shouldBe List("q2.sql", "q3.sql")
    r.skipped shouldBe List("q1.sql" -> "unsupported: an unknown function")
    // The columns q1 added before it was left out are gone too
    r.render shouldNotContain "s1"
  }

  test("don't fuse queries over a model their own file defines") {
    val q = "model base = { from t }\nfrom base where c = 1 group by a agg b.sum as s"
    val r = extract(
      ExtractionInput("a.wv", q, false),
      ExtractionInput("b.wv", q.replace("c = 1", "c = 2"), false)
    )
    r.models shouldBe Nil
    r.skipped.map(_._2).head shouldContain "which its file defines"
  }

  test("don't fuse queries with functions or settings of their own file") {
    def leftOut(q: String, other: String): String =
      val r = extract(wv("a.wv", q), wv("b.wv", other))
      r.models shouldBe Nil
      r.skipped.toMap.apply("a.wv")
    val net = "def net(x: double): double = x * 0.9\nfrom t group by a agg sum(net(b)) as s"
    leftOut(net, net.replace("0.9", "0.8")) shouldContain "net, which its file defines"
    val rate = "val rate = 2\nfrom t group by a agg sum(b * rate) as s"
    leftOut(rate, rate.replace("= 2", "= 3")) shouldContain "rate, which its file defines"
    val use = "use schema s1\nfrom t group by a agg b.sum as s"
    leftOut(use, use.replace("s1", "s2")) shouldContain "UseSchema"
    // Names of tables, aliases, and columns aren't the model or value of that name
    List(
      "model t = { from raw.t }\nfrom raw.t as t group by t.a agg sum(t.b) as s",
      "model s = { from raw.t }\nfrom raw.t group by a agg b.sum as s",
      "val b = 2\nfrom raw.t as p group by p.a agg sum(p.b) as s",
      "flow f = { stage x = from u }\nfrom raw.t group by a agg b.sum as s"
    ).foreach { q =>
      extract(wv("a.wv", q), wv("b.wv", q)).models.size shouldBe 1
    }
  }

  test("don't fuse SQL queries that group by an alias of another value") {
    def byDay(unit: String) =
      s"select date_trunc('${unit}', ts) as d, sum(x) as s from t group by d"
    val r = extract(sql("q1.sql", byDay("day")), sql("q2.sql", byDay("month")))
    r.models shouldBe Nil
    r.skipped.head._2 shouldContain "group by the alias d"
    def quoted(unit: String) = byDay(unit)
      .replace("as d", "as \"Day\"")
      .replace("by d", "by \"Day\"")
    extract(sql("q1.sql", quoted("day")), sql("q2.sql", quoted("month"))).models shouldBe Nil
    def byName(t: String) =
      s"select ${t}.name as name, sum(p.x) as s from u join p on u.id = p.uid group by name"
    extract(sql("q1.sql", byName("u")), sql("q2.sql", byName("p"))).models shouldBe Nil
    extract(
      sql("q1.sql", "select t.a as a, sum(b) as s from t group by a"),
      sql("q2.sql", "select a, max(b) as m from t group by a")
    ).models.size shouldBe 1
  }

  test("don't take a window call or a column for an aggregation") {
    List("from t select a, b.sum() over (partition by a) as s", "from t as p select p.a, p.max")
      .foreach { q =>
        extract(wv("q1.wv", q), sql("q2.sql", "select count(*) as n from t")).models shouldBe Nil
      }
    // An aggregation inside the call still is one
    extract(
      sql("q1.sql", "select a, sum(sum(b)) over (order by a) as s from t group by a"),
      sql("q2.sql", "select a, max(b) as m from t group by a")
    ).models.size shouldBe 1
  }

  test("keep the name of a qualified column without an alias") {
    val r = extract(
      sql("q1.sql", "select x.a as k, sum(x.b) as s from t x group by x.a"),
      sql("q2.sql", "select x.a, sum(x.b) as s2 from t x group by x.a order by a")
    )
    queryText(r.models.head, "q2.sql") shouldContain "k as a"
    val fields = extract(
      sql("q1.sql", "select addr.city as k, sum(b) as s from t group by addr.city"),
      sql("q2.sql", "select addr.city, sum(b) as s2 from t group by addr.city order by city")
    )
    queryText(fields.models.head, "q2.sql") shouldContain "k as city"
  }

  test("don't fuse different grouping keys or join conditions") {
    val r = extract(
      sql("q1.sql", "select a, sum(b) from t group by a"),
      sql("q2.sql", "select c, sum(b) from t group by c")
    )
    r.models shouldBe Nil
    val j = extract(
      sql("j1.sql", "select s.i from s join d on s.dk = d.k"),
      sql("j2.sql", "select s.i from s join d on s.k2 = d.k")
    )
    j.models shouldBe Nil
  }

  test("skip a query that Wvlet has no form of, and report the others") {
    val r = extract(
      sql("q1.sql", "select a, sum(b) as s from t group by a"),
      sql("q2.sql", "select a, max(b) as m from t group by a"),
      sql("q3.sql", "select a, min(b) as n from t group by a order by a limit 10 offset 5")
    )
    r.models.flatMap(_.queries.map(_.block.source.name)) shouldBe List("q1.sql", "q2.sql")
    r.render shouldContain "q3.sql: "
    r.render shouldContain "OFFSET can't be converted to Wvlet"
  }

  test("keep the addition of SQL in extracted models") {
    val r = extract(
      sql("q1.sql", "select a, sum('1' + b) as s from t group by a"),
      sql("q2.sql", "select a, max('1' + b) as m from t group by a")
    )
    r.render shouldContain "sql\"(${'1'} + ${b})\""
    r.files.map(_._2).mkString shouldContain "sql\"(${'1'} + ${b})\""
  }

  test("don't share a text + of SQL with Wvlet, where it joins texts") {
    val r = extract(
      sql("q1.sql", "select a, sum('1' + b) as s from t group by a"),
      wv("q2.wv", "from t group by a agg max('1' + b) as m")
    )
    r.models shouldBe Nil
  }

  test("leave out only the query whose rewrite has no form in Wvlet, and say why") {
    val r = extract(
      sql("q1.sql", "select t.x from t join u on t.id = u.id"),
      sql("q2.sql", "select t.y from t join u on t.id = u.id"),
      sql("q3.sql", "select -t.x as x from t join u on t.id = u.id order by t.x + 0")
    )
    r.models.flatMap(_.queries.map(_.block.source.name)) shouldBe List("q1.sql", "q2.sql")
    r.skipped.map(_._1) shouldBe List("q3.sql")
    r.skipped.head._2 shouldContain "can't be converted to Wvlet"
  }

  test("share a model of SQL queries of which one adds to a text") {
    val r = extract(
      sql("q1.sql", "select a, sum('1' + b) as s from t group by a"),
      sql("q2.sql", "select a, max(b) as m from t group by a")
    )
    r.models.size shouldBe 1
    val mixed = extract(
      wv("q1.wv", "from t group by a agg max('1' + b) as m"),
      sql("q2.sql", "select a, sum(b) as s from t group by a")
    )
    mixed.models.size shouldBe 1
    mixed.render shouldNotContain "sql\""
  }

  test("don't take casts to different types as the same expression") {
    val r = extract(
      sql("q1.sql", "select sum(b) as s from t group by cast(a as integer)"),
      sql("q2.sql", "select max(b) as m from t group by cast(a as varchar)")
    )
    r.models shouldBe Nil
  }

  test("don't take typed literals of different types as the same expression") {
    val r = extract(
      sql("q1.sql", "select sum(b) as s from t group by a / bigint '2'"),
      sql("q2.sql", "select max(b) as m from t group by a / double '2'")
    )
    r.models shouldBe Nil
    val same = extract(
      sql("q1.sql", "select sum(b) as s from t group by a / bigint '2'"),
      sql("q2.sql", "select max(b) as m from t group by a / bigint '2'")
    )
    same.models.size shouldBe 1
  }

  test("don't take JSON functions that return different types as the same expression") {
    def key(returning: DataType) = ExprKey.of(
      JsonPathFunction(
        isQuery = false,
        input = UnquotedIdentifier("a", NoSpan),
        path = UnquotedIdentifier("p", NoSpan),
        returning = Some(returning),
        wrapper = JsonWrapper.Without,
        omitQuotes = false,
        onEmpty = JsonBehavior.Null,
        onEmptyDefault = None,
        onError = JsonBehavior.Null,
        onErrorDefault = None,
        span = NoSpan
      )
    )
    key(DataType.LongType) shouldBe key(DataType.LongType)
    key(DataType.LongType) shouldNotBe key(DataType.DoubleType)
  }

  test("don't share a call that gives another value each time") {
    for f <- List("uuid", "uuidv7", "nanoid", "ulid_string", "shuffle") do
      val r = extract(
        sql("q1.sql", s"select sum(b) as s from t group by ${f}()"),
        sql("q2.sql", s"select max(b) as m from t group by ${f}()")
      )
      r.models shouldBe Nil
  }

  test("write files whose names differ in more than case") {
    val r = extract(
      sql("Daily.sql", "select a, sum(b) as s from t group by a"),
      sql("daily.sql", "select a, max(b) as m from t group by a")
    )
    val paths = r.files.map(_._1)
    paths.size shouldBe 3
    paths.map(_.toLowerCase).distinct.size shouldBe 3
  }

end QueryFusionTest
