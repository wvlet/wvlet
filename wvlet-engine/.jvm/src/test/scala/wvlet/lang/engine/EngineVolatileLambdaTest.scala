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

import wvlet.lang.compiler.*
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.uni.test.UniTest

/**
  * A lambda whose body calls a volatile function (`random()`, `uuid()`, a native function) makes
  * its call volatile: it is neither folded, shared, nor moved, as a plain `random()` isn't
  */
class EngineVolatileLambdaTest extends UniTest:
  private val conformance = EngineConformance.tpch(OptimizerOptions().withValidatePlans(true))

  override def afterAll: Unit = conformance.close()

  /** The engine's rows of a query */
  private def rows(source: SourceFile): Seq[Seq[Any]] =
    val unit     = CompilationUnit(source)
    val compiler = Compiler(
      CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv("."), dbType = DBType.Wvlet)
    )
    val r         = compiler.compileSingleUnit(unit)
    given Context = r.context
    val text      = source.getContentAsString
    val q         = EngineTPCHBench.queryOf(unit).getOrElse(fail(s"No query in ${text}"))
    conformance.engine.execute(GenSQL.expand(q, summon[Context])).rows.toList

  private def sql(q: String): Seq[Seq[Any]] = rows(SourceFile.fromString("q.sql", q))
  private def wv(q: String): Seq[Seq[Any]]  = rows(SourceFile.fromString("q.wv", q))

  // Enough elements that two rows don't keep the same ones
  private val sixty = (101 to 160).mkString("[", ", ", "]")

  /** Lambda calls over a constant list and over a column's list */
  private def volatileCalls(list: String): Seq[(String, String)] = Seq(
    "transform"        -> s"list_transform(${list}, lambda y: random())",
    "transform of sum" -> s"list_transform(${list}, lambda y: y + random())",
    "uuid"             -> s"list_transform(${list}, lambda y: uuid())",
    "nested transform" ->
      s"list_transform(${list}, lambda y: list_transform([1], lambda z: random())[1])",
    "nested over the parameter" ->
      s"list_transform(${list}, lambda y: list_reduce([1, y], lambda a, b: a + random()))",
    "transform of a volatile list" ->
      s"list_transform(list_transform(${list}, lambda y: random()), lambda z: z + 1)",
    "case"   -> s"list_transform(${list}, lambda y: case when y > 0 then random() else 0.5 end)",
    "reduce" -> s"list_reduce(list_concat(${list}, [2]), lambda a, b: random())",
    "reduce with init"  -> s"list_reduce(${list}, lambda a, b: a + random(), 0.5)",
    "filter"            -> s"list_filter(list_concat(${list}, ${sixty}), lambda y: random() < 0.5)",
    "zip_with"          -> s"zip_with(${list}, [2], lambda x, y: random())",
    "zip_with reversed" -> s"zip_with([2], ${list}, lambda x, y: x + random())"
  )

  for
    (kind, list) <- Seq("a constant list" -> "[1]", "a column's list" -> "[n_nationkey]")
    (name, call) <- volatileCalls(list)
  do
    test(s"draw per row: ${name} over ${kind}") {
      sql(s"select ${call} as x from nation").distinct.size shouldBe 25
      // Through a projection, whose column is read twice
      sql(
        s"select count(distinct x) as a, count(*) as b from (select ${call} as x from nation) as t where x = x"
      ) shouldBe Seq(Seq(25L, 25L))
    }

    test(s"find the same call when it is bound again: ${name} over ${kind}") {
      val grouped = sql(s"select ${call} as x, count(*) as c from nation group by ${call}")
      grouped.size shouldBe 25
      grouped.map(_(0)).distinct.size shouldBe 25
      val ordered = sql(
        s"select max(cast(${call} as varchar)) as x from nation order by max(cast(${call} as varchar))"
      )
      ordered.size shouldBe 1
    }

  end for

  private val draw = "list_transform([1], lambda y: random())[1]"

  test("count distinct draws of the reported query") {
    sql("""select count(distinct x[1]) as c
        |from (select list_transform([1], lambda y: random()) as x from (values (1), (2), (3)) as t(k)) as s
        |""".stripMargin) shouldBe Seq(Seq(3L))
  }

  test("draw per row next to aggregates") {
    sql(
      s"select n_regionkey, max(${draw}) as a, min(${draw}) as b from nation group by n_regionkey"
    ).forall(r => r(1) != r(2)) shouldBe true
    sql(s"select count(*) as c, ${draw} as x from nation").size shouldBe 1
    sql(s"select n_regionkey, ${draw} as x from nation group by n_regionkey")
      .map(_(1))
      .distinct
      .size shouldBe 5
  }

  test("draw once for a column that a filter and an outer query read") {
    sql(s"select x from (select ${draw} as x from orders) as t where x < 0.5 and x >= 0.5") shouldBe
      Nil
    val all  = sql("select count(*) as c from orders").head.head.asInstanceOf[Long]
    val kept = sql(s"select x from (select ${draw} as x from orders) as t where x < 0.5")
    (kept.size > 0 && kept.size < all) shouldBe true
    kept.forall(_.head.asInstanceOf[Double] < 0.5) shouldBe true
  }

  test("filter rows independently") {
    val all  = sql("select count(*) as c from orders").head.head.asInstanceOf[Long]
    val kept = sql(s"select count(*) as c from orders where ${draw} < 0.5")
      .head
      .head
      .asInstanceOf[Long]
    (kept > all / 4 && kept < all * 3 / 4) shouldBe true
  }

  test("draw twice for two calls in a row") {
    sql(s"select ${draw} as a, ${draw} as b from nation").forall(r => r(0) != r(1)) shouldBe true
  }

  test("evaluate scalar subqueries of lambdas over random() on their own") {
    val sample = "{ from lineitem select list_transform([1], x -> random()).list_extract(1).sum }"
    val r      = wv(s"from nation where n_nationkey = 0 select a = ${sample}, b = ${sample}").head
    (r(0) == r(1)) shouldBe false
  }

  test("draw per row in Wvlet, also through a SQL template") {
    for body <- Seq("random()", "uuid()", "(random() + x)", "sql\"random()\"") do
      wv(s"from nation select a = list_transform([1], x -> ${body})").distinct.size shouldBe 25
  }

  private val inlineRows = (1 to 25).map(i => s"[${i}]").mkString("[", ", ", "] as t(x)")

  test("generate an id per row and call in Wvlet") {
    for id <- Seq("uuidv7", "uuidv7()", "nanoid", "nanoid()", "nanoid(16)", "nanoid(40, 'ab')") do
      // Over a table without a known schema, a bare name may be a column
      val ids = wv(s"from ${inlineRows} select a = ${id}, b = ${id}").flatten
      (id -> ids.distinct.size) shouldBe (id -> 50)
    wv("from nation select a = list_transform([1], x -> nanoid(16))").distinct.size shouldBe 25
    wv("from nation group by a = nanoid(16) select a, c = _.count").map(_(1)) shouldBe
      Seq.fill(25)(1L)
  }

  test("keep the id that a filter and an outer query read") {
    wv(s"from ${inlineRows} select a = uuidv7 select a, b = a.to_base62 where b.from_base62 = a")
      .distinct
      .size shouldBe 25
  }

  test("find a lambda over a native function when it is bound again") {
    val rows = wv(
      "from nation group by a = list_transform([1], x -> ulid_string) select a, c = _.count"
    )
    // Each row draws its own ULID, so each row is a group of its own
    rows.map(_(1)) shouldBe Seq.fill(25)(1L)
  }

  for (name, list) <- Seq(
      "transform"       -> "list_transform([1, 2], lambda y: random())",
      "transform again" ->
        "list_transform(list_transform([1, 2], lambda y: random()), lambda z: z + 1)",
      "filter"   -> "list_filter(list_transform([1, 2], lambda y: y + random()), lambda z: z > 0)",
      "zip_with" -> "zip_with([1, 2], [3, 4], lambda x, y: x + random())",
      "nulls by chance" ->
        "list_transform([1, 2], lambda y: case when random() < 0.5 then random() else null end)"
    )
  do
    test(s"keep the element type of a volatile list: ${name}") {
      val sum = s"list_reduce(${list}, lambda a, b: coalesce(a, 0.0) + coalesce(b, 0.0), 0.5)"
      sql(s"select ${sum} + 1 as x from nation").size shouldBe 25
      sql(s"select ${sum} + 1 as x from nation").distinct.size > 1 shouldBe true
    }

  test("fold only a lambda without volatile functions") {
    def explain(body: String): String =
      val text = s"select n_name from nation where list_transform([1], lambda y: ${body})[1] < 2"
      val unit = CompilationUnit(SourceFile.fromString("q.sql", text))
      val r    = Compiler(
        CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv("."), dbType = DBType.Wvlet)
      ).compileSingleUnit(unit)
      given Context = r.context
      val q         = EngineTPCHBench.queryOf(unit).getOrElse(fail(s"No query in ${text}"))
      conformance.engine.explain(GenSQL.expand(q, summon[Context]))
    explain("y + random()").contains("list_transform") shouldBe true
    explain("y + 0.5").contains("list_transform") shouldBe false
  }

end EngineVolatileLambdaTest
