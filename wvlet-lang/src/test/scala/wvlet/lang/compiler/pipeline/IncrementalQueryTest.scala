package wvlet.lang.compiler.pipeline

import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.model.plan.AliasedRelation
import wvlet.lang.model.plan.Query
import wvlet.lang.model.plan.Relation
import wvlet.lang.model.plan.WithQuery
import wvlet.uni.test.UniTest

/** Inlining the CTEs of an incremental model, and the reasons that name them */
class IncrementalQueryTest extends UniTest:

  private def queryOf(wv: String): Relation =
    val compiler = Compiler(CompilerOptions(workEnv = WorkEnv(".")))
    val unit     = CompilationUnit.fromWvletString(wv)
    compiler.compileSingleUnit(unit)
    var query: Option[Relation] = None
    unit
      .resolvedPlan
      .traverse {
        case q: Query if query.isEmpty =>
          query = Some(q)
      }
    query.getOrElse(fail(s"No query in ${wv}"))

  private def of(wv: String): IncrementalQuery = IncrementalQuery.of(queryOf(wv))

  test("keep a query without CTEs as it is") {
    val q = queryOf("from t where x > 1")
    IncrementalQuery.of(q).body shouldBeTheSameInstanceAs q
  }

  test("read the tables of CTEs, with a copy of a CTE for each read") {
    val q = of("""with a as { from t where x > 1 }
        |with b as { from a join u on a.x = u.x select a.x, u.y }
        |from b join a on b.x = a.x select b.x, b.y""".stripMargin)
    q.sources shouldBe Right(List("t", "u"))
    q.noDeltaRule shouldBe None
    q.ctes.map(c => c.name -> c.reads) shouldBe List("a" -> 2, "b" -> 1)
    val copies = List.newBuilder[AliasedRelation]
    q.body
      .traverse {
        case w: WithQuery =>
          fail(s"A CTE is left: ${w}")
        case a: AliasedRelation if a.alias.leafName == "a" =>
          copies += a
      }
    val List(first, second) = copies.result(): @unchecked
    (first eq second) shouldBe false
  }

  test("read a table that a CTE has the name of only by its qualified name") {
    of("with t as { from u } from t").sources shouldBe Right(List("u"))
    of("with T as { from u } from t").sources shouldBe Right(List("u"))
    of("with t as { from raw.t } from t").sources shouldBe Right(List("raw.t"))
  }

  test("inline a CTE read in a subquery") {
    val q = of("with a as { from t } from u where x in (from a select x)")
    q.sources.map(_.toSet) shouldBe Right(Set("t", "u"))
    q.noDeltaRule shouldBe Some("a subquery")
  }

  test("refresh a query that ends in the aggregation or window of a CTE") {
    of("with a as { from t group by x agg _.count as n } from a").noDeltaRule shouldBe None
    of("with a as { from t group by x agg _.count as n } from a where a.n > 1").noDeltaRule shouldBe
      None
    of(
      "with a as { from t select x, y, row_number() over (partition by x order by y) as rn } from a where rn = 1 select x, y"
    ).noDeltaRule shouldBe None
  }

  test("not take a struct field for the group key of its name") {
    val totals =
      "with a as { from [[1, {x: 5}]] as v(x, s) group by x agg s.any_value as s, _.count as n } from a"
    of(s"${totals} select a.x as x, n").noDeltaRule shouldBe None
    of(s"${totals} select s.x as x, n").noDeltaRule shouldBe
      Some("a projection that drops or changes group keys")
  }

  test("name the CTE whose operator has no delta rule") {
    val nested = "with a as { from t group by x agg _.count as n }"
    of(s"${nested} from u join a on u.x = a.x select u.x, a.n").noDeltaRule shouldBe
      Some("aggregation in the CTE a")
    // The CTE that has the operator, not one that reads it
    of(s"${nested} with b as { from a } from u join b on u.x = b.x select u.x, b.n")
      .noDeltaRule shouldBe Some("aggregation in the CTE a")
    of("with a as { from t limit 1 } from a").noDeltaRule shouldBe Some("limit in the CTE a")
    of("with a as { from t } from a limit 1").noDeltaRule shouldBe Some("limit")
    of("with a as { from t group by x, y agg _.count as n select x, n } from a")
      .noDeltaRule shouldBe Some("a projection that drops or changes group keys in the CTE a")
  }

  test("name the CTE that can't be followed") {
    of("with a as { from t select x, random() as r } from a").sources shouldBe
      Left("calls random() in the CTE a")
    of("with a as { from t } from a select x, random() as r").sources shouldBe
      Left("calls random()")
    of("from t where x in (from t | where random() < 0.5 | select x)").sources shouldBe
      Left("calls random()")
    // A CTE that nothing reads has no effect on the rows
    of("with a as { from t select x, random() as r } from u").sources shouldBe Right(List("u"))
    val recent = "with a as { from t where d > now() }"
    of(s"${recent} from a").sources shouldBe Right(List("t"))
    of(s"${recent} from a join a as b on a.x = b.x select a.x").sources shouldBe
      Left("calls current_timestamp in more than one filter, as the CTE a is read 2 times")
    of(s"${recent} from a join a as b on a.x = b.x select a.x, random() as r").sources shouldBe
      Left("calls random()")
  }

  test("rebuild a model whose time window filters other rows than those of a source") {
    of("from t left join { from u where d > now() } as r on t.x = r.x")
      .sources
      .left
      .toOption
      .get
      .shouldContain("filters the right side of a left join by")
    of("from t group by x agg d.max as m | where m > now()")
      .sources
      .left
      .toOption
      .get
      .shouldContain("filters an aggregation by")
  }

  test("rebuild a model whose CTE names could mean something else to the engine") {
    of("with t as { from t } from t").sources shouldBe Left("reads t where the CTE t isn't defined")
    of("with a as { from b } with b as { from t } from a").sources shouldBe
      Left("reads b where the CTE b isn't defined")
    of("with a as { with b as { from t } from b } with b as { from u } from a").sources shouldBe
      Left("defines the CTE b more than once")
  }

  test("don't copy CTEs without a bound") {
    val chain = (1 to 12)
      .map(i => s"with c${i} as { from c${i - 1} concat { from c${i - 1} } }")
      .mkString("\n")
    of(s"with c0 as { from t }\n${chain}\nfrom c12")
      .sources
      .left
      .toOption
      .getOrElse("") shouldContain "too many times"
  }

end IncrementalQueryTest
