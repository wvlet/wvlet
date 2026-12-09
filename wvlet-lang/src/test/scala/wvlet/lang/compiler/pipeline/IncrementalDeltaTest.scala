package wvlet.lang.compiler.pipeline

import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.model.plan.AliasedRelation
import wvlet.lang.model.plan.Query
import wvlet.lang.model.plan.Relation
import wvlet.lang.model.plan.TableRef
import wvlet.uni.test.UniTest

/** Which queries of incremental models have a delta rule, and the delta plan's source scans */
class IncrementalDeltaTest extends UniTest:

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

  private def nonLinear(wv: String): Option[String] = IncrementalDelta.nonLinear(queryOf(wv))

  test("treat scans, filters, projections, and union all as linear") {
    nonLinear("from t") shouldBe None
    nonLinear("from t where x > 1 select x, y + 1 as z") shouldBe None
    nonLinear("from t add x * 2 as w") shouldBe None
    nonLinear("from t exclude y") shouldBe None
    nonLinear("from t rename x as a") shouldBe None
    nonLinear("from t\nconcat { from u }") shouldBe None
  }

  test("name the operator that has no delta rule yet") {
    nonLinear("from t join u on t.x = u.x") shouldBe Some("join")
    nonLinear("from t group by x agg _.count as n") shouldBe Some("aggregation")
    nonLinear("select count(*) from t") shouldBe Some("an aggregation")
    nonLinear("from t select distinct x") shouldBe Some("distinct")
    nonLinear("from t select x\ndedup") shouldBe Some("distinct")
    nonLinear("from t order by x") shouldBe Some("order by")
    nonLinear("from t limit 10") shouldBe Some("limit")
    nonLinear("from t select x, row_number() over (order by x) as rn") shouldBe
      Some("a window function")
    nonLinear("from t where x in (from u select x)") shouldBe Some("a subquery")
    nonLinear("from t at version 3") shouldBe Some("reading t at version 3")
    nonLinear("from [[1]] as v(x)") shouldBe Some("values")
  }

  test("replace each source scan with its change, keeping the source's name") {
    val delta = IncrementalDelta.substitute(
      queryOf("from t where t.x > 1\nconcat { from u }"),
      name => Option.when(name == "t")("t_plus")
    )
    val refs    = List.newBuilder[String]
    val aliases = List.newBuilder[String]
    delta.traverse {
      case r: TableRef =>
        refs += r.name.fullName
      case a: AliasedRelation =>
        aliases += a.alias.fullName
    }
    refs.result() shouldBe List("t_plus", "u")
    aliases.result() shouldBe List("t")
  }

  test("rebuild fully when the changed bytes exceed the fraction of the source bytes") {
    val build = IncrementalBuild().withFullRebuildMinBytes(100).withFullRebuildFraction(0.5)
    // Small changes are always applied
    build.isTooMuchChange(100, 10) shouldBe false
    build.isTooMuchChange(101, 1000) shouldBe false
    build.isTooMuchChange(501, 1000) shouldBe true
  }

end IncrementalDeltaTest
