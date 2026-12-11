package wvlet.lang.compiler.pipeline

import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.codegen.WvletGenerator
import wvlet.lang.compiler.parser.ParserPhase
import wvlet.lang.model.plan.ModelDef
import wvlet.lang.model.plan.PackageDef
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

  private def noDeltaRule(wv: String): Option[String] = IncrementalDelta.noDeltaRule(queryOf(wv))

  test("have delta rules for scans, filters, projections, and union all") {
    noDeltaRule("from t") shouldBe None
    noDeltaRule("from t where x > 1 select x, y + 1 as z") shouldBe None
    noDeltaRule("from t add x * 2 as w") shouldBe None
    noDeltaRule("from t exclude y") shouldBe None
    noDeltaRule("from t rename x as a") shouldBe None
    noDeltaRule("from t\nconcat { from u }") shouldBe None
  }

  test("have delta rules for inner and cross joins") {
    noDeltaRule("from t join u on t.x = u.x") shouldBe None
    noDeltaRule("from t join u on t.x = u.x join v on u.y = v.y where t.x > 1") shouldBe None
    noDeltaRule("from t as a join t as b on a.x = b.x") shouldBe None
    noDeltaRule("select t.x, u.y from t cross join u") shouldBe None
    noDeltaRule("select t.x, u.y from t, u where t.x = u.x") shouldBe None
  }

  test("name the operator that has no delta rule yet") {
    noDeltaRule("from t left join u on t.x = u.x") shouldBe Some("left join")
    noDeltaRule("from t right join u on t.x = u.x") shouldBe Some("right join")
    noDeltaRule("from t full join u on t.x = u.x") shouldBe Some("full join")
    noDeltaRule("from t group by x agg _.count as n\ngroup by n agg _.count as c") shouldBe
      Some("aggregation")
    noDeltaRule("from t select x, count(*) as n group by x order by n") shouldBe Some("order by")
    noDeltaRule("from t select distinct x\nlimit 3") shouldBe Some("limit")
    noDeltaRule("from t group by x agg _.count as n\nselect n") shouldBe
      Some("a projection that drops or changes group keys")
    noDeltaRule("from t select x, count(*) as n group by x, y") shouldBe
      Some("aggregation without its group keys in the output")
    // Two keys under one name can't be told apart in the model's rows
    noDeltaRule("from t join u on t.y = u.y select distinct t.x, u.x") shouldBe Some("distinct")
    noDeltaRule("from t order by x") shouldBe Some("order by")
    noDeltaRule("from t limit 10") shouldBe Some("limit")
    noDeltaRule("from t select x, row_number() over (order by x) as rn") shouldBe
      Some("a window function")
    noDeltaRule("from t where x in (from u select x)") shouldBe Some("a subquery")
    noDeltaRule("from t at version 3") shouldBe Some("reading t at version 3")
    noDeltaRule("from [[1]] as v(x)") shouldBe Some("values")
  }

  test("have delta rules for aggregations and distinct over queries with delta rules") {
    noDeltaRule("from t group by x agg _.count as n, y.sum as s") shouldBe None
    noDeltaRule("from t join u on t.x = u.x group by t.x agg _.count as n") shouldBe None
    noDeltaRule("from t where y > 0 select x, count(*) as n, max(y) as m group by x") shouldBe None
    noDeltaRule("from t select count(*) as n") shouldBe None
    noDeltaRule("from t group by x agg _.count as n\nwhere n > 1\nselect x, n") shouldBe None
    noDeltaRule("from t select distinct x") shouldBe None
    noDeltaRule("from t select x\ndedup") shouldBe None
  }

  private def keyed(wv: String): KeyedDelta = KeyedDelta
    .of(queryOf(wv))
    .getOrElse(fail(s"No key-local operator in ${wv}"))
    .fold(r => fail(s"No delta rule: ${r}"), identity)

  test("key an aggregation by its group keys, and merge count, sum, min, and max") {
    val k = keyed("from t group by x agg _.count as n, y.sum as s, y.max as m")
    k.keyNames shouldBe List("x")
    k.merges shouldBe Some(List(MergeKind.Key, MergeKind.Sum, MergeKind.Sum, MergeKind.Max))
    val sql = keyed("from t select y, x, count(*) as n, min(y) as lo group by x, y")
    sql.keyNames shouldBe List("x", "y")
    sql.merges shouldBe Some(List(MergeKind.Key, MergeKind.Key, MergeKind.Sum, MergeKind.Min))
    keyed("from t select count(*) as n, sum(x) as s").keyNames shouldBe Nil
  }

  test("recompute aggregates without a merge, and aggregations under other operators") {
    keyed("from t group by x agg y.avg as a").merges shouldBe None
    keyed("from t select x, count(distinct y) as n group by x").merges shouldBe None
    keyed("from t group by x agg _.count as n\nwhere n > 1").merges shouldBe None
    val d = keyed("from t select distinct x, y")
    d.keyNames shouldBe List("x", "y")
    d.merges shouldBe None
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

  // The source each scan of a delta term reads, in plan order, as <source>_<read>
  private def termReads(wv: String, changed: Set[String]): List[List[String]] = IncrementalDelta
    .terms(queryOf(wv), changed.contains, (name, read) => Some(s"${name}_${read}"))
    .map { t =>
      val refs = List.newBuilder[String]
      t.traverse { case r: TableRef =>
        refs += r.name.fullName
      }
      refs.result()
    }

  test("read the change of one scan per term, the new right side and the old left side") {
    termReads("from t join u on t.x = u.x", Set("t", "u")) shouldBe
      List(List("t_Change", "u_New"), List("t_Old", "u_Change"))
    termReads("from t join u on t.x = u.x", Set("u")) shouldBe List(List("t_Old", "u_Change"))
    // A self-join: each scan of t is a term
    termReads("from t as a join t as b on a.x = b.x", Set("t")) shouldBe
      List(List("t_Change", "t_New"), List("t_Old", "t_Change"))
    // The other side of a union all reads no rows
    termReads("from t join u on t.x = u.x\nconcat { from u }", Set("u")) shouldBe
      List(List("t_Old", "u_Change", "u_Empty"), List("t_Empty", "u_Empty", "u_Change"))
  }

  test("read the old version of changed sources left of a join with a changed right side") {
    def oldReads(wv: String, changed: Set[String]) = IncrementalDelta.oldReads(
      queryOf(wv),
      changed.contains
    )
    oldReads("from t join u on t.x = u.x", Set("t")) shouldBe Set.empty
    oldReads("from t join u on t.x = u.x", Set("t", "u")) shouldBe Set("t")
    oldReads("from t join u on t.x = u.x join v on u.y = v.y", Set("t", "v")) shouldBe Set("t")
    oldReads("from t as a join t as b on a.x = b.x", Set("t")) shouldBe Set("t")
  }

  test("rebuild fully when the changed bytes exceed the fraction of the source bytes") {
    val build = IncrementalBuild().withFullRebuildMinBytes(100).withFullRebuildFraction(0.5)
    // Small changes are always applied
    build.isTooMuchChange(100, 10) shouldBe false
    build.isTooMuchChange(101, 1000) shouldBe false
    build.isTooMuchChange(501, 1000) shouldBe true
  }

  test("parse and print a model that extends declarations") {
    val wv   = "model m extends a, b with { materialized: 'incremental' } = { from t }"
    val plan = ParserPhase.parseOnly(CompilationUnit.fromWvletString(wv))
    plan match
      case p: PackageDef =>
        p.statements
          .collectFirst { case m: ModelDef =>
            m.parents.map(_.fullName)
          } shouldBe Some(List("a", "b"))
      case other =>
        fail(s"Unexpected plan: ${other}")
    WvletGenerator().print(plan) shouldContain "model m extends a, b with"
  }

end IncrementalDeltaTest
