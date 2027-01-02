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
import wvlet.lang.engine.exec.JoinKind
import wvlet.lang.engine.expr.CmpOp
import wvlet.lang.engine.expr.Compare
import wvlet.lang.engine.expr.Const
import wvlet.lang.engine.catalog.TableSource
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.plan.Planner
import wvlet.lang.engine.plan.SourceResolver
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.lang.engine.runtime.*
import wvlet.lang.engine.vector.PType
import wvlet.lang.model.plan.RawSQL
import wvlet.lang.model.plan.Relation
import wvlet.uni.test.UniTest

/** The ReorderJoins pass over runtime plans of the TPC-H sample data */
class EngineReorderJoinsTest extends UniTest:
  private val options = OptimizerOptions().withValidatePlans(true)
  private val engine  = WvletEngine(optimizer = options)
  EngineTPCHBench
    .tables
    .foreach(t => engine.catalog.registerParquet(t, s"spec/tpch/data/${t}.parquet"))

  private val compiler = Compiler(CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv(".")))

  private def relation(query: String): (Relation, Context) =
    val unit =
      if query.startsWith("select") then
        CompilationUnit.fromSqlString(query)
      else
        CompilationUnit.fromWvletString(query)
    val r         = compiler.compileSingleUnit(unit)
    given Context = r.context
    val q         = EngineTPCHBench.queryOf(unit).getOrElse(fail(s"No query in ${query}"))
    (GenSQL.expand(q, summon[Context]), r.context)

  private def plan(query: String): RuntimePlan =
    val (r, ctx) = relation(query)
    engine.runtimePlan(r)(using ctx)

  /** One planner for the inputs of a hand-built join, so that their column ids are distinct */
  private val leaves: Seq[RuntimePlan] =
    val rs        = Seq("from region", "from nation", "from supplier").map(relation)
    given Context = rs.head._2
    val planner   = Planner(
      engine.catalog,
      new SourceResolver:
        override def tableSource(name: String, fullName: String): Option[TableSource] = None
        override def fileSource(path: String): Option[TableSource]                    = None
        override def parseSql(r: RawSQL): Relation = fail("No SQL")
      ,
      options
    )
    rs.map((r, _) => planner.runtimePlan(r))

  private def column(p: RuntimePlan, name: String): BExpr = BExpr.ref(
    p.output.find(_.name == name).getOrElse(fail(s"No ${name} in ${p.output}"))
  )

  private def eq(l: BExpr, r: BExpr): JoinCondition = JoinCondition(
    BExpr(Compare(CmpOp.Eq, l.expr, r.expr))
  )

  // region (5 rows) <- nation (25) <- supplier, with a condition on region
  private val Seq(region, nation, supplier) = leaves: @unchecked
  private val joins                         = RuntimePlan.InnerJoins(
    IndexedSeq(region, nation, supplier),
    IndexedSeq(
      eq(column(nation, "n_regionkey"), column(region, "r_regionkey")),
      eq(column(supplier, "s_nationkey"), column(nation, "n_nationkey")), {
        val asia = Compare(CmpOp.Eq, column(region, "r_name").expr, Const("ASIA", PType.Str))
        JoinCondition(BExpr(asia), Map(asia.id -> 1))
      }
    )
  )

  private def nodes(p: RuntimePlan): List[RuntimePlan] = p :: p.children.toList.flatMap(nodes)

  /** The input the bottom join of a left-deep tree starts from */
  private def start(p: RuntimePlan): RuntimePlan =
    p match
      case j: RuntimePlan.Join =>
        start(j.left)
      case f: RuntimePlan.Filter =>
        start(f.child)
      case other =>
        other

  test("move a left join above the inner joins of its preserved input, building on them") {
    val query =
      """from nation
        |left join customer on n_nationkey = c_nationkey, region
        |where n_regionkey = r_regionkey and r_name = 'ASIA'
        |select n_name, c_name""".stripMargin
    val p    = plan(query)
    val left = nodes(p)
      .collectFirst {
        case j: RuntimePlan.Join if j.kind == JoinKind.Left =>
          j
      }
      .getOrElse(fail(s"No left join in\n${p.explain}"))
    debug(p.explain)
    // nation joins region first; the left join builds on those few rows, not on customer
    nodes(left.left).exists {
      case j: RuntimePlan.Join =>
        j.kind == JoinKind.Inner
      case _ =>
        false
    } shouldBe true
    left.buildLeft shouldBe true
    // Without commute_left_joins, the left join stays an input of the inner join
    val off      = engine.withOptimizer(options.withDisabled(Optimization.CommuteLeftJoins))
    val (r, ctx) = relation(query)
    val q        = off.runtimePlan(r)(using ctx)
    nodes(q).exists {
      case j: RuntimePlan.Join if j.kind == JoinKind.Inner =>
        nodes(j).exists {
          case l: RuntimePlan.Join =>
            l.kind == JoinKind.Left
          case _ =>
            false
        }
      case _ =>
        false
    } shouldBe true
  }

  test("keep a left join whose ON condition draws a value below the inner joins") {
    // Above them it would draw again for each region that a nation joins
    val p = plan("""from nation
        |left join customer on n_nationkey = c_nationkey and random() < 0.5, region
        |where n_regionkey = r_regionkey and r_name = 'ASIA'
        |select n_name, c_name""".stripMargin)
    debug(p.explain)
    nodes(p).exists {
      case j: RuntimePlan.Join if j.kind == JoinKind.Left =>
        nodes(j.left).exists {
          case _: RuntimePlan.Join =>
            true
          case _ =>
            false
        }
      case _ =>
        false
    } shouldBe false
  }

  test("move a left join filtered by its right input above the inner joins, with its filter") {
    // TPC-DS q78's sales without a return
    val query =
      """from nation
        |left join customer on n_nationkey = c_nationkey, region
        |where c_custkey is null and n_regionkey = r_regionkey and r_name = 'ASIA'
        |select n_name""".stripMargin
    def joinedFirst(e: WvletEngine): Boolean =
      val (r, ctx) = relation(query)
      val p        = e.runtimePlan(r)(using ctx)
      debug(p.explain)
      nodes(p).exists {
        case RuntimePlan.Filter(j: RuntimePlan.Join, _, _) if j.kind == JoinKind.Left =>
          nodes(j.left).exists {
            case i: RuntimePlan.Join =>
              i.kind == JoinKind.Inner
            case _ =>
              false
          }
        case _ =>
          false
      }
    joinedFirst(engine) shouldBe true
    joinedFirst(
      engine.withOptimizer(options.withDisabled(Optimization.CommuteFilteredLeftJoins))
    ) shouldBe false
  }

  test("order many left joins with conditions, whose tree adds rows, in a moment") {
    // Each of them would double the join searches, which then don't end
    val n      = 16
    val inputs = (1 to n).map(i =>
      s"(nation a${i} left join region b${i} on a${i}.n_nationkey = b${i}.r_regionkey)"
    )
    val conds = (1 to n).map(i => s"b${i}.r_name is null") ++
      (2 to n).map(i => s"a1.n_regionkey = a${i}.n_regionkey")
    val p = plan(
      s"select count(*) as n from ${inputs.mkString(", ")} where ${conds.mkString(" and ")}"
    )
    nodes(p).count {
      case j: RuntimePlan.Join =>
        j.kind == JoinKind.Left
      case _ =>
        false
    } shouldBe n
  }

  test("push a later condition below the filter of a moved left join") {
    // The aggregation's joins are ordered before the condition on its key arrives
    val query =
      """from {
        |  from nation
        |  left join customer on n_nationkey = c_nationkey, region
        |  where c_custkey is null and n_regionkey = r_regionkey
        |  group by r_name
        |  select r_name, count(*) as cnt
        |}
        |where r_name = 'ASIA'""".stripMargin
    val (r, ctx) = relation(query)
    val p        = engine.runtimePlan(r)(using ctx)
    debug(p.explain)
    nodes(p).exists {
      case j: RuntimePlan.Join if j.kind == JoinKind.Left =>
        nodes(j.left).exists {
          case RuntimePlan.Filter(_: RuntimePlan.Scan, cond, _) =>
            cond.toString.contains("ASIA")
          case _ =>
            false
        }
      case _ =>
        false
    } shouldBe true
  }

  test("keep a filtered left join in place when the other joins add rows") {
    val query =
      """from nation
        |left join region on n_regionkey = r_regionkey and r_name = 'ASIA', customer
        |where r_regionkey is null and n_nationkey = c_nationkey
        |select c_name""".stripMargin
    val (r, ctx) = relation(query)
    val p        = engine.runtimePlan(r)(using ctx)
    debug(p.explain)
    nodes(p).exists {
      case j: RuntimePlan.Join if j.kind == JoinKind.Inner =>
        nodes(j).exists {
          case l: RuntimePlan.Join =>
            l.kind == JoinKind.Left
          case _ =>
            false
        }
      case _ =>
        false
    } shouldBe true
  }

  test("join every input once on its equalities") {
    val o       = Optimizer.only(ReorderJoins, options)
    val ordered = o.run(joins)
    debug(ordered.explain)
    nodes(ordered).collect { case j: RuntimePlan.InnerJoins =>
      j
    } shouldBe Nil
    val js = nodes(ordered).collect { case j: RuntimePlan.Join =>
      j
    }
    js.size shouldBe 2
    js.foreach { j =>
      j.kind shouldBe JoinKind.Inner
      j.leftKeys.size shouldBe 1
    }
    Seq(region, nation, supplier).foreach(in => nodes(ordered).count(_ eq in) shouldBe 1)
    // The same columns, in join order
    ordered.output.toSet shouldBe joins.output.toSet
    o.firedRules shouldBe Map("reorder_joins" -> 1)
  }

  test("filter an input by its single-input conditions") {
    val ordered = Optimizer.only(ReorderJoins, options).run(joins)
    val pushed  = nodes(ordered).collect {
      case f: RuntimePlan.Filter if f.child eq region =>
        f
    }
    pushed.size shouldBe 1
    pushed.head.cond.toString shouldContain "ASIA"
  }

  test("output the columns of a query without a select in written order") {
    val region           = Seq("r_regionkey", "r_name", "r_comment")
    val nation           = Seq("n_nationkey", "n_name", "n_regionkey", "n_comment")
    def names(q: String) = plan(q).output.map(_.name).toList
    names("from region join nation on r_regionkey < n_nationkey") shouldBe region ++ nation
    names("from nation join region on r_regionkey < n_nationkey") shouldBe nation ++ region
    names("from region join nation on r_regionkey = n_regionkey") shouldBe region ++ nation
    names("from nation join region on r_regionkey < n_nationkey where n_name = 'JAPAN'") shouldBe
      nation ++ region
  }

  test("read joined rows below a union by position") {
    val q     = "from region join nation on r_regionkey < n_nationkey"
    val union = plan(s"from {${q}} concat {${q}}")
    def unions(p: RuntimePlan): Seq[RuntimePlan] =
      p match
        case u: RuntimePlan.Union =>
          u.inputs
        case _ =>
          p.children.flatMap(unions)
    val inputs = unions(union)
    inputs.size shouldBe 2
    inputs.foreach(_.output.head.name shouldBe "r_regionkey")
  }

  test("return the rows of joins in the columns of their written order") {
    val written = engine.withOptimizer(options.withDisabled(Optimization.ReorderJoins))
    def rows(e: WvletEngine, q: String): List[String] =
      val (r, ctx) = relation(q)
      e.execute(r)(using ctx)
        .batches
        .flatMap(b => (0 until b.size).map(i => b.columns.map(_.get(i)).mkString("|")))
        .toList
        .sorted
    val join = "from region join nation on r_regionkey < n_nationkey"
    val cte  = s"with j as { ${join} }"
    // Conditions that apply over the ordered tree while the query is bound
    val exists = s"${join} where exists { from supplier where s_nationkey = n_nationkey }"
    val notIn  =
      s"${join} where n_nationkey not in (from nation where n_regionkey > 2 select n_nationkey)"
    // Two columns named k, of which a name reads the first
    val twoKs =
      "from { from region select r_regionkey + 0 as k, r_name } " +
        "join { from nation select n_nationkey + 0 as k, n_name } on r_name < n_name"
    val sqlStar =
      "select * from region join nation on r_regionkey < n_nationkey group by " +
        "r_regionkey, r_name, r_comment, n_nationkey, n_name, n_regionkey, n_comment"
    val different = List(
      sqlStar,
      s"${twoKs} group by k agg _.count as c",
      s"${twoKs} where exists { from supplier where s_nationkey = k }",
      join,
      s"${join} where r_name = 'ASIA'",
      s"${join} limit 1000",
      s"${join} dedup",
      s"${join} left join supplier on n_nationkey = s_nationkey",
      s"${join} unpivot v for k in (n_nationkey, n_regionkey)",
      s"${join} group by r_name",
      s"from { ${join} } concat { ${join} }",
      s"from { ${join} } join { from nation select n_nationkey, n_name as other } on n_nationkey",
      // Read once, by two readers, and by a join that is planned again when its rows are known
      s"${cte} from j where r_regionkey = 0",
      s"${cte} from { from j where r_regionkey = 0 } concat { from j where r_regionkey = 1 }",
      s"${cte} from j as a join j as b on a.n_nationkey < b.r_regionkey",
      exists,
      notIn,
      s"from { ${notIn} } concat { ${join} }",
      s"${exists} select *",
      s"${exists} select *, r_regionkey as k",
      s"${exists} add r_regionkey as k",
      s"${exists} exclude r_name",
      s"${exists} rename r_name as k",
      s"${exists} dedup",
      s"${exists} group by r_name",
      s"${exists} group by r_name agg n_nationkey.sum as total"
    ).filter { q =>
      val r = rows(engine, q)
      r.isEmpty || r != rows(written, q)
    }
    different shouldBe Nil
  }

  test("join in written order without reorder_joins") {
    val o       = Optimizer.only(ReorderJoins, options.withDisabled(Optimization.ReorderJoins))
    val ordered = o.run(joins)
    start(ordered) shouldBeTheSameInstanceAs region
    nodes(ordered).count(_.isInstanceOf[RuntimePlan.Join]) shouldBe 2
    o.firedRules shouldBe Map.empty
  }

  test("reject unordered joins in lowering") {
    val e = intercept[wvlet.lang.api.WvletLangException] {
      Lowering(joins, options)
    }
    e.getMessage shouldContain "ReorderJoins"
  }

  test("order the inner joins of queries in the default pipeline") {
    val p = plan("""from supplier, nation, region
        |where s_nationkey = n_nationkey and n_regionkey = r_regionkey and r_name = 'ASIA'
        |select s_name, n_name""".stripMargin)
    debug(p.explain)
    nodes(p).count(_.isInstanceOf[RuntimePlan.InnerJoins]) shouldBe 0
    nodes(p).count(_.isInstanceOf[RuntimePlan.Join]) shouldBe 2
  }

end EngineReorderJoinsTest
