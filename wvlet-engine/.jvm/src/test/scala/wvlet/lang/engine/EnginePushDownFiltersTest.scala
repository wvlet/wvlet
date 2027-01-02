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
import wvlet.lang.engine.catalog.TableSource
import wvlet.lang.engine.exec.JoinKind
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.lang.engine.plan.Planner
import wvlet.lang.engine.plan.SourceResolver
import wvlet.lang.engine.runtime.*
import wvlet.lang.engine.udf.UserFunction
import wvlet.lang.model.DataType
import wvlet.lang.model.expr.FunctionApply
import wvlet.lang.model.expr.UserFunctionCall
import wvlet.lang.model.plan.RawSQL
import wvlet.lang.model.plan.Relation
import wvlet.uni.test.UniTest

/** The PushDownFilters pass over runtime plans of the TPC-H sample data */
class EnginePushDownFiltersTest extends UniTest:
  import RuntimePlan.*

  private val options = OptimizerOptions().withValidatePlans(true)
  private val engine  = WvletEngine(optimizer = options)
  EngineTPCHBench
    .tables
    .foreach(t => engine.catalog.registerParquet(t, s"spec/tpch/data/${t}.parquet"))

  private val compiler = Compiler(CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv(".")))

  private def withQuery[A](query: String)(f: Context ?=> Relation => A): A =
    val unit      = CompilationUnit.fromWvletString(query)
    val r         = compiler.compileSingleUnit(unit)
    given Context = r.context
    val q         = EngineTPCHBench.queryOf(unit).getOrElse(fail(s"No query in ${query}"))
    f(GenSQL.expand(q, summon[Context]))

  /** The plan as the binder builds it, before the passes */
  private def bound(query: String, o: OptimizerOptions = options): RuntimePlan =
    withQuery(query) { r =>
      val planner = Planner(
        engine.catalog,
        new SourceResolver:
          override def tableSource(name: String, fullName: String): Option[TableSource] = None
          override def fileSource(path: String): Option[TableSource]                    = None
          override def parseSql(r: RawSQL): Relation = fail("No SQL")
        ,
        o
      )
      RuntimeBinder(planner).bind(r)
    }

  private def pushed(p: RuntimePlan, o: OptimizerOptions = options): (RuntimePlan, Optimizer) =
    val opt = Optimizer.only(PushDownFilters, o)
    val out = opt.run(p)
    debug(out.explain)
    out.output shouldBe p.output
    (out, opt)

  private def find[A](p: RuntimePlan)(f: PartialFunction[RuntimePlan, A]): Option[A] = f
    .lift(p)
    .orElse(p.children.iterator.flatMap(find(_)(f)).nextOption())

  private def rows(e: WvletEngine, query: String): Seq[String] =
    withQuery(query)(q => e.execute(q).rows.map(_.mkString("|")).toSeq.sorted)

  /** The query returns the same rows with the pass and without it */
  private def sameRows(query: String, o: OptimizerOptions = options): Unit =
    val on = engine.withOptimizer(o)
    rows(on, query) shouldBe
      rows(on.withOptimizer(o.withDisabled(Optimization.PushDownFilters)), query)

  test("push a filter through a projection to the scan") {
    val query =
      """from lineitem
        |select l_orderkey, l_quantity + 1 as q
        |where q > 10""".stripMargin
    val (p, o) = pushed(bound(query))
    p shouldMatch { case Project(Filter(_: Scan, cond, _), _, _) =>
      cond.toString shouldContain "+"
    }
    o.firedRules shouldBe Map("push_down_filters" -> 1)
    sameRows(query)
  }

  test("push a filter through a projection of a large expression, unless it reads that twice") {
    def query(cond: String) =
      val cases = (1 to 300).map(i => s"when ${i} then ${i + 1}").mkString(" ")
      s"""from nation
         |select n_name, (case n_nationkey ${cases} else 0) as c
         |where ${cond}""".stripMargin
    def isBelow(q: String): Boolean =
      sameRows(q)
      find(pushed(bound(q))._1) { case Project(Filter(_: Scan, _, _), _, _) =>
        ()
      }.isDefined
    isBelow(query("c > 10")) shouldBe true
    isBelow(query("c * c > 10")) shouldBe false
  }

  test("keep two tuple IN conjuncts over different subqueries") {
    // Both are tuple_in(#a,#b) by signature; only their closures differ
    val query =
      """from nation
        |where (n_nationkey, n_regionkey) in (from nation where n_regionkey = 1 select n_nationkey, n_regionkey)
        |  and (n_nationkey, n_regionkey) in (from nation where n_nationkey < 10 select n_nationkey, n_regionkey)
        |select n_name""".stripMargin
    rows(engine, query).size shouldBe 3
    sameRows(query)
  }

  test("push only conjuncts over grouping keys below an aggregation") {
    val query =
      """from lineitem
        |group by l_returnflag
        |agg _.count as n
        |where l_returnflag = 'R' and n > 10""".stripMargin
    val (p, _) = pushed(bound(query))
    // The key conjunct filters the aggregation input; the one over the count stays above
    find(p) { case Aggregate(Filter(_, cond, _), _, _, _) =>
      cond.toString shouldContain "lit(R"
    } shouldNotBe None
    find(p) { case Filter(_: Aggregate, cond, _) =>
      cond.toString shouldNotContain "lit(R"
    } shouldNotBe None
    sameRows(query)
  }

  test("push a key conjunct into the grouping sets that keep the key") {
    val query =
      """from lineitem
        |group by rollup(l_returnflag, l_linestatus)
        |select l_returnflag, l_linestatus, n = _.count
        |where l_returnflag = 'R'""".stripMargin
    val (p, _) = pushed(bound(query))
    // The sets grouping by l_returnflag filter their reader of the shared input; the grand total
    // sees the key as NULL and keeps the (constant) condition above its global aggregation
    var readers                     = 0
    def visit(q: RuntimePlan): Unit =
      q match
        case Filter(_: CTERef, cond, _) =>
          cond.toString shouldContain "lit(R"
          readers += 1
        case _ =>
          q.children.foreach(visit)
    visit(p)
    readers shouldBe 2
    find(p) {
      case Filter(Aggregate(_: CTERef, keys, _, _), _, _) if keys.isEmpty =>
        ()
    } shouldNotBe None
    sameRows(query)
  }

  test("keep a filter with a non-deterministic conjunct in place") {
    val query =
      """from lineitem
        |group by l_returnflag
        |agg _.count as n
        |where l_returnflag = 'R' and random() < 2.0""".stripMargin
    val (p, o) = pushed(bound(query))
    find(p) { case Aggregate(_: Filter, _, _, _) =>
      ()
    } shouldBe None
    o.firedRules shouldBe Map.empty
  }

  test("keep a volatile condition over an inner join above the joined rows") {
    Seq(
      "from nation join region on n_regionkey = r_regionkey where random() < r_regionkey",
      "from nation join region on n_regionkey = r_regionkey and random() < r_regionkey"
    ).foreach { query =>
      val (p, _) = pushed(bound(query))
      p shouldMatch { case Filter(j: InnerJoins, cond, _) =>
        cond.toString shouldContain "random"
        j.conds.size shouldBe 1
      }
    }
  }

  test("keep a left join with a volatile ON condition, and don't join on its values") {
    val (p, _) = pushed(bound("""from nation
          |left join region on n_regionkey = r_regionkey + floor(random())
          |where r_name = 'ASIA'""".stripMargin))
    find(p) { case j: Join =>
      j.kind shouldBe JoinKind.Left
      j.leftKeys.size shouldBe 0
    } shouldNotBe None
  }

  test("join on the values of a user-defined function") {
    engine
      .catalog
      .registerFunction(
        UserFunction.scalarRows("same_key", Seq("k" -> "long"), "long", deterministic = true)(
          _.head
        )
      )
    Seq("join", "left join").foreach { join =>
      val p =
        withQuery(s"from nation ${join} region on abs(n_regionkey) = r_regionkey") { q =>
          // As the compiler binds a call of a registered function
          val r = q.transformUpExpressions { case f: FunctionApply =>
            UserFunctionCall("same_key", f.args.map(_.value), DataType.LongType, f.span)
          }
          engine.runtimePlan(r.asInstanceOf[Relation])
        }
      debug(p.explain)
      find(p) { case j: Join =>
        j.leftKeys.size
      } shouldBe Some(1)
    }
  }

  test("push conjuncts over the preserved input of a left join, and extract its keys") {
    val query =
      """from orders
        |left join customer on o_custkey = c_custkey
        |where o_orderstatus = 'F' and c_mktsegment = 'BUILDING'
        |select o_orderkey""".stripMargin
    val b = bound(query)
    find(b) { case j: Join =>
      j.leftKeys.isEmpty shouldBe true
      j.residual shouldNotBe None
    } shouldNotBe None
    // Without outer_to_inner, which would make the join inner (c_mktsegment = 'BUILDING' rejects
    // its NULL-padded rows)
    val o      = options.withDisabled(Optimization.OuterToInner)
    val (p, _) = pushed(b, o)
    find(p) {
      case Filter(Join(Filter(_: Scan, l, _), _, JoinKind.Left, lk, _, residual, _), c, _) =>
        l.toString shouldContain "lit(F"
        c.toString shouldContain "BUILDING"
        lk.size shouldBe 1
        residual shouldBe None
    } shouldNotBe None
    sameRows(query, o)
  }

  test("turn a left join into an inner join under a conjunct that rejects its padded rows") {
    val query =
      """from orders
        |left join customer on o_custkey = c_custkey
        |where o_orderstatus = 'F' and c_mktsegment = 'BUILDING'
        |select o_orderkey""".stripMargin
    val (p, opt) = pushed(bound(query))
    find(p) {
      case j: Join if j.kind == JoinKind.Left =>
        j
    } shouldBe None
    val conds = find(p) { case InnerJoins(inputs, conds) =>
      inputs.size shouldBe 2
      conds.map(_.cond.toString)
    }.getOrElse(fail(s"No inner joins in\n${p.explain}"))
    conds.exists(_.contains("BUILDING")) shouldBe true
    // The ON condition is one of the tree's conditions
    conds.size shouldBe 3
    opt.firedRules.get("outer_to_inner") shouldBe Some(1)
    sameRows(query)
  }

  test("keep a left join under a conjunct that padded rows can satisfy") {
    val query =
      """from orders
        |left join customer on o_custkey = c_custkey
        |where c_mktsegment is null or c_mktsegment = 'BUILDING'
        |select o_orderkey""".stripMargin
    val (p, _) = pushed(bound(query))
    find(p) {
      case j: Join if j.kind == JoinKind.Left =>
        j
    } shouldNotBe None
    sameRows(query)
  }

  test("order the inputs of a converted left join with the inner joins before it") {
    // The binder's inner join tree of orders and customer is the LEFT join's left input; the
    // converted join merges it, so nation can join customer first
    val query =
      """from orders
        |join customer on o_custkey = c_custkey
        |left join nation on c_nationkey = n_nationkey
        |where n_name = 'FRANCE'
        |select o_orderkey""".stripMargin
    val (p, _) = pushed(bound(query))
    find(p) { case InnerJoins(inputs, _) =>
      inputs.size
    } shouldBe Some(3)
    sameRows(query)
  }

  test("turn nested left joins into inner joins when an ON condition rejects the inner one") {
    // n_name = 'FRANCE' rejects the padded rows of the join with nation; its ON condition
    // c_nationkey = n_nationkey then rejects those of the join with customer
    val query =
      """from orders
        |left join customer on o_custkey = c_custkey
        |left join nation on c_nationkey = n_nationkey
        |where n_name = 'FRANCE'
        |select o_orderkey""".stripMargin
    val (p, opt) = pushed(bound(query))
    find(p) {
      case j: Join if j.kind == JoinKind.Left =>
        j
    } shouldBe None
    find(p) { case InnerJoins(inputs, _) =>
      inputs.size
    } shouldBe Some(3)
    opt.firedRules.get("outer_to_inner") shouldBe Some(2)
    sameRows(query)
  }

  test("push conjuncts over the preserved input of a right join") {
    val query =
      """from customer
        |right join orders on c_custkey = o_custkey
        |where o_orderstatus = 'F' and c_mktsegment = 'BUILDING'
        |select o_orderkey""".stripMargin
    val (p, _) = pushed(bound(query))
    find(p) { case Filter(Join(_: Scan, Filter(_: Scan, r, _), JoinKind.Right, _, _, _, _), c, _) =>
      r.toString shouldContain "lit(F"
      c.toString shouldContain "BUILDING"
    } shouldNotBe None
    sameRows(query)
  }

  test("keep conjuncts over a full join") {
    val query =
      """from customer
        |full join orders on c_custkey = o_custkey
        |where o_orderstatus = 'F'
        |select o_orderkey""".stripMargin
    val (p, _) = pushed(bound(query))
    find(p) { case Filter(Join(_: Scan, _: Scan, JoinKind.Full, lk, _, _, _), _, _) =>
      lk.size shouldBe 1
    } shouldNotBe None
    sameRows(query)
  }

  test("move conjuncts below a left join into the inner join tree on its left") {
    val query =
      """from orders
        |join customer on o_custkey = c_custkey
        |left join nation on c_nationkey = n_nationkey
        |where c_mktsegment = 'BUILDING'
        |select o_orderkey""".stripMargin
    val (p, _) = pushed(bound(query))
    val conds  = find(p) { case j: InnerJoins =>
      j.conds
    }.getOrElse(fail(s"No inner joins in\n${p.explain}"))
    val segment = conds.find(_.cond.toString.contains("BUILDING")).getOrElse(fail("not pushed"))
    // The literal count survives, for the input's selectivity
    segment.literals shouldBe Some(1)
    sameRows(query)
  }

  test("infer equalities to constants across an inner join") {
    val query =
      """from orders
        |join customer on o_custkey = c_custkey
        |where o_custkey = 100
        |select o_orderkey""".stripMargin
    val b     = bound(query)
    val conds =
      find(pushed(b)._1) { case j: InnerJoins =>
        j.conds
      }.get
    val inferred = conds.filter(c => c.cond.toString.contains("lit(100"))
    inferred.size shouldBe 2
    inferred.forall(_.literals == Some(1)) shouldBe true
    // A second run adds nothing
    val again =
      find(pushed(pushed(b)._1)._1) { case j: InnerJoins =>
        j.conds
      }.get
    again.size shouldBe conds.size
    sameRows(query)
  }

  test("keep conjuncts in place when the pass is disabled, but still extract outer join keys") {
    val query =
      """from orders
        |left join customer on o_custkey = c_custkey
        |where o_orderstatus = 'F'
        |select o_orderkey""".stripMargin
    val (p, o) = pushed(bound(query), options.withDisabled(Optimization.PushDownFilters))
    find(p) { case Filter(Join(_: Scan, _, JoinKind.Left, lk, _, _, _), _, _) =>
      lk.size shouldBe 1
    } shouldNotBe None
    o.firedRules shouldBe Map.empty
  }

  test("choose the build side of an outer join after the inputs are optimized") {
    // orders has 10x the rows of customer: the hash table holds customer
    val query =
      """from customer
        |left join orders on c_custkey = o_custkey
        |select c_custkey, o_orderkey""".stripMargin
    val p = withQuery(query)(engine.runtimePlan(_))
    find(p) { case j: Join =>
      j.kind shouldBe JoinKind.Left
      j.buildLeft shouldBe true
    } shouldNotBe None
  }

  /** Whether every input of the set operation at the top of p filters its rows */
  private def filtersEveryInput(p: RuntimePlan): Boolean =
    def filtered(i: RuntimePlan): Boolean =
      find(i) { case f: Filter =>
        f
      }.isDefined
    find(p) {
      case u: Union =>
        u.inputs.forall(filtered)
      case s: SetOp =>
        filtered(s.left) && filtered(s.right)
    }.getOrElse(false)

  test("push a filter into every input of a concat, cast to the output type") {
    // o_shippriority is an int, l_linenumber a bigint
    val query =
      """from lineitem
        |select l_linenumber as n
        |concat {
        |  from orders
        |  select o_shippriority as n
        |}
        |where n < 2""".stripMargin
    val b      = bound(query)
    val (p, o) = pushed(b)
    p shouldMatch { case u: Union =>
      u.inputs.exists(_.output.head.ptype != u.columns.head.ptype) shouldBe true
    }
    filtersEveryInput(p) shouldBe true
    o.firedRules.get("push_down_filters").isDefined shouldBe true
    sameRows(query)
  }

  test("push a filter below a dedup") {
    val query =
      """from orders
        |select o_orderstatus
        |dedup
        |where o_orderstatus = 'F'""".stripMargin
    val (p, _) = pushed(bound(query))
    p shouldMatch { case Distinct(Project(_: Filter, _, _)) =>
    }
    sameRows(query)
  }

  test("push a filter into both inputs of intersect and except") {
    for op <- Seq("intersect", "intersect all", "except", "except all") do
      val query =
        // A third of the customers have no order
        s"""from customer
           |select c_custkey as k
           |${op} {
           |  from orders
           |  select o_custkey as k
           |}
           |where k < 100""".stripMargin
      val (p, _) = pushed(bound(query))
      p shouldMatch { case _: SetOp =>
      }
      filtersEveryInput(p) shouldBe true
      rows(engine, query).nonEmpty shouldBe true
      sameRows(query)
  }

  test("push single-input join conditions into the inputs of a set operation") {
    val query =
      """from {
        |  from orders
        |  select o_custkey as k
        |  concat {
        |    from customer
        |    select c_custkey as k
        |  }
        |} as u
        |join customer on u.k = c_custkey
        |where u.k < 100
        |select c_name""".stripMargin
    val p = withQuery(query)(engine.runtimePlan(_))
    filtersEveryInput(p) shouldBe true
    sameRows(query)
  }

  test("push conjuncts over partition keys below a window") {
    val query =
      """from lineitem
        |select
        |  l_returnflag,
        |  l_linestatus,
        |  l_quantity,
        |  rank() over (partition by l_returnflag, l_linestatus order by l_quantity) as r
        |where l_returnflag = 'R' and l_quantity < 10 and r < 3""".stripMargin
    val (p, o) = pushed(bound(query))
    // Only the partition key conjunct moves below the window
    find(p) { case Window(Filter(_, cond, _), _, _) =>
      cond.toString shouldContain "lit(R"
      cond.toString shouldNotContain "lit(10"
    } shouldNotBe None
    // The others stay over the window, below the projection
    find(p) { case Filter(_: Window, cond, _) =>
      cond.toString shouldContain "lit(10"
      cond.toString shouldContain "lit(3"
    } shouldNotBe None
    // Through the projection, then below the window
    o.firedRules shouldBe Map("push_down_filters" -> 2)
    sameRows(query)
  }

  test("push only conjuncts over keys every window partitions by") {
    val query =
      """from lineitem
        |select
        |  l_returnflag,
        |  l_linestatus,
        |  sum(l_quantity) over (partition by l_returnflag) as s,
        |  count(*) over (partition by l_returnflag, l_linestatus) as n
        |where l_returnflag = 'R' and l_linestatus = 'F'""".stripMargin
    val (p, _) = pushed(bound(query))
    find(p) { case Window(Filter(_, cond, _), _, _) =>
      cond.toString shouldContain "lit(R"
      cond.toString shouldNotContain "lit(F"
    } shouldNotBe None
    sameRows(query)
  }

  test("keep conjuncts above a window without partitions") {
    val query =
      """from lineitem
        |select l_returnflag, row_number() over (order by l_orderkey) as rn
        |where l_returnflag = 'R'""".stripMargin
    val (p, o) = pushed(bound(query))
    find(p) { case Window(_: Filter, _, _) =>
      ()
    } shouldBe None
    o.firedRules shouldBe Map("push_down_filters" -> 1)
    sameRows(query)
  }

  test("push conjuncts below windows over an aggregation to its keys") {
    val query =
      """from lineitem
        |group by l_returnflag, l_linestatus
        |agg
        |  _.count as n,
        |  rank() over (partition by l_returnflag order by _.count) as r
        |where l_returnflag = 'R' and r = 1""".stripMargin
    val (p, _) = pushed(bound(query))
    find(p) { case Aggregate(Filter(_, cond, _), _, _, _) =>
      cond.toString shouldContain "lit(R"
    } shouldNotBe None
    sameRows(query)
  }

  test("push a filter into the body of a CTE read once, below its aggregation") {
    val query =
      """with t as {
        |  from lineitem
        |  group by l_returnflag
        |  agg _.count as n
        |}
        |from t
        |where l_returnflag = 'R'""".stripMargin
    val b      = bound(query)
    val (p, _) = pushed(b)
    find(p) { case Aggregate(Filter(_, cond, _), _, _, _) =>
      cond.toString shouldContain "lit(R"
    } shouldNotBe None
    sameRows(query)
  }

  test("push a filter into a nested CTE read once") {
    val query =
      """with t as {
        |  from lineitem
        |  select l_orderkey, l_quantity
        |}
        |with u as {
        |  from t
        |  select l_orderkey as k, l_quantity as q
        |}
        |from u
        |where q > 49""".stripMargin
    val b      = bound(query)
    val (p, _) = pushed(b)
    find(p) { case Filter(_: Scan, cond, _) =>
      cond.toString shouldContain "lit(49"
    } shouldNotBe None
    sameRows(query)
  }

  test("inline every read of a CTE with share_ctes off, and push into each") {
    val query =
      """with t as {
        |  from lineitem
        |  group by l_returnflag
        |  agg _.count as n
        |}
        |from t
        |where l_returnflag = 'R'
        |concat {
        |  from t
        |  where l_returnflag = 'N'
        |}""".stripMargin
    val noShare = options.withDisabled(Optimization.ShareCTEs)
    val b       = bound(query, noShare)
    find(b) { case c: CTERef =>
      c
    } shouldBe None
    val (p, _)                          = pushed(b, noShare)
    def keyFilters(p: RuntimePlan): Int =
      (
        p match
          case Aggregate(_: Filter, _, _, _) =>
            1
          case _ =>
            0
      ) + p.children.map(keyFilters).sum
    keyFilters(p) shouldBe 2
    sameRows(query, noShare)
  }

end EnginePushDownFiltersTest
