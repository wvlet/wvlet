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
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.lang.engine.plan.Planner
import wvlet.lang.engine.plan.SourceResolver
import wvlet.lang.engine.runtime.*
import wvlet.lang.model.plan.RawSQL
import wvlet.lang.model.plan.Relation
import wvlet.uni.test.UniTest

/** The PruneColumns pass, and shared CTEs computing only the columns their readers read */
class EnginePruneColumnsTest extends UniTest:
  import RuntimePlan.*

  private val options  = OptimizerOptions().withValidatePlans(true)
  private val engine   = WvletEngine(optimizer = options)
  private val disabled = engine.withOptimizer(options.withDisabled(Optimization.PruneColumns))
  EngineTPCHBench
    .tables
    .foreach(t => engine.catalog.registerParquet(t, s"spec/tpch/data/${t}.parquet"))

  private val compiler = Compiler(CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv(".")))

  private def withQuery[A](unit: CompilationUnit)(f: Context ?=> Relation => A): A =
    val r         = compiler.compileSingleUnit(unit)
    given Context = r.context
    val q         = EngineTPCHBench.queryOf(unit).getOrElse(fail(s"No query in ${unit}"))
    f(GenSQL.expand(q, summon[Context]))

  private def wv(query: String)  = CompilationUnit.fromWvletString(query)
  private def sql(query: String) = CompilationUnit.fromSqlString(query)

  /** The plan as the binder builds it, before the passes */
  private def bound(query: String): RuntimePlan =
    withQuery(wv(query)) { r =>
      val planner = Planner(
        engine.catalog,
        new SourceResolver:
          override def tableSource(name: String, fullName: String): Option[TableSource] = None
          override def fileSource(path: String): Option[TableSource]                    = None
          override def parseSql(r: RawSQL): Relation = fail("No SQL")
        ,
        options
      )
      RuntimeBinder(planner).bind(r)
    }

  private def pruned(
      p: RuntimePlan,
      options: OptimizerOptions = options
  ): (RuntimePlan, Optimizer) =
    val opt = Optimizer.only(PruneColumns, options)
    val out = opt.run(p)
    debug(out.explain)
    out.output shouldBe p.output
    (out, opt)

  private def explain(query: String): String =
    val plan = withQuery(sql(query))(q => engine.explain(q))
    debug(plan)
    plan

  /** The lines of the shared CTE body in a physical plan */
  private def sharedBody(plan: String): Seq[String] =
    plan
      .linesIterator
      .dropWhile(!_.trim.startsWith("(shared)"))
      .drop(1)
      .takeWhile(_.startsWith("    "))
      .toSeq

  private def rows(e: WvletEngine, query: String): Seq[String] =
    withQuery(sql(query)) { q =>
      e.execute(q)
        .batches
        .flatMap(b => (0 until b.size).map(i => b.columns.map(_.get(i)).mkString("|")))
        .sorted
    }

  /** The query returns the same rows with pruning and without it */
  private def sameRows(query: String): Unit =
    val r = rows(engine, query)
    r.nonEmpty shouldBe true
    r shouldBe rows(disabled, query)

  test("drop projected expressions that nothing reads") {
    val (p, o) = pruned(bound("""from lineitem
              |select l_orderkey, l_quantity + 1 as q
              |select l_orderkey""".stripMargin))
    p shouldMatch { case Project(Project(s: Scan, exprs, _), _, _) =>
      exprs.size shouldBe 1
      s.columns.map(_.name) shouldBe IndexedSeq("l_orderkey")
    }
    // The projection and the scan
    o.firedRules shouldBe Map("prune_columns" -> 2)
  }

  test("drop the calls of an aggregation that nothing reads") {
    val plan = bound("""from lineitem
              |group by l_orderkey
              |agg l_quantity.sum as s, l_extendedprice.max as m
              |select l_orderkey""".stripMargin)
    def calls(p: RuntimePlan): Option[Int] =
      p match
        case Aggregate(_, _, calls, _) =>
          Some(calls.size)
        case other =>
          other.children.iterator.flatMap(calls).nextOption()
    calls(pruned(plan)._1) shouldBe Some(0)
    calls(pruned(plan, options.withDisabled(Optimization.PruneAggregates))._1) shouldBe Some(2)
  }

  for later <- List(
      "select l_orderkey",
      "order by l_orderkey\nlimit 3\nselect l_orderkey",
      "where l_orderkey > 1\norder by l_orderkey\nlimit 3\nselect l_orderkey"
    )
  do
    test(s"don't build the rows of the groups that nothing reads: ${later.replace("\n", " | ")}") {
      def aggregates(p: RuntimePlan): List[String] =
        val calls =
          p match
            case Aggregate(_, _, calls, _) =>
              calls.map(_.toString).toList
            case _ =>
              Nil
        calls ++ p.children.flatMap(aggregates)
      def columns(p: RuntimePlan): List[String] =
        p match
          case s: Scan =>
            s.columns.map(_.name).toList
          case other =>
            other.children.flatMap(columns).toList
      val (p, _) = pruned(bound(s"from lineitem\ngroup by l_orderkey\n${later}"))
      aggregates(p) shouldBe Nil
      columns(p) shouldBe List("l_orderkey")
    }

  test("leave a plan unchanged when every column is read") {
    val p      = bound("from nation select n_nationkey, n_name, n_regionkey, n_comment")
    val (q, o) = pruned(p)
    q shouldBe p
    o.firedRules shouldBe Map.empty
  }

  private val cte =
    """with t as (
      |  select l_orderkey, l_partkey, l_suppkey, l_quantity, l_comment from lineitem
      |)
      |""".stripMargin

  test("compute a shared CTE with only the columns its readers read") {
    val query =
      s"""${cte}select a.l_orderkey, b.l_partkey
         |from t a join t b on a.l_orderkey = b.l_orderkey and a.l_suppkey = b.l_suppkey
         |where a.l_partkey < 100""".stripMargin
    val body = sharedBody(explain(query)).mkString("\n")
    body shouldContain "columns=l_orderkey,l_partkey,l_suppkey)"
    sameRows(query)
  }

  test("include the columns read by an IN subquery's reader") {
    val query =
      s"""${cte}select l_orderkey from t
         |where l_partkey in (select l_quantity from t)""".stripMargin
    val body = sharedBody(explain(query)).mkString("\n")
    body shouldContain "columns=l_orderkey,l_partkey,l_quantity)"
    sameRows(query)
  }

  test("prune a CTE read by another shared CTE") {
    val query =
      s"""${cte}, u as (
         |  select l_orderkey, l_partkey, l_quantity * 2 as q from t where l_suppkey < 50
         |)
         |select a.l_orderkey, b.q
         |from u a join u b on a.l_orderkey = b.l_orderkey
         |join t c on c.l_orderkey = a.l_orderkey""".stripMargin
    val plan = explain(query)
    plan shouldContain "columns=l_orderkey,l_suppkey,l_quantity)"
    plan shouldNotContain "l_comment"
    sameRows(query)
  }

  test("include the columns read by the right input of a parallel cross join") {
    // The parallelizer computes the right input once, outside the operator's children. Join
    // reordering is off to keep the one-row aggregate on the right
    val fixed   = engine.withOptimizer(options.withDisabled(Optimization.ReorderJoins))
    val noPrune = engine.withOptimizer(
      options.withDisabled(Optimization.ReorderJoins, Optimization.PruneColumns)
    )
    val query =
      s"""${cte}select a.l_orderkey, m.mq
         |from t a cross join (select max(l_quantity) as mq from t) m
         |where a.l_partkey < 100""".stripMargin
    val plan = withQuery(sql(query))(q => fixed.explain(q))
    debug(plan)
    plan shouldContain "CrossInput"
    sharedBody(plan).mkString("\n") shouldContain "columns=l_orderkey,l_partkey,l_quantity)"
    val r = rows(fixed, query)
    r.nonEmpty shouldBe true
    r shouldBe rows(noPrune, query)
  }

  test("compute every column of a CTE read while planning") {
    // The scalar subquery runs at plan time, before the other readers are planned
    val query =
      s"""${cte}select l_orderkey from t
         |where l_quantity = (select max(l_quantity) from t)""".stripMargin
    sharedBody(explain(query)).mkString("\n") shouldContain "l_comment"
    sameRows(query)
  }

  for (name, query, expected) <- List(
      ("a grouped aggregation", "select i % 2 as k, sum(i * 2) as s from t group by 1", 1),
      ("an aggregation without keys", "select sum(i * 2) as s from t", 1),
      ("an aggregation without keys or rows", "select sum(i * 2) as s from t where i < 0", 1),
      (
        "an empty grouped aggregation",
        "select i, sum(i * 2) as s from t where i < 0 group by i",
        0
      ),
      ("one of two aggregates", "select max(i) as m, sum(i * 2) as s from t having max(i) > 0", 1)
    )
  do
    test(s"not compute the aggregates nobody reads in ${name}") {
      val q = s"with t(i) as (values (2147483647::int), (1::int)) select count(*) from (${query}) x"
      rows(engine, q) shouldBe Seq(expected.toString)
      explain(q).contains("sum((#0") shouldBe false
    }

  test("not compute an aggregate nobody reads beside a join and in a shared CTE") {
    val t = "with t(i) as (values (2147483647::int), (1::int))"
    rows(engine, s"${t} select t.i from t, (select sum(i * 2) as s from t) x order by t.i") shouldBe
      Seq("1", "2147483647")
    rows(
      engine,
      s"""${t}, g as (
         |  select i % 2 as k, min(i) as a, max(i) as b, sum(i * 2) as s from t group by 1
         |) select x.a, y.b from g x join g y on x.k = y.k""".stripMargin
    ) shouldBe Seq("1|2147483647")
  }

  test("keep the aggregates nobody reads without prune_aggregates") {
    val off = engine.withOptimizer(options.withDisabled(Optimization.PruneAggregates))
    val q   =
      "with t(i) as (values (2147483647::int), (1::int)) " +
        "select count(*) from (select sum(i * 2) as s from t) x"
    intercept[Exception](rows(off, q)).getMessage shouldContain "overflow"
  }

end EnginePruneColumnsTest
