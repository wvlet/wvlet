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
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.lang.model.plan.Relation
import wvlet.uni.test.UniTest

/** Shared CTEs computing only the rows their readers' filters agree on */
class EngineSharedCTEFiltersTest extends UniTest:
  // Without scan_row_filters, so that the body's filters stay Filter operators to look for
  private val options = OptimizerOptions()
    .withValidatePlans(true)
    .withDisabled(Optimization.ScanRowFilters)

  private val engine   = WvletEngine(optimizer = options)
  private val disabled = engine.withOptimizer(options.withDisabled(Optimization.PushDownCTEFilters))
  EngineTPCHBench
    .tables
    .foreach(t => engine.catalog.registerParquet(t, s"spec/tpch/data/${t}.parquet"))

  private val compiler = Compiler(CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv(".")))

  private def withQuery[A](query: String)(f: Context ?=> Relation => A): A =
    val unit      = CompilationUnit.fromSqlString(query)
    val r         = compiler.compileSingleUnit(unit)
    given Context = r.context
    val q         = EngineTPCHBench.queryOf(unit).getOrElse(fail(s"No query in ${query}"))
    f(GenSQL.expand(q, summon[Context]))

  private def explain(e: WvletEngine, query: String): String =
    val plan = withQuery(query)(q => e.explain(q))
    debug(plan)
    plan

  /** The lines of the shared CTE body in a physical plan */
  private def sharedBody(plan: String): String = plan
    .linesIterator
    .dropWhile(!_.trim.startsWith("(shared)"))
    .drop(1)
    .takeWhile(_.startsWith("    "))
    .mkString("\n")

  /** The filters in the bodies of all shared CTEs of a plan */
  private def allBodyFilters(plan: String): Seq[String] =
    val lines               = plan.linesIterator.toIndexedSeq
    def indent(i: Int): Int = lines(i).segmentLength(_ == ' ')
    val inBodies: Seq[Int]  =
      lines
        .indices
        .filter(i => lines(i).trim.startsWith("(shared)"))
        // A body is indented more than its header, and may hold the body of another CTE
        .flatMap(i => (i + 1 until lines.size).takeWhile(indent(_) > indent(i)))
        .distinct
    inBodies.map(lines(_).trim).filter(_.startsWith("↓ Filter"))

  private def bodyFilters(e: WvletEngine, query: String): Seq[String] =
    sharedBody(explain(e, query)).linesIterator.map(_.trim).filter(_.startsWith("↓ Filter")).toSeq

  private def rows(e: WvletEngine, query: String): Seq[String] =
    withQuery(query) { q =>
      e.execute(q)
        .batches
        .flatMap(b => (0 until b.size).map(i => b.columns.map(_.get(i)).mkString("|")))
        .sorted
    }

  /** The query returns the same rows with the shared filter and without it */
  private def sameRows(query: String): Unit =
    val r = rows(engine, query)
    r.nonEmpty shouldBe true
    r shouldBe rows(disabled, query)

  private val cte =
    """with t as (
      |  select l_returnflag, l_linestatus, sum(l_quantity) as q from lineitem
      |  group by l_returnflag, l_linestatus
      |)
      |""".stripMargin

  test("filter a shared CTE body by the or of its readers' conditions on a column") {
    val query =
      s"""${cte}select a.l_linestatus, a.q, b.q
         |from t a join t b on a.l_linestatus = b.l_linestatus
         |where a.l_returnflag = 'R' and b.l_returnflag = 'A' and a.q > 0""".stripMargin
    val filters = bodyFilters(engine, query)
    // Below the aggregation, before its rows are grouped; `a.q > 0` stays with its reader
    filters.size shouldBe 1
    filters.head shouldContain "lit(R:string)"
    filters.head shouldContain " or "
    filters.head shouldContain "lit(A:string)"
    filters.head shouldNotContain "lit(0"
    sameRows(query)
  }

  test("keep a reader's NOT IN list apart from one with a NULL") {
    // `not in ('F', null)` keeps no row; the other reader's `not in ('F')` keeps 'O'
    val query =
      s"""${cte}select 'a', l_linestatus from t where l_linestatus not in ('F', null)
         |union all
         |select 'b', l_linestatus from t where l_linestatus not in ('F')""".stripMargin
    rows(engine, query) shouldBe Seq("b|O")
    sameRows(query)
  }

  test("push a condition every reader has as it is") {
    val query =
      s"""${cte}select a.l_returnflag, a.q, b.q
         |from t a join t b on a.l_returnflag = b.l_returnflag
         |where a.l_linestatus = 'F' and b.l_linestatus = 'F'""".stripMargin
    val filters = bodyFilters(engine, query)
    filters.size shouldBe 1
    filters.head shouldContain "lit(F:string)"
    filters.head shouldNotContain " or "
    sameRows(query)
  }

  test("push below a filter over the body's aggregation") {
    val query =
      """with t as (
        |  select l_returnflag, l_linestatus, sum(l_quantity) as q from lineitem
        |  group by l_returnflag, l_linestatus
        |  having sum(l_quantity) > 0
        |)
        |select a.l_linestatus, a.q, b.q
        |from t a join t b on a.l_linestatus = b.l_linestatus
        |where a.l_returnflag = 'R' and b.l_returnflag = 'A'""".stripMargin
    val body = sharedBody(explain(engine, query)).linesIterator.map(_.trim).toSeq
    // The readers' condition runs before the aggregation, not after the HAVING filter
    val agg = body.indexWhere(_.contains("Agg"))
    val f   = body.indexWhere(l => l.startsWith("↓ Filter") && l.contains("lit(R:string)"))
    f shouldNotBe -1
    (f < agg) shouldBe true
    sameRows(query)
  }

  test("keep the readers' filters that can throw above a HAVING of the body") {
    // The HAVING drops the group of key 0, on which the readers' cast fails
    def cond(k: String) =
      s"cast(concat('1', case when ${k} = 0 then 'x' else '' end) as bigint) > 0"
    val query =
      s"""with t as (
         |  select o_orderkey % 3 as k, count(*) as n from orders
         |  group by o_orderkey % 3
         |  having sum(o_totalprice) > case when o_orderkey % 3 = 0 then 1e15 else 0 end
         |)
         |select a.k, a.n, b.n as n2
         |from (select * from t where ${cond("k")}) a
         |join (select * from t where ${cond("k")}) b on a.k = b.k""".stripMargin
    rows(engine, query).size shouldBe 2
    sameRows(query)
  }

  // A body whose join condition across its inputs stays a filter over the join
  private val joinCte =
    """with t as (
      |  select c_custkey, c_mktsegment, c_nationkey, c_acctbal, o_totalprice
      |  from customer join orders on c_custkey = o_custkey
      |  where o_totalprice > c_acctbal * 10
      |)
      |""".stripMargin

  /** Body lines (flow order: inputs first) of the readers' filter and of the body's own filter */
  private def filterLines(e: WvletEngine, query: String, readers: String): (Int, Int) =
    val body = sharedBody(explain(e, query)).linesIterator.map(_.trim).toSeq
    val r    = body.indexWhere(l => l.contains(readers) && !l.startsWith("Scan"))
    val own  = body.indexWhere(l => l.startsWith("↓ Filter") && l.contains("lit(10"))
    r shouldNotBe -1
    own shouldNotBe -1
    (r, own)

  private val throughDisabled = engine.withOptimizer(
    options.withDisabled(Optimization.CTEFiltersThroughFilters)
  )

  test("push the readers' filters below a filter of the body when they can't throw") {
    val query =
      s"""${joinCte}select a.c_custkey, a.o_totalprice, b.o_totalprice
         |from t a join t b on a.c_nationkey = b.c_nationkey
         |where a.c_mktsegment = 'BUILDING' and b.c_mktsegment = 'MACHINERY'""".stripMargin
    // Below the join, on the customer input, instead of after the body's own filter
    val (r, own) = filterLines(engine, query, "lit(BUILDING:string)")
    (r < own) shouldBe true
    val (rOff, ownOff) = filterLines(throughDisabled, query, "lit(BUILDING:string)")
    (rOff > ownOff) shouldBe true
    sameRows(query)
  }

  test("keep the readers' filters that can throw above a filter of the body") {
    // Division by c_nationkey (0 for ALGERIA) can fail on rows the body's filter drops
    val query =
      s"""${joinCte}select a.c_custkey, a.o_totalprice, b.o_totalprice
         |from t a join t b on a.c_custkey = b.c_custkey
         |where 100 / a.c_nationkey > 10 and 100 / b.c_nationkey > 10""".stripMargin
    val (r, own) = filterLines(engine, query, "/")
    (r > own) shouldBe true
    rows(engine, query) shouldBe rows(throughDisabled, query)
  }

  test("keep a reader's condition that another of its conditions guards out of the body") {
    val rows    = "(values ('n', '7'), ('s', 'x'), ('s', 'y')) v(kind, s)"
    val numbers = "select s from t where kind = 'n' and cast(s as int) > 3"
    val texts   = "select s from t where kind = 's' and s = 'x'"
    val large   = "select s from t where kind = 'n' and cast(s as int) > 3 and s <> '9'"
    val inTexts = "select s from t where s <> 'y' and s <> 'x' and cast(s as int) > 3"
    Seq(
      s"with t as (select * from ${rows}) ${numbers} union all ${texts}" -> 2L,
      s"with t as (select * from ${rows}) ${texts} union all ${numbers}" -> 2L,
      // Every reader has the cast, each behind its own guard
      s"with t as (select * from ${rows}) ${large} union all ${inTexts}" -> 2L,
      // A guard that every reader has, but that can throw and isn't applied itself
      """with t as (select * from (values (0, 'q', 'a'), (5, '7', 'a')) v(n, s, k))
        |select s from t where n + 1 > 1 and cast(s as int) > 3 and s <> 'q'
        |union all
        |select s from t where s <> 'q' and cast(s as int) > 3 and k = 'a' and n + 1 > 1"""
        .stripMargin -> 2L
    ).foreach { (query, expected) =>
      Seq(engine, disabled).foreach { e =>
        withQuery(query)(q => e.execute(q).batches.map(_.size.toLong).sum) shouldBe expected
      }
    }
  }

  test("keep the body unfiltered when a reader has no filter") {
    val query =
      s"""${cte}select a.l_linestatus, a.q, b.q
         |from t a join t b on a.l_linestatus = b.l_linestatus
         |where a.l_returnflag = 'R'""".stripMargin
    bodyFilters(engine, query) shouldBe Nil
    sameRows(query)
  }

  test("keep the body unfiltered when an IN subquery reads it") {
    // The IN subquery's reader reports no filter
    val query =
      s"""${cte}select l_linestatus, q from t
         |where l_returnflag = 'R'
         |  and q in (select q from t where l_returnflag = 'A')""".stripMargin
    bodyFilters(engine, query) shouldBe Nil
    rows(engine, query) shouldBe rows(disabled, query)
  }

  test("keep the body unfiltered when readers restrict different columns") {
    val query =
      s"""${cte}select l_linestatus, q from t where l_returnflag = 'R'
         |union all
         |select l_linestatus, q from t where l_linestatus = 'F'""".stripMargin
    bodyFilters(engine, query) shouldBe Nil
    sameRows(query)
  }

  test("filter a shared CTE read by another shared CTE by that CTE's filter") {
    val query =
      s"""${cte}, u as (
         |  select l_returnflag, l_linestatus, q * 2 as q2 from t where l_returnflag = 'N'
         |)
         |select a.l_linestatus, a.q2, b.q2
         |from u a join u b on a.l_linestatus = b.l_linestatus
         |join t c on c.l_linestatus = a.l_linestatus
         |where a.l_linestatus = 'O' and b.l_linestatus = 'O' and c.l_returnflag = 'N'"""
        .stripMargin
    // t's readers are u's body (l_returnflag = 'N') and c; u's are a and b (l_linestatus = 'O')
    val on                                              = allBodyFilters(explain(engine, query))
    val off                                             = allBodyFilters(explain(disabled, query))
    def count(filters: Seq[String], value: String): Int = filters.count(
      _.contains(s"lit(${value}:string)")
    )
    // The body of u has a filter on N of its own
    count(off, "N") shouldBe 1
    count(off, "O") shouldBe 0
    count(on, "N") shouldBe 2
    count(on, "O") shouldBe 2
    sameRows(query)
  }

  test("keep the body unfiltered with push_down_cte_filters off") {
    val query =
      s"""${cte}select a.l_linestatus, a.q, b.q
         |from t a join t b on a.l_linestatus = b.l_linestatus
         |where a.l_returnflag = 'R' and b.l_returnflag = 'A'""".stripMargin
    bodyFilters(disabled, query) shouldBe Nil
  }

end EngineSharedCTEFiltersTest
