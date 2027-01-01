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
import wvlet.uni.test.UniTest

/**
  * Aggregations over an inner join whose calls read one side aggregate that side first
  * (`eager_aggregation`), with the rows DuckDB returns
  */
class EngineEagerAggregationTest extends UniTest:
  private val options     = OptimizerOptions().withValidatePlans(true)
  private val conformance = EngineConformance.tpch(options)
  private val disabled    = conformance
    .engine
    .withOptimizer(options.withDisabled(Optimization.EagerAggregation))

  // The TPC-H tables with their declared primary keys
  private val keyed = EngineConformance.tpch(options, declaredKeys = true)

  override def afterAll: Unit =
    conformance.close()
    keyed.close()

  private val compiler = Compiler(CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv(".")))

  private def explain(e: WvletEngine, query: String): String =
    val unit      = CompilationUnit.fromWvletString(query)
    val r         = compiler.compileSingleUnit(unit)
    given Context = r.context
    val q         = EngineTPCHBench.queryOf(unit).getOrElse(fail(s"No query in ${query}"))
    val plan      = e.explain(GenSQL.expand(q, summon[Context]))
    debug(plan)
    plan

  /** The query matches DuckDB with the rewrite on and off, and returns the plans on and off */
  private def check(
      query: String,
      disabled: WvletEngine = disabled,
      conformance: EngineConformance = conformance
  ): (String, String) =
    val on = conformance.compareQuery(query)
    if !on.matched then
      fail(on.message)
    on.message.startsWith("skipped") shouldBe false
    val unit      = CompilationUnit.fromWvletString(query)
    val r         = compiler.compileSingleUnit(unit)
    given Context = r.context
    val q         = EngineTPCHBench.queryOf(unit).getOrElse(fail(s"No query in ${query}"))
    val off       = conformance.compare(query, GenSQL.expand(q, summon[Context]), target = disabled)
    off.matched shouldBe true
    (explain(conformance.engine, query), explain(disabled, query))

  private def aggregations(plan: String): Int = plan.linesIterator.count(_.contains("HashAgg("))

  test("aggregate the orders of each customer before joining the customer strings") {
    val (on, off) = check("""from orders, customer
        |where o_custkey = c_custkey
        |group by c_name, c_address
        |select c_name, c_address, sum(o_totalprice) as s, count(*) as n, count(o_comment) as c,
        |  min(o_orderdate) as first, max(o_orderdate) as last
        |order by c_name
        |""".stripMargin)
    aggregations(on) shouldBe aggregations(off) + 1
  }

  test("combine the partial results for every duplicate of a join key") {
    // partsupp has four rows per part: each partial sum of lineitem joins all four
    val (on, off) = check("""from lineitem, partsupp
        |where l_partkey = ps_partkey
        |group by ps_partkey, ps_suppkey
        |select ps_partkey, ps_suppkey, sum(l_quantity) as q, count(*) as n, max(l_shipdate) as last
        |order by ps_partkey, ps_suppkey
        |""".stripMargin)
    aggregations(on) shouldBe aggregations(off) + 1
  }

  test("group the aggregated side by the columns a condition over the join reads") {
    val (on, off) = check("""from orders, customer
        |where o_custkey = c_custkey and o_custkey % 7 != c_nationkey
        |group by c_name
        |select c_name, sum(o_totalprice) as s, count(*) as n
        |order by c_name
        |""".stripMargin)
    aggregations(on) shouldBe aggregations(off) + 1
  }

  test("deduplicate a join input by its keys before a distinct over the joined strings") {
    // Many parts share a name prefix: the result is the distinct prefixes, not the distinct
    // (part, flag) keys that the pre-aggregation groups by
    val noDistinct = conformance
      .engine
      .withOptimizer(options.withDisabled(Optimization.EagerDistinct))
    val (on, off) = check(
      """from lineitem, part
        |where l_partkey = p_partkey
        |select distinct substring(p_name, 1, 5) as prefix, l_returnflag
        |order by prefix, l_returnflag
        |""".stripMargin,
      disabled = noDistinct
    )
    aggregations(on) shouldBe aggregations(off) + 1
  }

  test("not aggregate into groups much finer than the outer ones") {
    // 1,500 partial groups (customers) for 5 outer groups (market segments)
    val (on, off) = check("""from orders, customer
        |where o_custkey = c_custkey
        |group by c_mktsegment
        |select c_mktsegment, sum(o_totalprice) as s
        |order by c_mktsegment
        |""".stripMargin)
    aggregations(on) shouldBe aggregations(off)
  }

  test("not aggregate calls that could fail on rows the join drops") {
    // A division by a column could fail on an order without a customer, which the join drops
    val (on, off) = check("""from orders, customer
        |where o_custkey = c_custkey
        |group by c_name
        |select c_name, sum(o_totalprice / o_custkey) as s
        |order by c_name
        |""".stripMargin)
    aggregations(on) shouldBe aggregations(off)
    // A BIGINT product could pass 64 bits there
    Seq("o_orderkey * o_custkey", "o_orderkey + 1").foreach { e =>
      val (on, off) = check(s"""from orders, customer
          |where o_custkey = c_custkey
          |group by c_name
          |select c_name, sum(${e}) as s
          |order by c_name
          |""".stripMargin)
      aggregations(on) shouldBe aggregations(off)
    }
    // Nor is the smallest BIGINT divided by -1
    def quotient(by: Int) =
      s"from sql\"select c_name, sum(o_orderkey // ${by}) as s from orders, customer where o_custkey = c_custkey group by c_name\""
    val (byMinusOne, _) = check(quotient(-1))
    aggregations(byMinusOne) shouldBe aggregations(off)
    val (byTwo, _) = check(quotient(2))
    aggregations(byTwo) shouldBe aggregations(off) + 1
    val (bare, _) = check("""from orders, customer
        |where o_custkey = c_custkey
        |group by c_name
        |select c_name, sum(o_orderkey) as s
        |order by c_name
        |""".stripMargin)
    aggregations(bare) shouldBe aggregations(off) + 1
  }

  test("not aggregate before a join with a selective side") {
    val (on, off) = check("""from orders, customer
        |where o_custkey = c_custkey and c_mktsegment = 'BUILDING'
        |group by c_name
        |select c_name, sum(o_totalprice) as s
        |order by c_name
        |""".stripMargin)
    aggregations(on) shouldBe aggregations(off)
  }

  test("aggregate the finest set of a rollup over a join before the join") {
    // The finest set's aggregation is a shared input of the coarser sets, which the runtime
    // passes over the query don't reach
    val noGroupingSets = conformance
      .engine
      .withOptimizer(options.withDisabled(Optimization.EagerGroupingSets))
    val (on, off) = check(
      """from lineitem, part
        |where l_partkey = p_partkey
        |group by rollup(p_brand, p_type)
        |select p_brand, p_type, sum(l_quantity) as q, count(*) as n, avg(l_extendedprice) as p
        |order by p_brand nulls first, p_type nulls first
        |""".stripMargin,
      noGroupingSets
    )
    aggregations(on) shouldBe aggregations(off) + 1
  }

  private val noOtherSide = conformance
    .engine
    .withOptimizer(options.withDisabled(Optimization.EagerOtherSideMinMax))

  test("keep mins and maxes of the other side's columns above the join") {
    val (on, off) = check(
      """from orders, customer
        |where o_custkey = c_custkey
        |group by c_name
        |select c_name, sum(o_totalprice) as s, max(c_acctbal) as b, min(c_nationkey) as n,
        |  count(*) as c
        |order by c_name
        |""".stripMargin,
      noOtherSide
    )
    aggregations(on) shouldBe aggregations(off) + 1
  }

  test("aggregate before a join with a side crossed with a scalar") {
    // TPC-DS q23's best customers: each customer's sum against the maximum of the sums
    val (on, off) = check(
      """with mx as {
        |  from {
        |    from orders
        |    group by o_custkey
        |    select o_custkey, sum(o_totalprice) as s
        |  }
        |  select max(s) as m
        |}
        |from orders, customer, mx
        |where o_custkey = c_custkey
        |group by c_custkey
        |where sum(o_totalprice) > 0.5 * max(m)
        |select c_custkey, sum(o_totalprice) as s
        |order by c_custkey
        |""".stripMargin,
      noOtherSide
    )
    aggregations(on) shouldBe aggregations(off) + 1
  }

  private val noJoinTrees = keyed
    .engine
    .withOptimizer(options.withDisabled(Optimization.EagerAggregationInJoinTrees))

  /** The plan lines of hash aggregations whose output starts with column `col` */
  private def aggregationsBy(plan: String, col: String): Int = plan
    .linesIterator
    .count(l => l.contains("HashAgg(") && l.contains(s"-> [${col}:"))

  test("sum order lines per customer key before looking up the customer and nation") {
    // TPC-H q10: every outer group is one customer row, so the pre-aggregation replaces it
    val (on, off) = check(
      """from lineitem, orders, customer, nation
        |where l_orderkey = o_orderkey and o_custkey = c_custkey and c_nationkey = n_nationkey
        |group by c_custkey, c_name, n_name
        |select c_custkey, c_name, n_name, sum(l_extendedprice * (1 - l_discount)) as revenue,
        |  count(*) as n, max(l_shipdate) as last
        |order by revenue desc, c_custkey
        |limit 20
        |""".stripMargin,
      noJoinTrees,
      keyed
    )
    aggregationsBy(on, "o_custkey") shouldBe 1
    aggregationsBy(off, "o_custkey") shouldBe 0
    aggregations(on) shouldBe aggregations(off)
  }

  test("not aggregate in a join tree when outer groups may span several partial groups") {
    // c_name isn't a declared key: an outer group may hold several customers' partial sums
    val (on, off) = check(
      """from lineitem, orders, customer, nation
        |where l_orderkey = o_orderkey and o_custkey = c_custkey and c_nationkey = n_nationkey
        |group by c_name, n_name
        |select c_name, n_name, sum(l_quantity) as q, count(*) as n
        |order by c_name
        |""".stripMargin,
      noJoinTrees,
      keyed
    )
    on shouldBe off
  }

  test("not aggregate below a selective join in a join tree") {
    val (on, off) = check(
      """from lineitem, orders, customer, nation
        |where l_orderkey = o_orderkey and o_custkey = c_custkey and c_nationkey = n_nationkey
        |  and c_mktsegment = 'BUILDING'
        |group by c_custkey, c_name, n_name
        |select c_custkey, c_name, n_name, sum(l_quantity) as q
        |order by c_custkey
        |""".stripMargin,
      noJoinTrees,
      keyed
    )
    on shouldBe off
  }

  private val noJoinOrder = keyed
    .engine
    .withOptimizer(options.withDisabled(Optimization.EagerJoinOrder))

  private def returnedLines(condition: String): String =
    s"""from customer, orders, lineitem, nation
       |where l_orderkey = o_orderkey and o_custkey = c_custkey and c_nationkey = n_nationkey
       |  and ${condition}
       |group by c_custkey, c_name, n_name
       |select c_custkey, c_name, n_name, sum(l_extendedprice * (1 - l_discount)) as revenue
       |order by revenue desc, c_custkey
       |limit 20
       |""".stripMargin

  test("sum order lines before the lookups when both join orders cost the same") {
    // TPC-H q10's tie: without the toggle, the rounding of the cost looks customer up first
    val (on, off) = check(
      returnedLines(
        "l_returnflag = 'R' and o_orderdate >= '1996-01-01'::date and o_orderdate < '1996-04-01'::date"
      ),
      noJoinOrder,
      keyed
    )
    aggregationsBy(on, "o_custkey") shouldBe 1
    aggregationsBy(off, "o_custkey") shouldBe 0
  }

  test("keep the cheapest join order when the other one can't aggregate early either") {
    // A selective customer join would drop most lines before they are aggregated
    val (on, off) = check(
      returnedLines(
        "c_mktsegment = 'BUILDING' and o_orderdate >= '1996-01-01'::date and " +
          "o_orderdate < '1996-04-01'::date"
      ),
      noJoinOrder,
      keyed
    )
    on shouldBe off
  }

  private val tiedDates =
    "l_returnflag = 'R' and o_orderdate >= '1996-01-01'::date and o_orderdate < '1996-04-01'::date"

  test("revisit the join order when the key is held by a projected customer") {
    // The declared key reaches the group keys through a projection and a subquery
    val (on, off) = check(
      s"""from {
         |  from customer select c_custkey as ck, c_name, c_nationkey as cn
         |} as c, orders, lineitem, nation
         |where l_orderkey = o_orderkey and o_custkey = ck and cn = n_nationkey and ${tiedDates}
         |group by ck, c_name, n_name
         |select ck, c_name, n_name, sum(l_extendedprice * (1 - l_discount)) as revenue
         |order by revenue desc, ck
         |limit 20
         |""".stripMargin,
      noJoinOrder,
      keyed
    )
    aggregationsBy(on, "o_custkey") shouldBe 1
    aggregationsBy(off, "o_custkey") shouldBe 0
  }

  test("not revisit the join order when the group keys hold no declared key") {
    val (on, off) = check(
      s"""from customer, orders, lineitem, nation
         |where l_orderkey = o_orderkey and o_custkey = c_custkey and c_nationkey = n_nationkey
         |  and ${tiedDates}
         |group by c_name, n_name
         |select c_name, n_name, sum(l_extendedprice * (1 - l_discount)) as revenue
         |order by revenue desc, c_name
         |limit 20
         |""".stripMargin,
      noJoinOrder,
      keyed
    )
    on shouldBe off
  }

  private val noLookupProjection = keyed
    .engine
    .withOptimizer(options.withDisabled(Optimization.EagerLookupProjection))

  test("project the partial results when the join looks up one customer per partial group") {
    // c_custkey determines o_custkey through the join, and each o_custkey finds one customer
    val (on, off) = check(
      """from orders, customer
        |where o_custkey = c_custkey
        |group by c_custkey, c_name
        |select c_custkey, c_name, sum(o_totalprice) as s, count(*) as n, count(o_comment) as c,
        |  min(o_orderdate) as first, max(o_orderdate) as last
        |order by c_custkey
        |""".stripMargin,
      noLookupProjection,
      keyed
    )
    aggregations(on) shouldBe 1
    aggregations(off) shouldBe 2
  }

  test("merge the partial results when an outer group may span several partial groups") {
    // c_name isn't a declared key: one name may stand for several customers
    val (on, off) = check(
      """from orders, customer
        |where o_custkey = c_custkey
        |group by c_name, c_address
        |select c_name, c_address, sum(o_totalprice) as s, count(*) as n
        |order by c_name
        |""".stripMargin,
      noLookupProjection,
      keyed
    )
    on shouldBe off
  }

  private def without(o: Optimization): WvletEngine = conformance
    .engine
    .withOptimizer(options.withDisabled(o))

  private def countsByOrderKey(plan: String): Boolean = plan
    .linesIterator
    .exists(l => l.contains("HashAgg(") && l.contains("-> [o_custkey:"))

  private val noOuterCounts      = without(Optimization.OuterCountPushdown)
  private val noOuterCountsKeyed = keyed
    .engine
    .withOptimizer(options.withDisabled(Optimization.OuterCountPushdown))

  test("count the other side of an outer join per key, as a lookup of a declared key") {
    val (on, off) = check(
      """from customer
        |left join orders on c_custkey = o_custkey and o_comment not like '%special%requests%'
        |group by c_custkey
        |select c_custkey, count(*) as n, count(o_orderkey) as orders
        |order by c_custkey
        |""".stripMargin,
      noOuterCountsKeyed,
      keyed
    )
    countsByOrderKey(on) shouldBe true
    countsByOrderKey(off) shouldBe false
    aggregations(on) shouldBe aggregations(off)
  }

  test("sum the counts below an outer join when an outer group may span several rows") {
    val (on, off) = check(
      """from customer
        |left join orders on c_custkey = o_custkey and o_orderdate >= '1993-01-01':date
        |group by c_name
        |select c_name, count(*) as n, count(o_orderkey) as orders
        |order by c_name
        |""".stripMargin,
      noOuterCounts
    )
    countsByOrderKey(on) shouldBe true
    aggregations(on) shouldBe aggregations(off) + 1
  }

  test("not count below an outer join under few outer groups") {
    val (on, off) = check(
      """from customer
        |left join orders on c_custkey = o_custkey and o_orderdate >= '1993-01-01':date
        |group by c_nationkey
        |select c_nationkey, count(*) as n, count(o_orderkey) as orders
        |order by c_nationkey
        |""".stripMargin,
      noOuterCounts
    )
    on shouldBe off
  }

  test("count below a right join") {
    val (on, _) = check(
      """from orders
        |right join customer on o_custkey = c_custkey
        |group by c_custkey
        |select c_custkey, count(*) as n, count(o_comment) as orders
        |order by c_custkey
        |""".stripMargin,
      noOuterCounts
    )
    countsByOrderKey(on) shouldBe true
  }

  test(
    "not count below an outer join for calls that aren't counts of the other side, or an unsafe or two-sided condition"
  ) {
    Seq(
      "count(c_name) as n",
      "count(*) as n, sum(o_totalprice) as s",
      "count(distinct o_orderkey) as n"
    ).foreach { calls =>
      val (on, off) = check(
        s"""from customer
          |left join orders on c_custkey = o_custkey
          |group by c_custkey
          |select c_custkey, ${calls}
          |order by c_custkey
          |""".stripMargin,
        noOuterCounts
      )
      on shouldBe off
    }
    // o_orderkey * 2 may overflow on an order that no customer matches
    Seq("o_totalprice > c_acctbal", "o_orderkey * 2 > 10").foreach { cond =>
      val (on, off) = check(
        s"""from customer
          |left join orders on c_custkey = o_custkey and ${cond}
          |group by c_custkey
          |select c_custkey, count(*) as n
          |order by c_custkey
          |""".stripMargin,
        noOuterCounts
      )
      on shouldBe off
    }
  }

end EngineEagerAggregationTest
