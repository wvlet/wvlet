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
import wvlet.lang.engine.catalog.BenchmarkKeys
import wvlet.lang.engine.catalog.TableSource
import wvlet.lang.engine.exec.JoinKind
import wvlet.lang.engine.expr.CmpOp
import wvlet.lang.engine.expr.Compare
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.lang.engine.plan.Planner
import wvlet.lang.engine.plan.SourceResolver
import wvlet.lang.engine.runtime.*
import wvlet.lang.engine.vector.PType
import wvlet.lang.model.plan.RawSQL
import wvlet.lang.model.plan.Relation
import wvlet.uni.test.UniTest

/** Which aggregations [[EagerJoinOrder]] searches again, over hand-built joins of TPC-H q10 */
class EngineEagerJoinOrderTest extends UniTest:
  import RuntimePlan.*

  private val options = OptimizerOptions().withValidatePlans(true)
  private val engine  = WvletEngine(optimizer = options)
  EngineTPCHBench
    .tables
    .foreach(t =>
      engine.catalog.registerParquet(t, s"spec/tpch/data/${t}.parquet", BenchmarkKeys.of("tpch", t))
    )

  private val compiler = Compiler(CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv(".")))

  private def relation(query: String): (Relation, Context) =
    val unit      = CompilationUnit.fromWvletString(query)
    val r         = compiler.compileSingleUnit(unit)
    given Context = r.context
    val q         = EngineTPCHBench.queryOf(unit).getOrElse(fail(s"No query in ${query}"))
    (GenSQL.expand(q, summon[Context]), r.context)

  private val Seq(customer, orders, lineitem, nation) =
    val rs = Seq("from customer", "from orders", "from lineitem", "from nation").map(relation)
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
    rs.map((r, _) => planner.runtimePlan(r)): @unchecked

  private def col(p: RuntimePlan, name: String): BExpr = BExpr.ref(
    p.output.find(_.name == name).getOrElse(fail(s"No ${name} in ${p.output}"))
  )

  private def eq(l: BExpr, r: BExpr) = JoinCondition(BExpr(Compare(CmpOp.Eq, l.expr, r.expr)))

  private def join(l: RuntimePlan, r: RuntimePlan, lk: BExpr, rk: BExpr): Join = Join(
    l,
    r,
    JoinKind.Inner,
    IndexedSeq(lk),
    IndexedSeq(rk),
    None,
    buildLeft = false
  )

  private var nextId            = 100000
  private def newId(): ColumnId =
    nextId += 1
    ColumnId(nextId)

  /**
    * How many times the passes before the join search ran for an aggregation by `keys` of lineitem,
    * with the joins as lineitem ⋈ (customer ⋈ orders ⋈ nation), where the aggregation isn't
    * computed early
    */
  private def searched(keys: Seq[(RuntimePlan, String)]): Int =
    var runs     = 0
    val recorder =
      new Pass:
        override def name: String                                            = "recorder"
        override def run(p: RuntimePlan, ctx: OptimizerContext): RuntimePlan =
          runs += 1
          p
    val optimizer = Optimizer(
      Seq(recorder, ReorderJoins),
      options,
      newColumnId = Some(() => newId())
    )
    val bound = InnerJoins(
      IndexedSeq(customer, orders, lineitem, nation),
      IndexedSeq(
        eq(col(lineitem, "l_orderkey"), col(orders, "o_orderkey")),
        eq(col(orders, "o_custkey"), col(customer, "c_custkey")),
        eq(col(customer, "c_nationkey"), col(nation, "n_nationkey"))
      )
    )
    val co      = join(customer, orders, col(customer, "c_custkey"), col(orders, "o_custkey"))
    val con     = join(co, nation, col(customer, "c_nationkey"), col(nation, "n_nationkey"))
    val ordered = join(lineitem, con, col(lineitem, "l_orderkey"), col(orders, "o_orderkey"))
    val groupBy = keys.map((p, n) => col(p, n)).toIndexedSeq
    val price   = col(lineitem, "l_extendedprice")
    val sum     = AggregateCall("sum", Seq(price), distinct = false, filter = None, PType.Float64)
    val a: Aggregate = Aggregate(
      ordered,
      groupBy,
      IndexedSeq(sum),
      keys.map((p, n) => Column(newId(), n, p.output.find(_.name == n).get.ptype)).toIndexedSeq :+
        Column(newId(), "s", PType.Float64)
    )
    optimizer.eagerJoinOrder(a, bound)
    runs

  end searched

  test("search again when the group keys hold a declared key of an input joined last") {
    searched(Seq((customer, "c_custkey"), (customer, "c_name"), (nation, "n_name"))) shouldBe 1
  }

  test("search again when the group keys hold a column of the inputs joined first") {
    searched(Seq((lineitem, "l_partkey"), (customer, "c_name"), (nation, "n_name"))) shouldBe 1
  }

  test("not run the passes when the group keys hold no declared key") {
    searched(Seq((customer, "c_name"), (nation, "n_name"))) shouldBe 0
  }

  test("not run the passes when no inputs can be joined first") {
    // Every input is read by the group keys, and lineitem alone by the calls
    searched(Seq((customer, "c_custkey"), (nation, "n_name"), (orders, "o_orderkey"))) shouldBe 0
  }

end EngineEagerJoinOrderTest
