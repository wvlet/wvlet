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
package wvlet.lang.engine.distributed

import wvlet.lang.compiler.*
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.lang.engine.EngineTPCHBench
import wvlet.lang.engine.WvletEngine
import wvlet.lang.engine.exec.JoinKind
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.lang.engine.runtime.RuntimePlan
import wvlet.uni.test.UniTest

/** The stages [[StageCutter]] cuts TPC-H queries into, with and without each of its toggles */
class StageCutterTest extends UniTest:
  private val compiler = Compiler(
    CompilerOptions(sourceFolders = List("spec/tpch"), workEnv = WorkEnv("spec/tpch"))
  )

  private val engine =
    val e = WvletEngine(baseDir = "spec/tpch")
    EngineTPCHBench
      .tables
      .foreach(t => e.catalog.registerParquet(t, s"spec/tpch/data/${t}.parquet"))
    e

  private def planOf(query: String): RuntimePlan =
    val unit      = compiler.localCompilationUnits.find(_.sourceFile.fileName == s"${query}.wv").get
    val ctx       = compiler.compileSingleUnit(unit).context
    given Context = ctx
    engine.runtimePlan(GenSQL.expand(EngineTPCHBench.queryOf(unit).get, ctx))

  // The stages of a TPC-H query cut with the choices of these toggles
  private def stagesOf(
      query: String,
      o: OptimizerOptions = OptimizerOptions(),
      broadcastRows: Double = 100_000,
      broadcastBytes: Option[Long] = None,
      cut: CutOptions => CutOptions = identity
  ): StagePlan =
    val plan  = planOf(query)
    val bytes = broadcastBytes.getOrElse(
      if broadcastRows == 0 then
        0L
      else
        1L << 30
    )
    val stages = StageCutter(
      cut(CutOptions.of(o).withBroadcastRows(broadcastRows).withBroadcastBytes(bytes))
    ).cut(plan)
    // Every fragment ships as bytes and decodes to a plan that explains the same
    stages
      .stages
      .foreach { s =>
        FragmentCodec.decode(FragmentCodec.encode(s.plan)).explain shouldBe s.plan.explain
      }
    stages

  private def nodes(p: StagePlan): Seq[RuntimePlan] =
    def all(n: RuntimePlan): Seq[RuntimePlan] = n +: n.children.flatMap(all)
    p.stages.flatMap(s => all(s.plan))

  test("should hash join inputs by their keys and read the result through a gather") {
    val p = stagesOf("q3", broadcastRows = 0)
    debug(p.explain)
    p.stages.size > 3 shouldBe true
    p.root.output shouldBe ExchangePartitioning.Gather
    p.root.tasks shouldBe 1
    p.stages.exists(_.output.isInstanceOf[ExchangePartitioning.Hash]) shouldBe true
    p.stages.exists(_.output == ExchangePartitioning.Broadcast) shouldBe false
    // Producers come before their consumers, and each is read by one stage
    p.stages.foreach(s => s.inputs.foreach(i => (i.stage < s.id) shouldBe true))
    p.stages.flatMap(_.inputs.map(_.stage)).distinct.size shouldBe p.stages.size - 1
    // The scans of the leaf stages are row-local, so their tasks can run again
    p.stages.filter(_.inputs.isEmpty).forall(_.replayable) shouldBe true
    p.stages.filter(_.inputs.nonEmpty).exists(_.replayable) shouldBe false
  }

  test("should broadcast small join inputs with distributed_broadcast_joins") {
    val on  = stagesOf("q3", broadcastRows = 1e9)
    val off = stagesOf(
      "q3",
      OptimizerOptions().withDisabled(Optimization.DistributedBroadcastJoins),
      broadcastRows = 1e9
    )
    on.stages.exists(_.output == ExchangePartitioning.Broadcast) shouldBe true
    off.stages.exists(_.output == ExchangePartitioning.Broadcast) shouldBe false
  }

  test("should broadcast filtered join inputs with distributed_filtered_broadcast") {
    def broadcasts(p: StagePlan) = p.stages.count(_.output == ExchangePartitioning.Broadcast)
    val off = OptimizerOptions().withDisabled(Optimization.DistributedFilteredBroadcast)
    // q3 builds on its 15000 orders joined with the customers of one segment, about 7300 rows
    // after the date filter: under the row limit only when estimated after the filter
    val rows = stagesOf("q3", broadcastRows = 10_000, broadcastBytes = Some(0))
    broadcasts(rows) > broadcasts(stagesOf("q3", off, broadcastRows = 10_000)) shouldBe true
    // Inputs over the row limit broadcast within the byte limit, which counts every task's copy
    // (checked at run time instead with distributed_verified_broadcast)
    val unverified = OptimizerOptions().withDisabled(Optimization.DistributedVerifiedBroadcast)
    val bytes      = stagesOf("q3", unverified, broadcastRows = 0, broadcastBytes = Some(64L << 20))
    broadcasts(bytes) > 0 shouldBe true
    broadcasts(stagesOf("q3", unverified, broadcastRows = 0, broadcastBytes = Some(1))) shouldBe 0
    broadcasts(stagesOf("q3", off, broadcastRows = 0, broadcastBytes = Some(64L << 20))) shouldBe 0
  }

  test("should cut builds broadcast by their estimate as verified candidates") {
    def broadcasts(p: StagePlan) = p.stages.count(_.output == ExchangePartitioning.Broadcast)
    def verified(p: StagePlan)   = p.stages.count(s => s.verifyBroadcast && s.broadcastCandidate)
    val unverified = OptimizerOptions().withDisabled(Optimization.DistributedVerifiedBroadcast)
    val before     = stagesOf("q3", unverified, broadcastRows = 0, broadcastBytes = Some(64L << 20))
    val after      = stagesOf("q3", broadcastRows = 0, broadcastBytes = Some(64L << 20))
    debug(after.explain)
    // Each keyed broadcast by the byte limit becomes a partitioned join with a verified candidate
    verified(after) shouldBe broadcasts(before)
    broadcasts(after) shouldBe 0
    after.explain shouldContain "verified broadcast"
    // Builds within the row limit still broadcast at the cut
    verified(stagesOf("q3", broadcastRows = 1e9)) shouldBe 0
  }

  test("should cut a left build broadcast by its estimate as a verified candidate") {
    // The stages read as the left input of a join that builds on it
    def leftBuilds(p: StagePlan) = p
      .stages
      .filter { s =>
        p.consumerOf(s.id)
          .exists { (c, _) =>
            nodes(StagePlan(IndexedSeq(c))).exists {
              case j: RuntimePlan.Join if j.buildLeft =>
                j.left match
                  case RuntimePlan.Scan(e: ExchangeInput, _, _, _) =>
                    e.stage == s.id
                  case _ =>
                    false
              case _ =>
                false
            }
          }
      }
    // q8's filtered part builds the left of its join with lineitem; lineitem is over the byte
    // limit, so only the left input is broadcastable
    val on = stagesOf("q8", broadcastRows = 0, broadcastBytes = Some(1L << 20))
    debug(on.explain)
    val verified = leftBuilds(on).filter(s => s.verifyBroadcast && s.broadcastCandidate)
    verified.nonEmpty shouldBe true
    verified.foreach(s => Replanner.probeStage(on, s.id).nonEmpty shouldBe true)
    // Without the toggle, such a left input is partitioned unchecked, as past `broadcastRows`
    val off = stagesOf(
      "q8",
      OptimizerOptions().withDisabled(Optimization.DistributedVerifiedBroadcastLeft),
      broadcastRows = 0,
      broadcastBytes = Some(1L << 20)
    )
    leftBuilds(off).exists(_.verifyBroadcast) shouldBe false
    // Without verified broadcasts, the cut broadcasts it by the byte limit
    val unverified = stagesOf(
      "q8",
      OptimizerOptions().withDisabled(Optimization.DistributedVerifiedBroadcast),
      broadcastRows = 0,
      broadcastBytes = Some(1L << 20)
    )
    unverified.stages.exists(_.output == ExchangePartitioning.Broadcast) shouldBe true
  }

  test("should size verified candidates per worker with distributed_worker_sized_broadcast") {
    def verified(p: StagePlan) = p.stages.count(s => s.verifyBroadcast && s.broadcastCandidate)
    // q8's filtered part: one worker's copy fits 1 MB; a copy in each of a million tasks doesn't
    def q8(o: OptimizerOptions, bytes: Long, tasks: Int) = stagesOf(
      "q8",
      o,
      broadcastRows = 0,
      broadcastBytes = Some(bytes),
      cut = _.withTasks(tasks).withWorkerCopies(1)
    )
    val off = OptimizerOptions().withDisabled(Optimization.DistributedWorkerSizedBroadcast)
    val on  = q8(OptimizerOptions(), 1L << 20, 1_000_000)
    debug(on.explain)
    verified(on) > 0 shouldBe true
    verified(q8(off, 1L << 20, 1_000_000)) shouldBe 0
    // The candidates don't depend on the number of tasks
    verified(q8(OptimizerOptions(), 1L << 20, 4)) shouldBe verified(on)
    // Past the byte limit, no build is a candidate
    verified(q8(OptimizerOptions(), 1, 4)) shouldBe 0
  }

  test("should broadcast a small table's rows unchecked with distributed_small_source_broadcast") {
    def verified(p: StagePlan)   = p.stages.count(_.verifyBroadcast)
    def broadcasts(p: StagePlan) = p.stages.count(_.output == ExchangePartitioning.Broadcast)
    def cut(
        build: String,
        o: OptimizerOptions = OptimizerOptions(),
        bytes: Long = 1L << 20,
        tasks: Int = 4
    ) = StageCutter(
      CutOptions
        .of(o)
        .withBroadcastRows(0)
        .withBroadcastBytes(bytes)
        .withTasks(tasks)
        .withWorkerCopies(1)
    ).cut(
      sqlPlan(
        s"select l_orderkey, s_nationkey from lineitem left join (${build}) s on l_suppkey = s_suppkey"
      )
    )
    val suppliers = "select s_suppkey, s_nationkey from supplier where s_acctbal > 0"
    val on        = cut(suppliers)
    debug(on.explain)
    broadcasts(on) shouldBe 1
    verified(on) shouldBe 0
    // On any number of tasks
    broadcasts(cut(suppliers, tasks = 1_000_000)) shouldBe 1
    val off = cut(
      suppliers,
      OptimizerOptions().withDisabled(Optimization.DistributedSmallSourceBroadcast)
    )
    broadcasts(off) shouldBe 0
    verified(off) shouldBe 1
    // A string column may be longer than its estimate, so the coordinator checks the size
    val names = cut("select s_suppkey, s_name as s_nationkey from supplier where s_acctbal > 0")
    broadcasts(names) shouldBe 0
    verified(names) shouldBe 1
    // Nor does a table past the limit broadcast unchecked, however few rows its filter is estimated to keep
    val few = cut(
      "select s_suppkey, s_nationkey from supplier where s_suppkey = 1",
      bytes = 1L << 10
    )
    debug(few.explain)
    broadcasts(few) shouldBe 0
  }

  test("should aggregate in the producer tasks with distributed_partial_aggregation") {
    def aggregates(p: StagePlan) = nodes(p).count(_.isInstanceOf[RuntimePlan.Aggregate])
    // q1's avg is a sum and a count, divided above the merge
    val on  = stagesOf("q1")
    val off = stagesOf(
      "q1",
      OptimizerOptions().withDisabled(Optimization.DistributedPartialAggregation)
    )
    debug(on.explain)
    aggregates(on) shouldBe 2
    aggregates(off) shouldBe 1
    // A keyless aggregation merges in one task
    val q6 = stagesOf("q6")
    q6.root.tasks shouldBe 1
    aggregates(q6) shouldBe 2
  }

  test("should keep the top rows in the producer tasks with distributed_partial_limits") {
    def topN(p: StagePlan) = nodes(p).count {
      case s: RuntimePlan.Sort =>
        s.limit.nonEmpty
      case _ =>
        false
    }
    val on  = stagesOf("q3")
    val off = stagesOf("q3", OptimizerOptions().withDisabled(Optimization.DistributedPartialLimits))
    topN(on) shouldBe 2
    topN(off) shouldBe 1
  }

  private def sqlPlan(sql: String, engine: WvletEngine = engine): RuntimePlan =
    val unit = CompilationUnit(SourceFile.fromString("q.sql", sql))
    val c    = Compiler(
      CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv("spec/tpch"), dbType = DBType.Wvlet)
    )
    val ctx       = c.compileSingleUnit(unit).context
    given Context = ctx
    engine.runtimePlan(GenSQL.expand(EngineTPCHBench.queryOf(unit).get, ctx))

  test("should aggregate by the DISTINCT arguments in the tasks with distributed_distinct_aggs") {
    val off = OptimizerOptions().withDisabled(Optimization.DistributedDistinctAggs)
    def aggregates(sql: String, o: OptimizerOptions): Seq[Int] =
      val p = StageCutter(CutOptions.of(o)).cut(sqlPlan(sql))
      p.stages.foreach(s => FragmentCodec.decode(FragmentCodec.encode(s.plan)))
      p.stages
        .map { s =>
          nodes(StagePlan(IndexedSeq(s))).count(_.isInstanceOf[RuntimePlan.Aggregate])
        }
    val shared =
      "select avg(l_quantity), count(distinct l_partkey), sum(distinct l_partkey) from lineitem"
    // Groups in the scan's tasks, merged and aggregated in the hashed ones, and one last merge
    aggregates(shared, OptimizerOptions()) shouldBe Seq(1, 2, 1)
    aggregates(shared, off) shouldBe Seq(0, 1)
    // Different arguments, or a call that needs its rows together, read every row in one task
    Seq(
      "select count(distinct l_partkey), count(distinct l_suppkey) from lineitem",
      "select count(distinct l_partkey), median(l_quantity) from lineitem"
    ).foreach(sql => aggregates(sql, OptimizerOptions()) shouldBe Seq(0, 1))
  }

  test("should drop the aggregates nobody reads with prune_aggregates") {
    val off = OptimizerOptions().withDisabled(Optimization.PruneAggregates)
    // The plan still computes the sum: only the cut may drop it
    def readsKeys(o: OptimizerOptions): Boolean = nodes(
      StageCutter(CutOptions.of(o)).cut(
        sqlPlan(
          "select count(*) from (select sum(n_nationkey) as s from nation) x",
          engine.withOptimizer(off)
        )
      )
    ).exists {
      case a: RuntimePlan.Aggregate =>
        a.calls.exists(_.toString.contains("sum(")) &&
        a.child.output.exists(_.name == "n_nationkey")
      case _ =>
        false
    }
    readsKeys(OptimizerOptions()) shouldBe false
    readsKeys(off) shouldBe true
  }

  test("should scan no column for a row count with row_count_scans") {
    def scanned(o: OptimizerOptions): Seq[Int] = StageCutter(CutOptions.of(o))
      .cut(sqlPlan("select count(*) from nation", engine.withOptimizer(o)))
      .stages
      .map(s => FragmentCodec.decode(FragmentCodec.encode(s.plan)))
      .flatMap { p =>
        def all(n: RuntimePlan): Seq[RuntimePlan] = n +: n.children.flatMap(all)
        all(p).collect {
          case s: RuntimePlan.Scan if s.source.name == "nation" =>
            s.output.size
        }
      }
    scanned(OptimizerOptions()) shouldBe Seq(0)
    scanned(OptimizerOptions().withDisabled(Optimization.RowCountScans)) shouldBe Seq(1)
  }

  test("should keep every row in the producer tasks of an OFFSET without LIMIT") {
    val stages = StageCutter(CutOptions()).cut(sqlPlan("select n_name from nation offset 5"))
    val limits = nodes(stages).collect { case l: RuntimePlan.Limit =>
      l
    }
    limits.size shouldBe 1
    limits.head.offset shouldBe 5L
  }

  test("should read shared CTEs as their bodies") {
    val plan = sqlPlan(
      """with r as (select n_regionkey as k, count(*) as c from nation group by n_regionkey)
        |select a.k, b.c from r a join r b on a.k = b.k""".stripMargin
    )
    def all(n: RuntimePlan): Seq[RuntimePlan] = n +: n.children.flatMap(all)
    all(plan).count(_.isInstanceOf[RuntimePlan.CTERef]) shouldBe 2
    val stages = StageCutter(CutOptions()).cut(plan)
    nodes(stages).count(_.isInstanceOf[RuntimePlan.CTERef]) shouldBe 0
    // Each reader aggregates the body again
    nodes(stages).count(_.isInstanceOf[RuntimePlan.Aggregate]) shouldBe 4
  }

  // The columns every exchange carries, summed over the stages a plan is cut into
  private def exchangeColumns(p: StagePlan): Int = p.stages.init.map(_.plan.output.size).sum

  test("should ship only the columns consumers read with distributed_exchange_column_pruning") {
    val noPruning = OptimizerOptions().withDisabled(Optimization.DistributedExchangeColumnPruning)
    // A shared CTE's body ships the columns its readers read, not the scans' whole rows
    val plan = sqlPlan("""with lo as (select * from lineitem join orders on l_orderkey = o_orderkey)
        |select a.l_returnflag, count(*) from lo a join lo b on a.l_orderkey = b.o_orderkey
        |group by a.l_returnflag""".stripMargin)
    val on  = StageCutter(CutOptions.of(OptimizerOptions())).cut(plan)
    val off = StageCutter(CutOptions.of(noPruning)).cut(plan)
    debug(on.explain)
    exchangeColumns(on) < exchangeColumns(off) / 4 shouldBe true
    // Every TPC-H query ships no more columns, and the joins' keys stay behind
    val queries = Seq("q3", "q5", "q7", "q8", "q9", "q10", "q15", "q18", "q21")
    val total   = queries.map { q =>
      val a = exchangeColumns(stagesOf(q, broadcastRows = 0))
      val b = exchangeColumns(stagesOf(q, noPruning, broadcastRows = 0))
      (a <= b) shouldBe true
      (a, b)
    }
    (total.map(_._1).sum < total.map(_._2).sum) shouldBe true
  }

  private def scans(p: StagePlan, table: String): Int = nodes(p).count {
    case s: RuntimePlan.Scan =>
      s.source.name.contains(table)
    case _ =>
      false
  }

  test("should compute a shared CTE once with distributed_shared_stages") {
    val plan = sqlPlan(
      """with r as (select n_regionkey as k, count(*) as c from nation group by n_regionkey)
        |select a.k, b.c from r a join r b on a.k = b.k""".stripMargin
    )
    val stages = StageCutter(CutOptions().withSharedStages(true).withBroadcastJoins(false)).cut(
      plan
    )
    debug(stages.explain)
    nodes(stages).count(_.isInstanceOf[RuntimePlan.CTERef]) shouldBe 0
    nodes(stages).count(_.isInstanceOf[RuntimePlan.Aggregate]) shouldBe 2
    scans(stages, "nation") shouldBe 1
    // The join reads the CTE's stage hashed by the join key, and a copy of it for its other side
    val shared = stages.stages.find(s => stages.consumersOf(s.id).size == 2)
    shared.nonEmpty shouldBe true
    shared.get.output shouldBe ExchangePartitioning.Hash(IndexedSeq(0), 16)
    stages.stages.foreach(s => s.inputs.map(_.stage).distinct.size shouldBe s.inputs.size)
    stages.stages.foreach(s => s.inputs.foreach(i => (i.stage < s.id) shouldBe true))
  }

  private val noReaderFilters = CutOptions.of(
    OptimizerOptions().withDisabled(Optimization.DistributedCTEReaderFilters)
  )

  test("should filter a shared stage by the filters of its readers") {
    // The inner CTE's stage takes the filter through the outer one's
    val plan = sqlPlan("""with o as (
        |  select o_orderkey as k, o_orderpriority as p, count(*) as c
        |  from orders join lineitem on o_orderkey = l_orderkey group by o_orderkey, o_orderpriority
        |), q as (select p, k % 10 as d, sum(c) as c from o group by p, k % 10)
        |select a.d, a.c, b.c from q a join q b on a.d = b.d
        |where a.p = '1-URGENT' and b.p = '2-HIGH'""".stripMargin)
    def filtersOrders(p: StagePlan): Boolean = nodes(p).exists {
      case RuntimePlan.Filter(s: RuntimePlan.Scan, cond, _) if s.source.name.contains("orders") =>
        cond.toString.contains("1-URGENT") && cond.toString.contains("2-HIGH")
      case _ =>
        false
    }
    val on = StageCutter(CutOptions.of(OptimizerOptions())).cut(plan)
    debug(on.explain)
    scans(on, "orders") shouldBe 1
    filtersOrders(on) shouldBe true
    filtersOrders(StageCutter(noReaderFilters).cut(plan)) shouldBe false
  }

  test("should keep every row of a shared stage that a reader reads without a filter") {
    val plan = sqlPlan("""with o as (
        |  select o_orderpriority as p, count(*) as c from orders group by o_orderpriority
        |)
        |select a.c, b.c from o a join o b on a.p = b.p where a.p = '1-URGENT'
        |union all select c, c from o""".stripMargin)
    val on = StageCutter(CutOptions.of(OptimizerOptions())).cut(plan)
    debug(on.explain)
    val shared = on.stages.filter(s => on.consumersOf(s.id).size > 1)
    shared.nonEmpty shouldBe true
    // A filter on the grouping column would move into the stage that scans the table
    val scanning = on.stages.filter(_.plan.explain.contains("orders"))
    scanning.size shouldBe 1
    scanning.foreach(s => s.plan.explain.contains("Filter") shouldBe false)
  }

  test("should drop the duplicates of a shared stage whose readers read only its distinct rows") {
    // TPC-DS q95's orders shipped from two warehouses
    val plan = sqlPlan("""with two as (
        |  select a.l_orderkey as k from lineitem a, lineitem b
        |  where a.l_orderkey = b.l_orderkey and a.l_suppkey <> b.l_suppkey
        |)
        |select count(*) from orders where o_orderkey in (select k from two)
        |and o_custkey in (select c_custkey from customer, two where c_custkey = k)""".stripMargin)
    val on  = StageCutter(CutOptions.of(OptimizerOptions())).cut(plan)
    val off = StageCutter(noReaderFilters).cut(plan)
    debug(on.explain)
    scans(on, "lineitem") shouldBe 1
    scans(off, "lineitem") shouldBe 2
  }

  // A customer's totals, as in TPC-DS q04: the reader's filters are guessed to keep few rows
  private val totals =
    """with t as (
      |  select o_custkey as k, o_orderstatus as s, o_orderpriority as p,
      |    sum(o_totalprice) as v, count(*) as c, max(o_totalprice) as m
      |  from orders group by o_custkey, o_orderstatus, o_orderpriority
      |), f as (select * from t where v > 1000 and v < 90000 and c > 1 and c < 5 and m > 1000
      |  and m < 90000)
      |""".stripMargin

  // Under the limit of the filtered guess, and past the estimate of the CTE's body
  private val cteBuilds = CutOptions.of(OptimizerOptions()).withBroadcastRows(5_000)

  private def broadcasts(p: StagePlan): Int = p
    .stages
    .flatMap(_.inputs)
    .count(_.mode == ExchangeMode.Broadcast)

  test("should not broadcast a build read from a large shared CTE on a guess of its rows") {
    val plan = sqlPlan(s"${totals} select a.k, a.v, f.v from t a join f on a.k = f.k")
    val off  = StageCutter(cteBuilds.withPartitionUnknownBuilds(false)).cut(plan)
    broadcasts(off) shouldBe 1
    val on = StageCutter(cteBuilds).cut(plan)
    debug(on.explain)
    broadcasts(on) shouldBe 0
    // The coordinator may still broadcast it from its actual size
    on.stages.count(_.broadcastCandidate) shouldBe 1
    // A small CTE's builds still broadcast
    broadcasts(StageCutter(cteBuilds.withBroadcastRows(1e6)).cut(plan)) shouldBe 1
  }

  test("should check the size of a left build read from a large shared CTE") {
    // A RIGHT join with the CTE's read on the left, as the build: only the left may broadcast
    def readsCTE(p: RuntimePlan): Boolean =
      p.isInstanceOf[RuntimePlan.CTERef] || p.children.exists(readsCTE)
    def buildOnCTE(p: RuntimePlan): RuntimePlan =
      p match
        case j: RuntimePlan.Join if readsCTE(j.right) =>
          j.copy(
            left = j.right,
            right = j.left,
            leftKeys = j.rightKeys,
            rightKeys = j.leftKeys,
            kind = JoinKind.Right,
            buildLeft = true
          )
        case j: RuntimePlan.Join =>
          j.copy(kind = JoinKind.Right, buildLeft = true)
        case other =>
          other.withChildren(other.children.map(buildOnCTE))
    val plan = buildOnCTE(
      sqlPlan(
        s"""${totals} select sum(l_quantity), max(f.v) from lineitem join f on l_orderkey = f.k
        |union all select sum(c), max(v) from t""".stripMargin
      )
    )
    val off = StageCutter(cteBuilds.withPartitionUnknownBuilds(false)).cut(plan)
    broadcasts(off) shouldBe 1
    val on = StageCutter(cteBuilds).cut(plan)
    debug(on.explain)
    broadcasts(on) shouldBe 0
    on.stages.count(s => s.broadcastCandidate && s.verifyBroadcast) shouldBe 1
  }

  test("should check the size of a left build that reads a shared stage twice") {
    // A RIGHT join that builds on its left input: only the left may broadcast
    def buildLeft(p: RuntimePlan): RuntimePlan =
      p match
        case j: RuntimePlan.Join =>
          j.copy(kind = JoinKind.Right, buildLeft = true)
        case other =>
          other.withChildren(other.children.map(buildLeft))
    val plan = buildLeft(sqlPlan("""with t as (
        |  select o_custkey as k, max(o_orderkey) as o from orders group by o_custkey
        |)
        |select x.c, l_quantity from (select a.o as o, b.o as c from t a join t b on a.k = b.k) x
        |join lineitem on x.o = l_orderkey""".stripMargin))
    val on = StageCutter(
      CutOptions.of(OptimizerOptions()).withBroadcastRows(0).withBroadcastBytes(1L << 30)
    ).cut(plan)
    debug(on.explain)
    val verified = on.stages.filter(s => s.broadcastCandidate && s.verifyBroadcast)
    verified.size shouldBe 1
    // The stage that the join builds on, not the copy of the shared one
    Replanner.probeStage(on, verified.head.id).nonEmpty shouldBe true
  }

  test("should broadcast a build of the first few rows of a large shared CTE") {
    val plan = sqlPlan(s"""${totals} select a.k, b.v from t a join (
        |  select k, v from f order by v desc limit 100
        |) b on a.k = b.k""".stripMargin)
    broadcasts(StageCutter(cteBuilds).cut(plan)) shouldBe 1
  }

  test("should compute grouping-set partials once with distributed_shared_stages") {
    val plan = sqlPlan("""select l_returnflag, l_linestatus, sum(l_quantity) as q from lineitem
        |group by rollup(l_returnflag, l_linestatus)""".stripMargin)
    val one = StageCutter(CutOptions().withSharedStages(true)).cut(plan)
    val per = StageCutter(CutOptions()).cut(plan)
    debug(one.explain)
    scans(one, "lineitem") shouldBe 1
    (scans(per, "lineitem") > 1) shouldBe true
    // The toggle's default is on
    CutOptions.of(OptimizerOptions()).sharedStages shouldBe true
    CutOptions
      .of(OptimizerOptions().withDisabled(Optimization.DistributedSharedStages))
      .sharedStages shouldBe false
  }

  test("should cut a chain of CTEs that each read the one before twice") {
    val ctes = (1 to 25).map(i =>
      s"c${i} as (select a.k from c${i - 1} a join c${i - 1} b on a.k = b.k)"
    )
    val sql =
      s"with c0 as (select n_nationkey as k from nation), ${ctes.mkString(", ")} " +
        "select count(*) as n from c25"
    val unit     = CompilationUnit.fromSqlString(sql)
    val compiled = compiler.compileSingleUnit(unit)
    compiled.failureReport.map(_._2).mkString shouldBe ""
    given Context = compiled.context
    val plan = engine.runtimePlan(GenSQL.expand(EngineTPCHBench.queryOf(unit).get, summon[Context]))
    val stages = StageCutter(CutOptions.of(OptimizerOptions()).withBroadcastRows(0)).cut(plan)
    // Each level would double the plans compared and the stages visited
    JoinFilters
      .candidates(stages, maxBuildRows = 1e9)
      .foreach(fs => fs.foreach(f => JoinFilters.boundRows(stages, f.build) >= 0 shouldBe true))
    stages.stages.size < 200 shouldBe true
  }

end StageCutterTest
