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
import wvlet.lang.engine.exec.MemoryContext
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.lang.engine.runtime.RuntimePlan
import wvlet.uni.test.UniTest

/** The coordinator's rewrites at natural barriers ([[Replanner]], [[BucketAssignment]]) */
class ReplannerTest extends UniTest:
  private val compiler = Compiler(
    CompilerOptions(sourceFolders = List("spec/tpch"), workEnv = WorkEnv("spec/tpch"))
  )

  private val engine =
    val e = WvletEngine(baseDir = "spec/tpch")
    EngineTPCHBench
      .tables
      .foreach(t => e.catalog.registerParquet(t, s"spec/tpch/data/${t}.parquet"))
    e

  // q3 with every join partitioned and its builds marked as broadcast candidates
  private def q3: StagePlan = cut("q3.wv")

  private def cut(file: String): StagePlan =
    val unit      = compiler.localCompilationUnits.find(_.sourceFile.fileName == file).get
    val ctx       = compiler.compileSingleUnit(unit).context
    given Context = ctx
    val plan      = engine.runtimePlan(GenSQL.expand(EngineTPCHBench.queryOf(unit).get, ctx))
    StageCutter(
      CutOptions()
        .withTasks(4)
        .withBroadcastRows(0)
        .withBroadcastBytes(0)
        .withAdaptiveBroadcast(true)
    ).cut(plan)

  private def all(n: RuntimePlan): Seq[RuntimePlan] = n +: n.children.flatMap(all)

  // q3's stage that joins the exchanged orders and customers, and those two producer stages
  private def ordersOfCustomers(plan: StagePlan): (QueryStage, Int, Int) =
    def reads(stage: Int, table: String): Boolean =
      plan.stages(stage).inputs.isEmpty &&
        all(plan.stages(stage).plan).exists {
          case s: RuntimePlan.Scan =>
            s.source.name.contains(table)
          case _ =>
            false
        }
    val found =
      for
        s         <- plan.stages
        orders    <- Replanner.hashedInputs(s).find(reads(_, "orders"))
        customers <- Replanner.hashedInputs(s).find(reads(_, "customer"))
      yield (s, orders, customers)
    found.head

  test("should estimate a stage's output from its producers' committed rows") {
    val plan                       = q3
    val (stage, orders, customers) = ordersOfCustomers(plan)
    val width = stage.plan.output.map(c => MemoryContext.valueBytes(c.ptype)).sum.toDouble
    def rows(committed: Map[Int, Double], plan: StagePlan = plan): Option[Double] = Replanner
      .outputBytes(plan, stage.id, committed.get, OptimizerOptions())
      .map(_ / width)
    // A filter by 10 customers' keys left their 100 orders, which all join
    rows(Map(customers -> 10.0, orders -> 100.0)).get >= 50.0 shouldBe true
    rows(Map(customers -> 10.0)) shouldBe None
    // The rows of a DISTINCT are not estimated
    val distinct = plan.copy(stages =
      plan.stages.updated(stage.id, stage.copy(plan = RuntimePlan.Distinct(stage.plan)))
    )
    rows(Map(customers -> 10.0, orders -> 100.0), distinct) shouldBe None
  }

  test("should coalesce small buckets into fewer consumer tasks") {
    val a = BucketAssignment.fromBytes(
      IndexedSeq(10L, 10L, 10L, 10L, 10L, 10L, 10L, 10L).map(IndexedSeq(_)),
      maxTasks = 4,
      minTaskBytes = 30,
      split = false,
      splitTasks = 4
    )
    a shouldBe IndexedSeq(0, 0, 0, 1, 1, 1, 2, 2).map(IndexedSeq(_))
    // Nothing measured: one task
    BucketAssignment
      .fromBytes(IndexedSeq.fill(4)(IndexedSeq(0L, 0L)), 4, 1, split = true, splitTasks = 4)
      .flatten
      .toSet shouldBe Set(0)
  }

  test("should not split ordinary buckets when a large input gets more tasks than planned") {
    val bytes = IndexedSeq(90L, 110L, 95L, 105L, 90L, 110L, 1000L, 100L).map(b =>
      IndexedSeq(b / 2, b / 2)
    )
    val a = BucketAssignment.fromBytes(
      bytes,
      maxTasks = 8,
      minTaskBytes = 1,
      split = true,
      splitTasks = 2
    )
    // Only the bucket larger than half of all bytes splits
    a.map(_.distinct.size) shouldBe IndexedSeq(1, 1, 1, 1, 1, 1, 2, 1)
    a.flatten.max + 1 > 4 shouldBe true
  }

  test("should split a hot bucket by producer task") {
    val bytes = IndexedSeq(
      IndexedSeq(1L, 1L, 1L, 1L),
      IndexedSeq(100L, 100L, 100L, 100L),
      IndexedSeq(1L, 1L, 1L, 1L)
    )
    val split = BucketAssignment.fromBytes(
      bytes,
      maxTasks = 4,
      minTaskBytes = 1,
      split = true,
      splitTasks = 4
    )
    // The hot bucket's producer tasks go to consumers of about a quarter of all bytes each
    split(1).distinct.size shouldBe 4
    split(0).distinct.size shouldBe 1
    split(2).distinct.size shouldBe 1
    (split(0).toSet ++ split(2).toSet).intersect(split(1).toSet) shouldBe Set.empty
    BucketAssignment
      .fromBytes(bytes, maxTasks = 4, minTaskBytes = 1, split = false, splitTasks = 4)(1)
      .distinct
      .size shouldBe 1
  }

  test("should split a hot bucket on the right side of an inner join with distributed_skew_join") {
    // q8 joins part (left, the build) with lineitem (right) on the part key
    val plan  = cut("q8.wv")
    val stage =
      plan
        .stages
        .find(s =>
          all(s.plan).exists {
            case j: RuntimePlan.Join =>
              j.kind == wvlet.lang.engine.exec.JoinKind.Inner &&
              Replanner.hashedInputs(s).size == 2 && Replanner.splitInput(s).nonEmpty
            case _ =>
              false
          }
        )
        .get
    debug(plan.explain)
    val Seq(left, right) = Replanner.hashedInputs(stage)
    Replanner.splitInput(stage) shouldBe Some(left)
    Replanner.splitInputs(stage, bothSides = true) shouldBe IndexedSeq(left, right)
    // Bucket 1 of the right input is hot: 4 producer tasks of 100 bytes each
    val buckets          = plan.stages(left).output.buckets
    def stats(hot: Long) = StageOutputStats(
      IndexedSeq.fill(4)(IndexedSeq.fill(buckets)(1L)),
      IndexedSeq.fill(4)(
        IndexedSeq.tabulate(buckets)(b =>
          if b == 1 then
            hot
          else
            1L
        )
      )
    )
    val in: Int => StageOutputStats =
      s =>
        if s == right then
          stats(100)
        else
          stats(1)
    val one = Replanner.reads(stage, in, maxTasks = 4, minTaskBytes = 1, split = true).get
    one.splitInput shouldBe Some(left)
    val both =
      Replanner.reads(stage, in, maxTasks = 4, minTaskBytes = 1, split = true, bothSides = true).get
    both.splitInput shouldBe Some(right)
    both.assign(1).distinct.size shouldBe 4
    // With the left input hotter, the left one splits
    val leftHot: Int => StageOutputStats =
      s =>
        if s == left then
          stats(100)
        else
          stats(1)
    Replanner
      .reads(stage, leftHot, maxTasks = 4, minTaskBytes = 1, split = true, bothSides = true)
      .get
      .splitInput shouldBe Some(left)
  }

  test("should refuse to move or split a bucket some consumer read") {
    val a = BucketAssignment(BucketAssignment.byModulo(4, 2, 2))
    a.read(1, 0) shouldBe true
    a.move(1, 0) shouldBe false
    a.split(1, 1, 0) shouldBe false
    a.split(2, 1, 1) shouldBe true
    a.readersOf(2) shouldBe Set(0, 1)
    a.replan(BucketAssignment.byModulo(4, 2, 1)) shouldBe false
  }

  test("should switch a partitioned join to broadcast and merge its probe stage") {
    val plan = q3
    debug(plan.explain)
    val build     = plan.stages.find(_.broadcastCandidate).get
    val (c, mode) = plan.consumerOf(build.id).get
    mode shouldBe ExchangeMode.Hash
    val switched = Replanner.broadcastSwitch(plan, build.id).get
    debug(switched.explain)
    val c2     = switched.stages(c.id)
    val probes = Replanner.hashedInputs(c).filter(_ != build.id)
    probes.size shouldBe 1
    val probe = probes.head
    switched.stages(probe).tasks shouldBe 0
    c2.tasks shouldBe plan.stages(probe).tasks
    c2.inputs.find(_.stage == build.id).map(_.mode) shouldBe Some(ExchangeMode.Broadcast)
    // The probe stage's fragment now runs in the join's stage
    all(c2.plan).exists {
      case RuntimePlan.Scan(e: ExchangeInput, _, _, _) =>
        e.stage == probe
      case _ =>
        false
    } shouldBe false
    c2.plan.output shouldBe c.plan.output
    // Every stage is still read by at most one stage, after its producers
    switched.stages.foreach(s => s.inputs.foreach(i => (i.stage < s.id) shouldBe true))
    val read = switched.stages.flatMap(_.inputs.map(_.stage))
    read.distinct.size shouldBe read.size
    // The merged fragment ships as bytes
    FragmentCodec.decode(FragmentCodec.encode(c2.plan)).explain shouldBe c2.plan.explain
  }

  test("should switch a join to broadcast its left build and merge its right probe stage") {
    val unit      = compiler.localCompilationUnits.find(_.sourceFile.fileName == "q8.wv").get
    val ctx       = compiler.compileSingleUnit(unit).context
    given Context = ctx
    // q8's filtered part, the left build of its join with lineitem, is broadcastable only by the
    // byte limit, which lineitem is past
    val plan = StageCutter(
      CutOptions()
        .withTasks(4)
        .withBroadcastRows(0)
        .withBroadcastBytes(1L << 20)
        .withAdaptiveBroadcast(true)
        .withAdaptiveBroadcastRows(0)
        .withVerifiedBroadcast(true)
        .withVerifiedBroadcastLeft(true)
    ).cut(engine.runtimePlan(GenSQL.expand(EngineTPCHBench.queryOf(unit).get, ctx)))
    debug(plan.explain)
    val (build, c) =
      plan
        .stages
        .filter(_.verifyBroadcast)
        .flatMap(b => plan.consumerOf(b.id).map(c => (b, c._1)))
        .find { (b, c) =>
          all(c.plan).exists {
            case j: RuntimePlan.Join =>
              j.buildLeft &&
              all(j.left).exists {
                case RuntimePlan.Scan(e: ExchangeInput, _, _, _) =>
                  e.stage == b.id
                case _ =>
                  false
              }
            case _ =>
              false
          }
        }
        .get
    val (probe, joinStage) = Replanner.probeStage(plan, build.id).get
    joinStage shouldBe c.id
    val switched = Replanner.broadcastSwitch(plan, build.id).get
    debug(switched.explain)
    val c2 = switched.stages(c.id)
    switched.stages(probe).tasks shouldBe 0
    c2.tasks shouldBe plan.stages(probe).tasks
    c2.inputs.find(_.stage == build.id).map(_.mode) shouldBe Some(ExchangeMode.Broadcast)
    c2.inputs.exists(_.stage == probe) shouldBe false
    // The join still builds on its left input, now read whole by every task
    all(c2.plan).exists {
      case j: RuntimePlan.Join =>
        j.buildLeft &&
        all(j.left).exists {
          case RuntimePlan.Scan(e: ExchangeInput, _, _, _) =>
            e.stage == build.id && e.mode == ExchangeMode.Broadcast
          case _ =>
            false
        }
      case _ =>
        false
    } shouldBe true
    c2.plan.output shouldBe c.plan.output
    FragmentCodec.decode(FragmentCodec.encode(c2.plan)).explain shouldBe c2.plan.explain
  }

  test("should split only the probe side of a join, reading its build whole") {
    val plan  = q3
    val build = plan.stages.find(_.broadcastCandidate).get
    val c     = plan.consumerOf(build.id).get._1
    val probe = Replanner.splitInput(c).get
    (probe != build.id) shouldBe true
    // A merging aggregation's buckets may only move whole; a partial one above a join may split
    val aggregating = plan
      .stages
      .filter(s => s.inputs.exists(_.mode == ExchangeMode.Hash))
      .filter(s => all(s.plan).exists(_.isInstanceOf[RuntimePlan.Aggregate]))
    aggregating.nonEmpty shouldBe true
    aggregating.foreach { s =>
      val joins = all(s.plan).exists(_.isInstanceOf[RuntimePlan.Join])
      Replanner.splitInput(s).nonEmpty shouldBe joins
    }

    // Bucket 1 of the probe is hot
    def stats(s: Int): StageOutputStats =
      val p     = plan.stages(s)
      val bytes =
        IndexedSeq.tabulate(p.tasks, p.output.buckets) { (_, b) =>
          if s == probe && b == 1 then
            1000L
          else
            10L
        }
      StageOutputStats(bytes, bytes)
    val a = Replanner.reads(c, stats, maxTasks = 4, minTaskBytes = 1, split = true).get
    a.readersOf(1).size > 1 shouldBe true
    val tasks   = a.tasks
    val streams = (0 until tasks).map(t => Replanner.streamsOf(plan, c, t, "q", Some(a)))
    // Each probe stream is read once; each consumer of a probe bucket reads that build bucket whole
    val probeReads = streams.flatMap(_(probe))
    probeReads.distinct.size shouldBe probeReads.size
    probeReads.size shouldBe plan.stages(probe).tasks * plan.stages(probe).output.buckets
    for
      t <- 0 until tasks
      b <- streams(t)(probe).map(_._2).distinct
    do
      streams(t)(build.id).filter(_._2 == b).size shouldBe build.tasks
    a.splitInput shouldBe Some(probe)
    // The build is read whole by each consumer of the split bucket; each probe stream by one
    val readers = Replanner.readersOf(
      c,
      build.id,
      0,
      ExchangeMode.Hash,
      build.output.buckets,
      Some(a)
    )
    readers(1) shouldBe a.readersOf(1)
    (0 until plan.stages(probe).tasks).foreach { t =>
      Replanner.readersOf(c, probe, t, ExchangeMode.Hash, build.output.buckets, Some(a))(1) shouldBe
        Set(a.consumer(1, t))
    }
    // Without splitting, every input is read by bucket, one consumer each
    val whole = Replanner.reads(c, stats, maxTasks = 4, minTaskBytes = 1, split = false).get
    whole.splitInput shouldBe None
    val wholeStreams = (0 until whole.tasks).flatMap(t =>
      Replanner.streamsOf(plan, c, t, "q", Some(whole))(probe)
    )
    wholeStreams.distinct.size shouldBe wholeStreams.size
    wholeStreams.size shouldBe plan.stages(probe).tasks * plan.stages(probe).output.buckets
  }

end ReplannerTest
