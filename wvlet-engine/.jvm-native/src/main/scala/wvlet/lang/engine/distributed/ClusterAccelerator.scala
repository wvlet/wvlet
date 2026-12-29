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

import wvlet.lang.api.v1.query.PlanFeatures
import wvlet.lang.api.v1.query.QueryHistory
import wvlet.lang.compiler.QueryPlacement
import wvlet.lang.compiler.query.QueryProgressMonitor
import wvlet.lang.engine.SpooledResult
import wvlet.lang.engine.catalog.LocalSnapshot
import wvlet.lang.engine.catalog.TableFolderMissing
import wvlet.lang.engine.dispatch.QueryTemplates
import wvlet.lang.engine.exec.Operator
import wvlet.lang.engine.exec.QueryToken
import wvlet.lang.engine.exec.TaskRunner
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.runtime.PlanAccelerator
import wvlet.lang.engine.runtime.RuntimePlan
import wvlet.lang.engine.vector.*
import wvlet.uni.log.LogSupport

/**
  * Runs the plans the planner lowers on `cluster` as distributed queries: the planner offers the
  * root of each plan first, and this takes all of it. Shared CTE reads compute the CTE body in the
  * stages that read it ([[StageCutter]]), so the planner doesn't compute CTEs at plan time to
  * re-plan their joins.
  *
  * With `distributed_mode_selection`, [[ModeSelector]] decides by `modes` whether each plan runs on
  * the cluster at all ([[offers]]): a plan it keeps on the local engine is lowered as if there were
  * no cluster. Without it, every plan runs on the cluster. By default `modes` sends every plan to
  * the cluster too ([[ModeOptions.distributed]]). With `distributed_race_local` too, a plan near
  * the threshold runs on both ([[RaceOp]])
  */
class ClusterAccelerator(cluster: QueryCluster, modes: ModeOptions = ModeOptions.distributed)
    extends PlanAccelerator
    with LogSupport:
  def name: String = "cluster"

  // A cluster sized by its live workers has other threads for each query
  private def selector: Option[ModeSelector] =
    Option.when(cluster.optimizer.isEnabled(Optimization.DistributedModeSelection))(
      ModeSelector(
        modes,
        localThreads = TaskRunner.default.parallelism,
        clusterThreads = cluster.threads,
        hasExchangeStore = cluster.hasExchangeStore,
        footerCache = cluster.optimizer.isEnabled(Optimization.ParquetFooterCache),
        races = cluster.optimizer.isEnabled(Optimization.DistributedRaceLocal),
        sizesForced = cluster.options.durability == ExchangeDurability.None,
        waitMillis = cluster.waitMillis.toDouble
      )
    )

  // What was decided while a thread plans one query, as concurrent queries share this accelerator:
  // the planner asks again for the same plan before lowering it
  private final class Planning(val history: Option[QueryHistory]):
    // The decision for the whole query
    @volatile
    var ofQuery = Option.empty[ModeDecision]

    val decisions = java.util.IdentityHashMap[RuntimePlan, ModeDecision]()

    // The scans of the subqueries computed before the query itself was planned, and their input
    var computed      = Vector.empty[RuntimePlan.Scan]
    var computedInput = InputSize.empty

    // What the past runs say, for those subqueries
    lazy val ahead: Option[ModeDecision] = selector
      .zip(history)
      .flatMap((s, h) => s.learnAhead(h, System.currentTimeMillis()))

    /** Counts what a subquery reads, unless it is planned again */
    def compute(input: InputSize, scans: Seq[RuntimePlan.Scan]): Unit =
      def isSame(a: RuntimePlan.Scan, b: RuntimePlan.Scan) =
        (a.source eq b.source) && a.read == b.read && a.filter == b.filter
      if !scans.forall(s => computed.exists(isSame(_, s))) then
        computed ++= scans
        computedInput += input

    /** The past runs' decision to run the whole query on the cluster, its subqueries included */
    def movesAll: Option[ModeDecision] = ofQuery
      .orElse(ahead)
      .filter(d => d.learned.isDefined && d.mode == ExecutionMode.Distributed)

    // Why the cluster doesn't accept a plan
    val declined = java.util.IdentityHashMap[RuntimePlan, Seq[String]]()
    // The metadata files of the tables on file systems that the query reads
    @volatile
    var tables = Set.empty[String]

    val parts = ClusterParts(hides)

    // Whether workers don't see a table that this process does
    private def hides(e: TableFolderMissing): Boolean =
      val hidden = tables.filter(t => e.getMessage.contains(t) && LocalSnapshot.sees(t))
      hidden.foreach(cluster.hiddenTables.add)
      if hidden.nonEmpty then
        warn(s"The server runs a query itself, as ${HiddenTables.Reason}: ${e.getMessage}")
      hidden.nonEmpty

  end Planning

  private val planning = ThreadLocal[Planning]()

  override def reportPlacement(monitor: QueryProgressMonitor, local: () => Operator)(
      plan: => (Operator, Option[RuntimePlan])
  ): Operator =
    val outer = planning.get()
    val p     = Planning(
      // Not for a query of its own that runs while another is planned
      if learns && outer == null then
        monitor.history
      else
        None
    )
    planning.set(p)
    def onMove(): Unit = monitor.engineQueryMoved(HiddenTables.Placement)
    try
      val (op, root) =
        try
          plan
        catch
          // A subquery run while planning
          case e: TableFolderMissing if p.parts.movesFor(e) =>
            monitor.engineQueryPlaced(HiddenTables.Placement)
            return local()
      root.foreach { r =>
        placement(p, r, op).foreach(monitor.engineQueryPlaced)
        // A forced mode doesn't size its input
        p.ofQuery
          .map(_.input)
          .filter(_.scans > 0)
          .foreach { input =>
            val f = QueryTemplates.withInput(PlanFeatures(), r, input, p.computed)
            monitor.inputEstimated(f.inputBytes, f.inputRows)
          }
      }
      clusterOps(op).foreach { c =>
        // Not the operator, which holds the plan
        val progress = c.progress
        monitor.clusterQueryPlanned(() => progress.current)
        progress.onWorkerAwaited(monitor.workerAwaited)
      }
      if !op.isInstanceOf[ClusterOp] && clusterOps(op).nonEmpty then
        monitor.engineQueryRunsHereToo()
      op match
        // Its rows are the query's
        case c: ClusterOp =>
          c.progress.onDurableStart(monitor.durableQueryStarted)
        case _ =>
      op match
        case _ if p.tables.isEmpty || clusterOps(op).isEmpty =>
          op
        case w: WritingOperator =>
          MovableWrite(w, p.parts, onMove, local)
        case _ =>
          MovableQuery(op, p.parts, onMove, local)
    finally
      if outer == null then
        planning.remove()
      else
        planning.set(outer)
    end try

  end reportPlacement

  private def clusterOps(o: Operator): Seq[ClusterOp] =
    o match
      case c: ClusterOp =>
        Seq(c)
      case r: RaceOp =>
        Seq(r.remote)
      case _ =>
        (o.children ++ o.sharedInputs).flatMap(clusterOps).distinct

  private def placement(p: Planning, root: RuntimePlan, op: Operator): Option[String] =
    // A plan changed since it was decided to run here has no decision of its own
    val decided = Option(p.decisions.get(root)).orElse(p.ofQuery)
    val why     = decided.fold("")(d => s": ${d.explain}")
    val cannot  =
      Option(p.declined.get(root))
        .filter(_.nonEmpty)
        .fold("")(r => s": a worker can't run ${r.mkString(", ")}")
    op match
      case _: ClusterOp =>
        Some(s"the cluster${why}")
      case _: RaceOp =>
        Some(s"the cluster and the local engine at once${why}")
      case _ if clusterOps(op).nonEmpty =>
        Some(s"the cluster in part${cannot}")
      case _ if isHidden(root) =>
        Some(HiddenTables.Placement)
      case _ if decided.exists(_.mode == ExecutionMode.Local) =>
        Some(s"the local engine${why}")
      case _ =>
        Some(s"the local engine${cannot}")

  end placement

  /** The decision for `root`, or None without `distributed_mode_selection` */
  def decision(root: RuntimePlan): Option[ModeDecision] = selector.map { s =>
    val p = Option(planning.get())
    p.flatMap(q => Option(q.decisions.get(root)))
      .getOrElse {
        val own = s.decide(root)
        val d   =
          p.flatMap(_.movesAll)
            .fold(own)(m => own.copy(mode = m.mode, durability = m.durability, learned = m.learned))
        debug(s"Mode of a plan of ${root.schema.size} columns: ${d.explain}")
        p.foreach(_.decisions.put(root, d))
        d
      }
  }

  private def learns: Boolean =
    selector.isDefined && modes.mode.isEmpty && modes.learning != ModeLearning.Off &&
      cluster.optimizer.isEnabled(Optimization.DistributedLearnedModes)

  // Past runs tell about the whole query, so its subqueries go where they send it. Those computed
  // before this are only in `computed`
  override def offersQuery(root: RuntimePlan): Boolean =
    for
      p <- Option(planning.get())
      s <- selector
    do
      val d       = s.decide(root)
      val read    = d.input + p.computedInput
      val learned =
        p.ahead.filter(_ => p.computed.nonEmpty) match
          // Some of the query ran there already
          case Some(a) if d.mode == ExecutionMode.Local || a.mode == ExecutionMode.Distributed =>
            d.copy(mode = a.mode, durability = a.durability, learned = a.learned)
          case _ =>
            p.history.fold(d)(s.learn(d, _, System.currentTimeMillis(), Some(read)))
      p.decisions.put(root, learned)
      p.ofQuery = Some(learned.copy(input = read))
    offers(root)

  override def withPlacement(p: QueryPlacement): ClusterAccelerator = ClusterAccelerator(
    cluster,
    modes.withPlacement(p)
  )

  override def resumed(query: String): Option[WritingOperator] = cluster.resumed(query)

  override def durableLocation: Option[String] = cluster.exchangeStore.flatMap(_.identity)

  override def isGone(query: String): Boolean = cluster
    .exchangeStore
    .exists(!_.serverRecords.isRecorded(query))

  override def recomputesSharedCTEs: Boolean = true

  override def joinsScalarSubqueries: Boolean = true

  override def pinsLocalFiles: Boolean = cluster
    .optimizer
    .isEnabled(Optimization.DistributedLocalVersions)

  private def isHidden(root: RuntimePlan): Boolean = HiddenTables
    .tablesOf(root)
    .exists(cluster.hiddenTables.contains)

  override def offers(root: RuntimePlan): Boolean =
    Option(planning.get()).foreach { p =>
      p.tables ++= HiddenTables.tablesOf(root)
      if learns && p.ofQuery.isEmpty then
        decision(root).foreach(d => p.compute(d.input, InputSize.scansOf(root)))
    }
    !isHidden(root) && decision(root).forall(_.mode != ExecutionMode.Local)

  override def races(root: RuntimePlan): Boolean = decision(root).exists(
    _.mode == ExecutionMode.Race
  )

  // A root the cluster doesn't accept was lowered in parts: only the CPU plan runs
  override def race(cpu: Operator, accelerated: Operator): Operator =
    accelerated match
      case c: ClusterOp =>
        RaceOp(cpu, c)
      case _ =>
        cpu

  def accelerate(p: RuntimePlan, cpu: RuntimePlan => Operator): Option[Operator] =
    val prepared = cluster.prepare(p)
    val plan     = decision(p).flatMap(_.durability).fold(prepared)(prepared.withDurability)
    val accepted = cluster.accepts(plan)
    if !accepted then
      Option(planning.get()).foreach(_.declined.put(p, plan.processBound.values.toSeq.distinct))
    Option.when(accepted)(ClusterOp(cluster, plan, p.schema, Option(planning.get()).map(_.parts)))

end ClusterAccelerator

/**
  * The rows of a distributed query, run on `cluster` when first read. The whole result is read
  * before the first batch is returned, so that a query run again after a lost worker returns each
  * row once
  *
  * @param parts
  *   The distributed queries of the query that this one is a part of
  */
class ClusterOp(
    val cluster: QueryCluster,
    val plan: ClusterPlan,
    val schema: Schema,
    val parts: Option[ClusterParts] = None
) extends ClusterRowsOp
    with WritingOperator:

  override def name: String = s"Distributed[${plan.stages.stages.size} stages]"

  protected def execute(cancel: ClusterCancel): SpooledResult =
    parts.fold(cluster.run(plan, cancel))(_.run(cancel)(cluster.run(plan, cancel)))

  override def onDurableStart(f: String => Boolean): Unit = progress.onDurableStart(f)

  def writeRows(sink: WriteSink, commit: WriteCommit): Unit = cancellable(
    cluster.write(plan, ClusterWrite(sink, commit), _)
  )

end ClusterOp

/** The rows of the durable query `query`, which a coordinator that stopped left unfinished */
class ResumedOp(coordinator: ClusterCoordinator, query: String)
    extends ClusterRowsOp
    with WritingOperator:
  val plan: ClusterPlan = coordinator.journaledPlan(query)
  val schema: Schema    = plan.stages.root.plan.schema

  override def name: String = s"Resumed[${plan.stages.stages.size} stages]"

  override def onDurableStart(f: String => Boolean): Unit = progress.onDurableStart(f)

  protected def execute(cancel: ClusterCancel): SpooledResult = coordinator.resume(
    query,
    plan,
    cancel
  )

  def writeRows(sink: WriteSink, commit: WriteCommit): Unit = cancellable(
    coordinator.resumeWrite(query, plan, ClusterWrite(sink, commit), _)
  )

/** The result of a distributed query, read whole before the first batch is returned */
trait ClusterRowsOp extends Operator:
  def plan: ClusterPlan
  protected def execute(cancel: ClusterCancel): SpooledResult

  private var rows: Iterator[Batch] = null
  private var result: SpooledResult = null

  /** The stages of this query while and after it runs */
  val progress: ClusterProgress = ClusterProgress()

  override protected def extraInputs(indent: Int): Seq[String] = Seq(
    plan.explain.linesIterator.map(l => s"${"  " * indent}${l}").mkString("\n")
  )

  protected def nextBatch(): Batch =
    if rows == null then
      result = cancellable(execute)
      rows = result.batches
    if rows.hasNext then
      rows.next()
    else
      null

  // Cancelling the enclosing query stops the cluster's tasks
  protected def cancellable[A](f: ClusterCancel => A): A =
    val cancel    = ClusterCancel(progress)
    val hook      = Option(QueryToken.current).map(_.onCancel(() => cancel.cancel()))
    var succeeded = false
    try
      val r = f(cancel)
      succeeded = true
      r
    finally
      progress.countUsed(succeeded)
      hook.foreach(_.close())

  override def close(): Unit =
    rows = Iterator.empty
    if result != null then
      result.close()

end ClusterRowsOp
