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

import wvlet.lang.api.v1.query.ResourceUsage
import wvlet.lang.compiler.query.QueryResources
import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.api.v1.frontend.ClusterWorker as WorkerInfoSummary
import wvlet.lang.api.v1.frontend.ClusterTaskSpan
import wvlet.lang.api.v1.frontend.ClusterWorkerStatus
import wvlet.lang.api.v1.frontend.WorkerCluster
import wvlet.lang.api.v1.query.ClusterQuery
import wvlet.lang.api.v1.query.ClusterStage
import wvlet.lang.api.v1.query.ClusterTask
import wvlet.lang.api.v1.query.ClusterTaskStatus
import wvlet.lang.engine.SpooledResult
import wvlet.lang.engine.WvletEngine
import wvlet.lang.engine.catalog.ObjectDatabase
import wvlet.lang.engine.catalog.SourceDescriptor
import wvlet.lang.engine.catalog.TableFolderMissing
import wvlet.lang.engine.catalog.TableSource
import wvlet.lang.engine.exec.Uninterruptible
import wvlet.lang.engine.exec.MemoryContext
import wvlet.lang.engine.exec.SpillCompat
import wvlet.lang.engine.exec.TaskRunner
import wvlet.lang.engine.exec.WireInput
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.lang.engine.runtime.RuntimePlan
import wvlet.lang.engine.runtime.Stats
import wvlet.lang.engine.vector.*
import wvlet.uni.cloud.storage.StorageException
import wvlet.uni.log.LogSupport

import java.util.concurrent.atomic.AtomicLong
import java.time.Instant
import scala.collection.mutable
import scala.util.control.NonFatal

/**
  * How a cluster runs queries: `workers` worker engines with `slots` task threads each, `tasks`
  * tasks per stage that reads scans or hashed inputs, `buckets` hash buckets per exchange (each
  * from the cluster's size when not set: [[resolved]]), `pageRows` rows per exchange page, scans
  * cut into chunks of `chunkRows` rows (to spread small test tables over tasks), worker heartbeats
  * every `heartbeatMillis` and a worker lost after `leaseMillis` without one, `taskAttempts`
  * attempts per task and `queryAttempts` per query. `workerThreads` gives each worker a pool of its
  * own of that many threads for its operators (by default the process's shared pool), as a worker
  * process would have. A join's right input estimated at most `broadcastRows` rows, or (with
  * `distributed_filtered_broadcast`) at most `broadcastBytes` bytes over all the tasks that read
  * it, is broadcast ([[CutOptions]]).
  *
  * Re-planning (`design/distributed.md`, Re-planning): a join's build estimated at most
  * `adaptiveEstimateRows` rows is a broadcast candidate, switched to broadcast when it has at most
  * `adaptiveBroadcastRows` rows, or, for a build the cut would have broadcast from its estimate
  * (`distributed_verified_broadcast`), when each worker's copies of its committed bytes are at most
  * `broadcastWorkerBytes` (and, when all tasks' copies pass `probeCheckBytes`, not far more than
  * the probe side: `distributed_broadcast_probe_check`); re-planned buckets map to tasks of at
  * least `minTaskBytes` each, and to more tasks than planned when each would read more than
  * `maxTaskBytes`; with `waitForJoinInputs`, a partitioned join also waits for its streaming inputs
  * to commit so that a hot probe bucket can split (the per-edge choice of waiting over streaming);
  * with `joinFilters`, a probe stage waits for a build estimated at most `joinFilterBuildRows` rows
  * and reads only its keys ([[JoinFilters]]). With `mergeJoins` (off by default) and
  * `distributed_merge_join`, a partitioned join of sorted sources merges its exchanges; with
  * `distributed_sort_merge_join`, one whose build is estimated at least `sortMergeRows` rows (never
  * by default) sorts its exchanges for a merge join.
  *
  * Durability (`design/distributed.md`, Durability levels): under `durable`, every page is written
  * behind to `exchangeStore` and tasks commit there, so a lost worker costs only its running tasks.
  * Under `none`, a worker with `distributed_exchange_spill` spills to local disk, and past
  * `localSpoolBytes` per attempt to `exchangeStore` when one is set. A query runs at its plan's
  * durability ([[ClusterPlan.withDurability]]) or else `durability`. With `stageByStage` (for
  * `durable` queries), a stage's tasks are queued only once every stage it reads committed: for
  * jobs larger than the cluster, consumers never hold slots waiting for producers, and as nothing
  * reads a stage before it committed, a lost worker costs only its running tasks. With
  * `taskTimings` (for benchmarks), the coordinator keeps the last query's task times
  * ([[ClusterCoordinator.lastQueryTimings]]). With `liveSizing` (for a cluster whose workers join
  * and leave, as a server's), each query's slots, tasks, and buckets come from the workers live
  * when it is planned, instead of `workers`. A query fails once no worker has been live for
  * `noWorkerMillis` of its run. The coordinator keeps up to `resultMemoryBytes` of a query's result
  * in memory, and the rest in a file. A query whose tasks and exchange pages hold more than
  * `queryMemoryBytes` over all workers fails, and so does the one that holds the most on workers
  * short of memory for `lowMemoryKillMillis`, while others run
  */
final case class ClusterOptions(
    workers: Int = 2,
    slots: Option[Int] = None,
    tasks: Option[Int] = None,
    buckets: Option[Int] = None,
    broadcastRows: Double = 100_000,
    broadcastBytes: Long = 1L << 30,
    pageRows: Int = ExchangeSink.DefaultPageRows,
    chunkRows: Option[Int] = None,
    heartbeatMillis: Long = 100,
    leaseMillis: Long = 10_000,
    taskAttempts: Int = 3,
    queryAttempts: Int = 2,
    bufferBytes: Long = 256L << 20,
    spillAfterMillis: Long = 1_000,
    workerThreads: Option[Int] = None,
    adaptiveBroadcastRows: Double = 100_000,
    adaptiveEstimateRows: Double = 10_000_000,
    broadcastWorkerBytes: Long = 1L << 30,
    probeCheckBytes: Long = 64L << 20,
    minTaskBytes: Long = 16L << 20,
    maxTaskBytes: Long = 1L << 30,
    waitForJoinInputs: Boolean = false,
    joinFilters: Boolean = false,
    joinFilterBuildRows: Double = 10_000_000,
    exchangeMemoryBytes: Option[Long] = None,
    durability: ExchangeDurability = ExchangeDurability.None,
    exchangeStore: Option[ExchangeStore] = None,
    localSpoolBytes: Long = Long.MaxValue,
    stageByStage: Boolean = false,
    sortMergeRows: Double = Double.PositiveInfinity,
    mergeJoins: Boolean = false,
    taskTimings: Boolean = false,
    liveSizing: Boolean = false,
    noWorkerMillis: Long = 60_000,
    resultMemoryBytes: Long = 64L << 20,
    queryMemoryBytes: Option[Long] = None,
    lowMemoryKillMillis: Option[Long] = None
):
  require(
    workers > 0 && slots.forall(_ > 0),
    s"A cluster needs a worker slot: ${workers} x ${slots}"
  )

  require(workerThreads.forall(_ > 0), s"A worker needs a thread: ${workerThreads}")

  def withWorkers(n: Int): ClusterOptions                     = copy(workers = n)
  def withSlots(n: Int): ClusterOptions                       = copy(slots = Some(n))
  def noSlots(): ClusterOptions                               = copy(slots = None)
  def withTasks(n: Int): ClusterOptions                       = copy(tasks = Some(n))
  def noTasks(): ClusterOptions                               = copy(tasks = None)
  def withBuckets(n: Int): ClusterOptions                     = copy(buckets = Some(n))
  def noBuckets(): ClusterOptions                             = copy(buckets = None)
  def withBroadcastRows(rows: Double): ClusterOptions         = copy(broadcastRows = rows)
  def withBroadcastBytes(n: Long): ClusterOptions             = copy(broadcastBytes = n)
  def withPageRows(n: Int): ClusterOptions                    = copy(pageRows = n)
  def withChunkRows(n: Int): ClusterOptions                   = copy(chunkRows = Some(n))
  def noChunkRows(): ClusterOptions                           = copy(chunkRows = None)
  def withHeartbeatMillis(ms: Long): ClusterOptions           = copy(heartbeatMillis = ms)
  def withLeaseMillis(ms: Long): ClusterOptions               = copy(leaseMillis = ms)
  def withTaskAttempts(n: Int): ClusterOptions                = copy(taskAttempts = n)
  def withQueryAttempts(n: Int): ClusterOptions               = copy(queryAttempts = n)
  def withBufferBytes(n: Long): ClusterOptions                = copy(bufferBytes = n)
  def withSpillAfterMillis(ms: Long): ClusterOptions          = copy(spillAfterMillis = ms)
  def withAdaptiveBroadcastRows(rows: Double): ClusterOptions = copy(adaptiveBroadcastRows = rows)
  def withAdaptiveEstimateRows(rows: Double): ClusterOptions  = copy(adaptiveEstimateRows = rows)
  def withBroadcastWorkerBytes(n: Long): ClusterOptions       = copy(broadcastWorkerBytes = n)
  def withProbeCheckBytes(n: Long): ClusterOptions            = copy(probeCheckBytes = n)
  def withMinTaskBytes(n: Long): ClusterOptions               = copy(minTaskBytes = n)
  def withMaxTaskBytes(n: Long): ClusterOptions               = copy(maxTaskBytes = n)
  def withWaitForJoinInputs(b: Boolean): ClusterOptions       = copy(waitForJoinInputs = b)
  def withJoinFilters(b: Boolean): ClusterOptions             = copy(joinFilters = b)
  def withJoinFilterBuildRows(rows: Double): ClusterOptions   = copy(joinFilterBuildRows = rows)
  def withExchangeMemoryBytes(n: Long): ClusterOptions        = copy(exchangeMemoryBytes = Some(n))
  def noExchangeMemoryBytes(): ClusterOptions                 = copy(exchangeMemoryBytes = None)
  def withWorkerThreads(n: Int): ClusterOptions               = copy(workerThreads = Some(n))
  def noWorkerThreads(): ClusterOptions                       = copy(workerThreads = None)
  def withDurability(d: ExchangeDurability): ClusterOptions   = copy(durability = d)
  def withExchangeStore(s: ExchangeStore): ClusterOptions     = copy(exchangeStore = Some(s))
  def noExchangeStore(): ClusterOptions                       = copy(exchangeStore = None)
  def withLocalSpoolBytes(n: Long): ClusterOptions            = copy(localSpoolBytes = n)
  def withStageByStage(b: Boolean): ClusterOptions            = copy(stageByStage = b)
  def withSortMergeRows(rows: Double): ClusterOptions         = copy(sortMergeRows = rows)
  def withMergeJoins(b: Boolean): ClusterOptions              = copy(mergeJoins = b)
  def withTaskTimings(b: Boolean): ClusterOptions             = copy(taskTimings = b)
  def withLiveSizing(b: Boolean): ClusterOptions              = copy(liveSizing = b)
  def withNoWorkerMillis(ms: Long): ClusterOptions            = copy(noWorkerMillis = ms)
  def withResultMemoryBytes(bytes: Long): ClusterOptions      = copy(resultMemoryBytes = bytes)
  def withQueryMemoryBytes(bytes: Long): ClusterOptions       = copy(queryMemoryBytes = Some(bytes))
  def noQueryMemoryBytes(): ClusterOptions                    = copy(queryMemoryBytes = None)
  def withLowMemoryKillMillis(ms: Long): ClusterOptions       = copy(lowMemoryKillMillis = Some(ms))
  def noLowMemoryKillMillis(): ClusterOptions                 = copy(lowMemoryKillMillis = None)

  /** Task threads per worker ([[resolved]] sets it) */
  def taskSlots: Int = slots.getOrElse(2)

  /** Tasks per stage that reads scans or hashed inputs ([[resolved]] sets it) */
  def stageTasks: Int = tasks.getOrElse(4)

  /** Hash buckets per exchange ([[resolved]] sets it) */
  def hashBuckets: Int = buckets.getOrElse(16)

  /**
    * The options with the unset slots, tasks, and buckets filled in. With
    * `distributed_sized_tasks`, from the cluster: a slot per 2 of a worker's threads (at least 2),
    * a task per slot of the cluster, and 4 buckets per task (a power of two, at least 16).
    * Otherwise 2 slots, 4 tasks, and 16 buckets
    */
  def resolved(optimizer: OptimizerOptions): ClusterOptions =
    if !optimizer.isEnabled(Optimization.DistributedSizedTasks) then
      copy(slots = Some(taskSlots), tasks = Some(stageTasks), buckets = Some(hashBuckets))
    else
      val threads = workerThreads.getOrElse(TaskRunner.default.parallelism)
      val s       = slots.getOrElse(ClusterOptions.sizedSlots(threads))
      val t       = tasks.getOrElse(workers * s)
      val b       = buckets.getOrElse(Integer.highestOneBit(math.max(16, 4 * t) - 1) << 1)
      copy(slots = Some(s), tasks = Some(t), buckets = Some(b))

end ClusterOptions

object ClusterOptions:
  /** Task slots of a worker with `threads` threads under `distributed_sized_tasks` */
  def sizedSlots(threads: Int): Int = math.max(2, threads / 2)

/**
  * A distributed query planned for a cluster: its stages, each stage's fragment as bytes, the local
  * objects those bytes refer to, and, for each stage whose fragment can't leave this process, why.
  * `inputWorkers` is how many workers its input keeps busy, if the cluster can start some
  */
final class ClusterPlan(
    val stages: StagePlan,
    val fragments: IndexedSeq[Array[Byte]],
    val locals: LocalTable,
    val processBound: Map[Int, String],
    val durability: Option[ExchangeDurability] = None,
    val inputWorkers: Option[Int] = None
):
  /** This plan run at durability `d` instead of the cluster's ([[ClusterOptions.durability]]) */
  def withDurability(d: ExchangeDurability): ClusterPlan = ClusterPlan(
    stages,
    fragments,
    locals,
    processBound,
    Some(d),
    inputWorkers
  )

  def explain: String = stages
    .stages
    .reverseIterator
    .map { s =>
      val bound = processBound
        .get(s.id)
        .map(r => s"\n  (runs only in this process: ${r})")
        .getOrElse("")
      s"${s.explain}${bound}"
    }
    .mkString("\n")

end ClusterPlan

/**
  * What a coordinator did, for tests, logs and benchmarks: the exchange pages, rows and encoded
  * bytes of committed attempts (from their [[BucketStats]]), the time spent encoding fragments, and
  * the result rows read
  */
final class ClusterStats:
  val queries             = AtomicLong()
  val queryRetries        = AtomicLong()
  val tasks               = AtomicLong()
  val taskRetries         = AtomicLong()
  val lostWorkers         = AtomicLong()
  val memoryKills         = AtomicLong()
  val processBound        = AtomicLong()
  val stagesPlanned       = AtomicLong()
  val pages               = AtomicLong()
  val pageRows            = AtomicLong()
  val pageBytes           = AtomicLong()
  val fragmentEncodeNanos = AtomicLong()
  val resultRows          = AtomicLong()
  // Re-planning: joins switched to broadcast, stages whose buckets were mapped from statistics,
  // buckets split by producer task, and those of an input only distributed_skew_join may split
  val broadcastSwitches = AtomicLong()
  val bucketReplans     = AtomicLong()
  val bucketSplits      = AtomicLong()
  val skewJoinSplits    = AtomicLong()
  // Stages run in the stage that read them, partitioned by the same key
  // (distributed_copartitioned_joins)
  val copartitionedJoins = AtomicLong()
  // Stages mapped to more tasks than planned, for their input (distributed_large_task_inputs)
  val largeInputStages = AtomicLong()
  // Probe stages that read only the keys of a committed build (distributed_join_filters)
  val joinFilters = AtomicLong()
  // Coordinator recovery: queries resumed, tasks found committed, abandoned objects swept
  val resumedQueries = AtomicLong()
  val restoredTasks  = AtomicLong()
  val sweptObjects   = AtomicLong()
  // Exchange inputs read merged by key for a merge join (distributed_merge_join)
  val mergedInputs = AtomicLong()
  // Joins whose inputs are read by bucket, without an exchange (distributed_bucket_join)
  val bucketJoins = AtomicLong()

  /** Every counter by name */
  def counters: Seq[(String, Long)] = Seq(
    "queries"               -> queries.get,
    "query_retries"         -> queryRetries.get,
    "tasks"                 -> tasks.get,
    "task_retries"          -> taskRetries.get,
    "lost_workers"          -> lostWorkers.get,
    "process_bound"         -> processBound.get,
    "stages"                -> stagesPlanned.get,
    "pages"                 -> pages.get,
    "page_rows"             -> pageRows.get,
    "page_bytes"            -> pageBytes.get,
    "fragment_encode_nanos" -> fragmentEncodeNanos.get,
    "result_rows"           -> resultRows.get,
    "merged_inputs"         -> mergedInputs.get,
    "bucket_joins"          -> bucketJoins.get,
    "broadcast_switches"    -> broadcastSwitches.get,
    "bucket_replans"        -> bucketReplans.get,
    "bucket_splits"         -> bucketSplits.get,
    "skew_join_splits"      -> skewJoinSplits.get,
    "copartitioned_joins"   -> copartitionedJoins.get,
    "large_input_stages"    -> largeInputStages.get,
    "join_filters"          -> joinFilters.get,
    "resumed_queries"       -> resumedQueries.get,
    "restored_tasks"        -> restoredTasks.get,
    "swept_objects"         -> sweptObjects.get,
    "memory_kills"          -> memoryKills.get
  )

end ClusterStats

/**
  * Stops a distributed query from another thread ([[QueryCluster.execute]]): the coordinator fails
  * the query, its workers stop its tasks and drop its buffers and spools at their next heartbeat
  */
final class ClusterCancel(val progress: ClusterProgress = ClusterProgress()):
  private var cancelled        = false
  private var hook: () => Unit = null

  def cancel(): Unit =
    val h = synchronized {
      cancelled = true
      hook
    }
    if h != null then
      h()

  def isCancelled: Boolean = synchronized(cancelled)

  /** Run `f` on [[cancel]], or now if it was cancelled; it replaces an earlier hook */
  private[distributed] def onCancel(f: () => Unit): Unit =
    val now = synchronized {
      hook = f
      cancelled
    }
    if now then
      f()

object ClusterCancel:
  private[distributed] def cancelled(): Exception = StatusCode
    .QUERY_CANCELLED
    .newException("The distributed query was cancelled")

/** What the last stage of a query writes, and where the attempts of its tasks commit their files */
final class ClusterWrite(val sink: WriteSink, val commit: WriteCommit)

/** A cluster that runs planned distributed queries ([[ClusterAccelerator]]'s target) */
trait QueryCluster:
  /** The stages of `plan`, with each stage's fragment encoded */
  def prepare(plan: RuntimePlan): ClusterPlan

  /** Run a planned query and return its rows, all in memory */
  def execute(plan: ClusterPlan, cancel: ClusterCancel = ClusterCancel()): IndexedSeq[Batch] =
    val r = run(plan, cancel)
    try r.batches.toIndexedSeq
    finally r.close()

  /**
    * Run a planned query to its end and return its result, unless `cancel` stops it first: it then
    * fails with QUERY_CANCELLED once its tasks were told to stop and its exchange data is released.
    * Rows past [[ClusterOptions.resultMemoryBytes]] are in a file that closing the result deletes
    */
  def run(plan: ClusterPlan, cancel: ClusterCancel): SpooledResult

  /**
    * Run a planned query whose last stage writes its rows as `write` says, until every task's files
    * are committed to `write.commit`. Throws [[WriteFolderMissing]] when a worker doesn't see the
    * folder of the files
    */
  def write(plan: ClusterPlan, write: ClusterWrite, cancel: ClusterCancel): Unit

  /**
    * The durable query `query`, which a cluster that stopped left unfinished, to go on with its
    * write
    */
  def resumed(query: String): Option[WritingOperator] = None

  /** Where the durable queries of this cluster are, if it runs any */
  def exchangeStore: Option[ExchangeStore] = None

  /**
    * Counters by name, for benchmarks: monotonic except those ending in `peak_bytes`. Empty for a
    * cluster that keeps none
    */
  def counters: Seq[(String, Long)] = Nil

  /** How long a query that starts now waits for the first worker to start; 0 if one is there */
  def waitMillis: Long = 0

  /** Whether this cluster can run `plan`; the planner runs it on the local engine otherwise */
  def accepts(plan: ClusterPlan): Boolean = true

  /** How this cluster runs queries */
  def options: ClusterOptions

  /** The tables that workers of this cluster couldn't read for lack of their folder */
  final val hiddenTables: HiddenTables = HiddenTables()

  /** The optimizer toggles of the engine this cluster plans with */
  def optimizer: wvlet.lang.engine.plan.OptimizerOptions

  /**
    * Task threads over all workers, for choosing between the local engine and this cluster
    * ([[ModeSelector]])
    */
  def threads: Int = options.workers * options.workerThreads.getOrElse(options.taskSlots)

  /** Whether queries may run `durable`, as the cluster has an exchange store */
  def hasExchangeStore: Boolean = options.exchangeStore.isDefined

end QueryCluster

/**
  * The coordinator of a cluster (`design/distributed.md`): cuts each query into stages
  * ([[StageCutter]]) and queues every task of every stage at once, producers first. Workers lease
  * tasks through [[CoordinatorApi]] and keep their leases by heartbeats; each worker holds its
  * attempts' output buffers, and consumers (worker tasks, and this coordinator reading the result)
  * fetch pages through `transport` from the attempt [[locate]] names.
  *
  * Under `none`, the commit marker of a task lives here: the first attempt to complete wins. A
  * worker without a heartbeat for `leaseMillis` is lost with its attempts: a replayable task
  * without exchange inputs runs again, and its consumers skip the pages they already read; any
  * other loss runs the query again, up to `queryAttempts` times.
  *
  * Under `durable`, workers write every page behind to `options.exchangeStore` and commit there
  * ([[ObjectStoreCommitMarkers]]); the marker, not this coordinator, says which attempt won. A lost
  * worker's committed output is read from the store ([[ProducerLocation.Stored]]), and its running
  * tasks run again when they are replayable or no consumer reads them yet. So does a task that
  * failed through what may be its worker's fault, on another worker. A query's objects are deleted
  * once it ends.
  *
  * Coordinator recovery (`design/distributed.md`): under `durable`, each run of a query claims an
  * epoch in its [[QueryJournal]] and numbers attempts within it, and journals its plan and each
  * re-planning decision. [[resume]] runs a query a coordinator that stopped left behind: only the
  * tasks without a commit run, under the recorded decisions.
  *
  * `engine` gives the optimizer toggles of the cut.
  */
class ClusterCoordinator(
    engine: WvletEngine,
    clusterOptions: ClusterOptions,
    transport: => PageTransport
) extends QueryCluster
    with CoordinatorApi
    with AutoCloseable
    with LogSupport:

  /** The options with slots, tasks, and buckets resolved for this engine's toggles */
  val options: ClusterOptions = clusterOptions.resolved(engine.optimizer)

  require(
    options.durability != ExchangeDurability.Local,
    "A cluster runs exchanges at durability none or durable"
  )

  require(
    options.durability != ExchangeDurability.Durable || options.exchangeStore.isDefined,
    "A durable exchange needs an exchange store"
  )

  require(
    !options.stageByStage || options.exchangeStore.isDefined,
    "A stage-by-stage schedule needs an exchange store"
  )

  val stats = ClusterStats()

  /** What starts workers when queries need them; None if only operators do */
  @volatile
  var supply: Option[WorkerSupply] = None

  // While workers can't be started, only the live ones count
  private def growing: Option[WorkerSupply] = supply.filter(_.failure.isEmpty)

  // The options with the slots, tasks, and buckets of a query for the live workers, or for
  // `inputWorkers` if those can start
  private def sizedOptions(inputWorkers: Option[Int]): ClusterOptions =
    val live =
      if options.liveSizing && engine.optimizer.isEnabled(Optimization.DistributedSizedTasks) then
        val now = lock.synchronized(liveStates.map(_.slots).toIndexedSeq)
        growing.fold(now)(s => now.padTo(inputWorkers.getOrElse(1), s.slots))
      else
        IndexedSeq.empty
    if live.isEmpty then
      options
    else
      clusterOptions
        .withWorkers(live.size)
        .withSlots(clusterOptions.slots.getOrElse(live.max))
        .withTasks(clusterOptions.tasks.getOrElse(live.sum))
        .resolved(engine.optimizer)

  // The workers that the input of `plan` keeps busy
  private def inputWorkersOf(plan: RuntimePlan): Option[Int] = supply.map { s =>
    val input = InputSize.of(plan, engine.optimizer.isEnabled(Optimization.ParquetFooterCache))
    if input.unknown > 0 then
      s.maxWorkers
    else
      (
        input.bytes / (options.minTaskBytes * s.slots) + 1
      ).min(s.maxWorkers.toLong).toInt
  }

  private def cutOptions(inputWorkers: Option[Int]): CutOptions =
    val sized = sizedOptions(inputWorkers)
    val c     = baseCutOptions
      .withTasks(sized.stageTasks)
      .withBuckets(sized.hashBuckets)
      .withWorkerCopies(sized.taskSlots)
    c.withMergeJoins(c.mergeJoins && options.mergeJoins)

  private val baseCutOptions = CutOptions
    .of(engine.optimizer)
    .withBroadcastRows(options.broadcastRows)
    .withBroadcastBytes(options.broadcastBytes)
    .withAdaptiveBroadcastRows(options.adaptiveEstimateRows)
    .withSortMergeRows(options.sortMergeRows)

  def optimizer: wvlet.lang.engine.plan.OptimizerOptions = engine.optimizer

  private val adaptiveBroadcast = engine
    .optimizer
    .isEnabled(wvlet.lang.engine.plan.Optimization.DistributedAdaptiveBroadcast)

  private val adaptiveBuckets = engine
    .optimizer
    .isEnabled(wvlet.lang.engine.plan.Optimization.DistributedAdaptiveBuckets)

  private val skewJoin =
    adaptiveBuckets &&
      engine.optimizer.isEnabled(wvlet.lang.engine.plan.Optimization.DistributedSkewJoin)

  private val joinFilters =
    options.joinFilters &&
      engine.optimizer.isEnabled(wvlet.lang.engine.plan.Optimization.DistributedJoinFilters)

  private val bloomJoinFilters =
    engine.optimizer.isEnabled(wvlet.lang.engine.plan.Optimization.DistributedJoinFilters) &&
      engine.optimizer.isEnabled(wvlet.lang.engine.plan.Optimization.DistributedBloomJoinFilters)

  private val workerSharedBlooms = engine
    .optimizer
    .isEnabled(wvlet.lang.engine.plan.Optimization.DistributedWorkerSharedBlooms)

  private val havingBuildFilters = engine
    .optimizer
    .isEnabled(wvlet.lang.engine.plan.Optimization.DistributedHavingBuildFilters)

  private val stageOrderLeases = engine
    .optimizer
    .isEnabled(wvlet.lang.engine.plan.Optimization.DistributedStageOrderLeases)

  private val largeTaskInputs = engine
    .optimizer
    .isEnabled(wvlet.lang.engine.plan.Optimization.DistributedLargeTaskInputs)

  private val copartitionedJoins = engine
    .optimizer
    .isEnabled(wvlet.lang.engine.plan.Optimization.DistributedCopartitionedJoins)

  private val broadcastProbeCheck = engine
    .optimizer
    .isEnabled(wvlet.lang.engine.plan.Optimization.DistributedBroadcastProbeCheck)

  private val fairLeases = engine
    .optimizer
    .isEnabled(wvlet.lang.engine.plan.Optimization.DistributedFairLeases)

  private val buildFirstLeases =
    stageOrderLeases &&
      engine.optimizer.isEnabled(wvlet.lang.engine.plan.Optimization.DistributedBuildFirstLeases)

  private val provisionalFilters =
    bloomJoinFilters &&
      engine
        .optimizer
        .isEnabled(wvlet.lang.engine.plan.Optimization.DistributedProvisionalJoinFilters)

  private val sparseBlooms = engine
    .optimizer
    .isEnabled(wvlet.lang.engine.plan.Optimization.DistributedSparseBlooms)

  private val candidateFilters =
    bloomJoinFilters &&
      engine
        .optimizer
        .isEnabled(wvlet.lang.engine.plan.Optimization.DistributedCandidateJoinFilters)

  private val bloomMaxWords =
    if engine.optimizer.isEnabled(wvlet.lang.engine.plan.Optimization.DistributedLargeJoinBlooms)
    then
      KeyBloom.LargeMaxWords
    else
      KeyBloom.MaxWords

  private val foldBlooms = bloomMaxWords > KeyBloom.MaxWords

  private val bloomProbeRatio =
    if bloomMaxWords > KeyBloom.MaxWords then
      JoinFilters.LargeBloomProbeRatio
    else
      JoinFilters.BloomProbeRatio

  // The copies of a broadcast build a worker holds: each of its slots builds its own
  private def workerCopies: Long = sizedOptions(None).taskSlots.toLong

  // Query ids of a cluster that may run durable queries name object prefixes, so they differ
  // across coordinators
  private val idPrefix =
    if options.exchangeStore.isDefined then
      s"q${java.lang.Long.toHexString(scala.util.Random.nextLong() >>> 16)}-"
    else
      "q"

  private val lock     = Object()
  private val queue    = mutable.ArrayBuffer.empty[Pending]
  private val runs     = mutable.LinkedHashSet.empty[QueryRun]
  private val workers  = mutable.LinkedHashMap.empty[String, WorkerState]
  private val ended    = mutable.LinkedHashSet.empty[String]
  private val querySeq = AtomicLong()
  // When the monitor last saw a live worker
  private var lastLiveMillis = 0L
  @volatile
  private var closed = false

  @volatile
  private var crashed = false

  @volatile
  private var timings: Option[QueryTimings] = None

  /** The task timings of the last query that read its result, with `taskTimings` */
  def lastQueryTimings: Option[QueryTimings] = timings

  private val monitor = Thread(() => monitorLoop(), "wvlet-cluster-monitor")
  monitor.setDaemon(true)
  monitor.start()

  def prepare(plan: RuntimePlan): ClusterPlan =
    val needed = inputWorkersOf(plan)
    val stages = StageCutter(cutOptions(needed)).cut(plan)
    val start  = System.nanoTime()
    val locals = LocalObjects.table()
    val bound  = mutable.Map.empty[Int, String]
    val bytes  = stages.stages.map(encode(_, locals, bound))
    stats.fragmentEncodeNanos.addAndGet(System.nanoTime() - start)
    stats.stagesPlanned.addAndGet(stages.stages.size)
    stats.processBound.addAndGet(bound.size)
    stats.mergedInputs.addAndGet(stages.stages.map(s => mergedInputs(s.plan)).sum)
    stats.bucketJoins.addAndGet(stages.stages.map(s => bucketJoins(s.plan)).sum)
    ClusterPlan(stages, bytes, locals, bound.toMap, inputWorkers = needed)

  private def mergedInputs(p: RuntimePlan): Int =
    p match
      case RuntimePlan.Scan(e: ExchangeInput, _, _, _) if e.mergeKey >= 0 =>
        1
      case _ =>
        p.children.map(mergedInputs).sum

  // Joins with a scan read by bucket in both inputs: a broadcast or partitioned join has an exchange
  private def bucketJoins(p: RuntimePlan): Int =
    def bucketed(p: RuntimePlan): Boolean = StageCutter.isBucketed(p) || p.children.exists(bucketed)
    val here                              =
      p match
        case j: RuntimePlan.Join if bucketed(j.left) && bucketed(j.right) =>
          1
        case _ =>
          0
    here + p.children.map(bucketJoins).sum

  private val lstoreTables = engine.optimizer.isEnabled(Optimization.DistributedLStoreTables)

  private val remoteFiles = engine.optimizer.isEnabled(Optimization.DistributedRemoteFiles)

  private val localVersions = engine.optimizer.isEnabled(Optimization.DistributedLocalVersions)

  // How workers re-open a source, or None for one that only this process reads
  private def describe(s: TableSource): Option[SourceDescriptor] =
    def ships(d: SourceDescriptor): Boolean =
      d match
        case b: SourceDescriptor.Bucketed =>
          ships(b.source)
        case _: SourceDescriptor.LStore | _: SourceDescriptor.EmptyLStore =>
          lstoreTables
        case _: SourceDescriptor.RemoteParquet =>
          remoteFiles
        case p: SourceDescriptor.Parquet =>
          p.versions.isDefined || !localVersions
        case j: SourceDescriptor.Json =>
          j.version.isDefined || !localVersions
        case c: SourceDescriptor.Csv =>
          c.version.isDefined || !localVersions
        case _ =>
          true
    s.descriptor.filter(ships)

  // A stage's fragment as bytes, referring to `locals` (noted in `bound`) when it can't leave
  private def encode(
      s: QueryStage,
      locals: LocalTable,
      bound: mutable.Map[Int, String],
      blooms: KeyBloom => Option[Long] = _ => None
  ) =
    try
      FragmentCodec.encode(s.plan, LocalObjects.none, blooms, describe)
    catch
      case e: WvletLangException if e.statusCode == StatusCode.NOT_IMPLEMENTED =>
        bound(s.id) = e.getMessage
        FragmentCodec.encode(s.plan, locals, blooms, describe)

  // Ids of Bloom filters that workers fetch, unique across queries, retries and coordinators
  // (workers cache them by query and id, and a resumed query keeps its id)
  private val bloomIds = AtomicLong(
    java.util.concurrent.ThreadLocalRandom.current().nextLong() & (Long.MaxValue >> 1)
  )

  /** Run a planned query and return its result, running it again after a retryable failure */
  def run(plan: ClusterPlan, cancel: ClusterCancel): SpooledResult = run(plan, None, cancel)

  def write(plan: ClusterPlan, write: ClusterWrite, cancel: ClusterCancel): Unit = runWrite(
    plan,
    None,
    write,
    cancel
  )

  // A durable write is published before its query ends, so that another coordinator can finish it
  private def runWrite(
      plan: ClusterPlan,
      resumeId: Option[String],
      write: ClusterWrite,
      cancel: ClusterCancel
  ): Unit =
    runWith(plan, resumeId, cancel, Some(write)) { run =>
      run.awaitFiles()
      if run.durable then
        write.commit.commit()
    }

  /** The plan of `query` in its journal, which [[resume]] runs. Fails if the query can't resume */
  def journaledPlan(query: String): ClusterPlan =
    require(options.exchangeStore.isDefined, "Only a durable query can resume")
    val journal = store.journal(query)
    if journal.isEnded then
      throw ClusterCoordinator.alreadyEnded(query)
    journal
      .recorded(ClusterCoordinator.PlanRecord)
      .map(b => ClusterWire.read(b)(ClusterWire.readPlan))
      .getOrElse(
        throw StatusCode
          .QUERY_EXECUTION_FAILURE
          .newException(s"Query ${query} has no journaled plan to resume")
      )
      .withDurability(ExchangeDurability.Durable)

  /** Resume `query` as below, and return its rows */
  def resume(query: String): IndexedSeq[Batch] =
    val r = resume(query, journaledPlan(query), ClusterCancel())
    try r.batches.toIndexedSeq
    finally r.close()

  /**
    * Resume `query`, which a coordinator that stopped ran under `durable` in the same exchange
    * store, with its [[journaledPlan]], and return its rows. Tasks that committed don't run again,
    * and re-planning decisions recorded in the journal hold. When it must run again, it runs as a
    * new query. A coordinator that still runs it can't end it any more
    */
  def resume(query: String, plan: ClusterPlan, cancel: ClusterCancel): SpooledResult =
    sweepAbandoned(query)
    run(plan, Some(query), cancel)

  /**
    * Go on with `query` as [[resume]] does, whose last stage writes its rows, and publish them.
    * `write` has the write id that the query started with, and its target hasn't taken the write
    */
  def resumeWrite(
      query: String,
      plan: ClusterPlan,
      write: ClusterWrite,
      cancel: ClusterCancel
  ): Unit =
    sweepAbandoned(query)
    try
      runWrite(plan, Some(query), write, cancel)
    catch
      case e: WriteFolderMissing =>
        throw StatusCode
          .QUERY_EXECUTION_FAILURE
          .newException(s"Write ${write.commit.writeId} can't go on: ${e.getMessage}", e)

  private def sweepAbandoned(query: String): Unit =
    stats.resumedQueries.incrementAndGet()
    try
      stats.sweptObjects.addAndGet(store.journal(query).sweep())
    catch
      // The purge deletes them too
      case e: StorageException =>
        warn(s"Failed to delete the abandoned outputs of query ${query}: ${e.getMessage}")

  /** Say that `query`, which waits to be resumed here, is still needed */
  def keep(query: String): Unit = store.journal(query).markAlive()

  /** End `query`, which a coordinator that stopped ran, and delete what it wrote */
  def discard(query: String): Unit =
    val journal = store.journal(query)
    // None: it ended, but its objects may be left
    if journal.claimEpoch().forall(journal.claimEnd) then
      deleteObjects(query)

  private def run(
      plan: ClusterPlan,
      resumeId: Option[String],
      cancel: ClusterCancel
  ): SpooledResult =
    runWith(plan, resumeId, cancel, None) { run =>
      val r = run.readResult()
      stats.resultRows.addAndGet(r.rowCount)
      r
    }

  // Runs a query until `finished` returns, again after a retryable failure
  private def runWith[A](
      plan: ClusterPlan,
      resumeId: Option[String],
      cancel: ClusterCancel,
      write: Option[ClusterWrite]
  )(finished: QueryRun => A): A =
    stats.queries.incrementAndGet()
    var attempt = 1
    var result  = Option.empty[A]
    val asked   = System.currentTimeMillis()
    lock.synchronized(asking += asked)
    // The runs before this one, whose tasks belong to the same query
    var failedIds = Seq.empty[String]
    // The workers whose failures the query goes on without
    var blamed = Map.empty[WorkerState, TaskFailure]
    try
      while result.isEmpty do
        if cancel.isCancelled then
          throw ClusterCancel.cancelled()
        val run = start(
          plan,
          if attempt == 1 then
            resumeId
          else
            None
          ,
          asked,
          blamed,
          write,
          cancel.progress
        )
        val number  = attempt
        val earlier = failedIds
        var isOver  = false
        var again   = false
        cancel.progress.follow(() => snapshot(run, number, earlier))
        cancel.onCancel(() => run.fail(ClusterCancel.cancelled(), retry = false))
        try
          result = Some(finished(run))
          // Those that did their part after all, as no other one was left, are not at fault
          blamed = run.avoid -- run.usedAvoided
        catch
          // The other coordinator deletes what this run reads, once it is done
          case _: RetryQuery if isReplaced(run) =>
            throw ClusterCoordinator.replaced(run.id)
          case e: RetryQuery if attempt < options.queryAttempts =>
            warn(s"Running query ${run.id} again: ${e.getMessage}")
            stats.queryRetries.incrementAndGet()
            if !write.forall(_.commit.rerun()) then
              throw StatusCode
                .QUERY_EXECUTION_FAILURE
                .newException(
                  s"Query ${run
                      .id} can't start over, as its write was being published: look at the target before running it again"
                )
            again = true
            failedIds :+= run.id
            blamed = run.avoid ++ run.blamed
            attempt += 1
          // The task's own error, which a run elsewhere might have avoided
          case e: RetryQuery if run.blamed.isDefined =>
            throw e.getCause
          case e: RetryQuery =>
            throw StatusCode
              .QUERY_EXECUTION_FAILURE
              .newException(s"The distributed query failed ${attempt} times: ${e.getMessage}", e)
        finally
          cancel.progress.end(snapshot(run, number, earlier).stopped)
          if run.durable && result.isEmpty && !again then
            write.foreach(w => giveUp(run, w.commit))
          isOver = finish(run)
          if !isOver then
            write.foreach(_.commit.leave())
        end try
        // Another coordinator may give the rows of a run that didn't end here
        if result.isEmpty && !isOver then
          throw (
            if isReplaced(run) then
              ClusterCoordinator.replaced(run.id)
            else
              StatusCode
                .QUERY_EXECUTION_FAILURE
                .newException(
                  s"Query ${run.id} can't start over, as it couldn't be ended in the exchange store"
                )
          )
      end while
      // It worked without these workers, so they were at fault
      blamed.foreach((w, cause) => lock.synchronized(strike(w, cause)))
      result.get
    finally
      lock.synchronized(asking -= asked)
    end try

  end runWith

  // Before the query ends, so that no other coordinator publishes the write
  private def giveUp(run: QueryRun, commit: WriteCommit): Unit =
    if !stays(run) then
      Uninterruptible {
        if run.missesFolder then
          commit.rerun()
        else
          commit.fail()
      }

  private def strike(w: WorkerState, cause: TaskFailure): Unit =
    w.strikes += System.currentTimeMillis() -> cause
    if isSuspended(w) then
      warn(s"Worker ${w.info.id} gets no tasks for a while: ${w.strikeSummary}")

  // When each query of `run` began, also while it is between two runs. With the lock
  private val asking = mutable.ArrayBuffer.empty[Long]

  // Recent attempts of all queries, in the order they started
  private val attempts = mutable.ArrayDeque.empty[Attempt]

  // With the lock
  private def remember(a: Attempt): Unit =
    attempts += a
    val old = System.currentTimeMillis() - ClusterCoordinator.AttemptsKeptMillis
    while attempts.size > ClusterCoordinator.AttemptsKept || attempts.head.endedBefore(old) do
      attempts.removeHead()

  /** The attempts of all queries that ran between two times, in the order they started */
  def taskSpans(fromMillis: Long, toMillis: Long): IndexedSeq[ClusterTaskSpan] = lock.synchronized {
    attempts.iterator.filter(_.overlaps(fromMillis, toMillis)).map(_.span).toIndexedSeq
  }

  private def snapshot(run: QueryRun, attempt: Int, earlier: Seq[String]): ClusterQuery = lock
    .synchronized {
      val q = ClusterQuery(
        run.id,
        attempt,
        running = true,
        runMillis = System.currentTimeMillis() - run.startedMillis,
        stages = run.stageSummaries,
        earlierIds = earlier
      )
      if run.isDone then
        q.stopped
      else
        q
    }

  /** The cluster's workers and task counts now, for a server whose queries run in mode `mode` */
  def status(mode: String): WorkerCluster = lock.synchronized {
    val running = mutable.Map.empty[String, Int].withDefaultValue(0)
    for
      run <- runs
      if !run.isDone
      row <- run.tasks
      ts  <- row
      if ts.isRunning
    do
      running(ts.current.worker.info.id) += 1
    WorkerCluster(
      mode,
      runningQueries = runs.count(!_.isDone),
      queuedTasks = queue.count(!_.run.isDone),
      runningTasks = running.values.sum,
      workers = workers
        .values
        .toSeq
        .sortBy(_.info.id)
        .map { w =>
          WorkerInfoSummary(
            id = w.info.id,
            live = !w.gone,
            version = w.registration.build,
            slots = w.slots,
            threads = w.registration.threads,
            runningTasks =
              if w.gone then
                0
              else
                running(w.info.id)
            ,
            registeredAt = Instant.ofEpochMilli(w.registeredMillis),
            lastHeartbeatAt = Instant.ofEpochMilli(w.lastHeartbeat),
            heapUsedBytes = w.load.heapUsedBytes,
            heapMaxBytes = w.load.heapMaxBytes,
            exchangeMemoryBytes = w.load.exchangeBytes,
            spilledBytes = w.load.spilledBytes,
            status = statusOf(w),
            statusReason = Option.when(isSuspended(w))(w.strikeSummary)
          )
        }
    )
  }

  /** Stop as if the process died: running queries keep their exchange objects (tests) */
  def crash(): Unit =
    crashed = true
    close()

  /**
    * Stop. The running queries fail here, but a durable one in a store that outlives this process
    * keeps its objects, so that a restarted server can resume it
    */
  def close(): Unit =
    closed = true
    lock.synchronized {
      runs.foreach(
        _.fail(StatusCode.QUERY_CANCELLED.newException("The cluster closed"), retry = false)
      )
      lock.notifyAll()
    }
    monitor.interrupt()
    cleaner.foreach(_.close())

  /** Workers that take new tasks */
  def liveWorkers: Int = lock.synchronized(liveStates.size)

  /** Whether a worker that takes new tasks last said it is short of memory */
  def isShortOfMemory: Boolean = lock.synchronized(liveStates.exists(_.shortSince != 0L))

  /** How long until a worker takes tasks, if none does and one can be started */
  def startMillis: Long = lock.synchronized {
    if liveStates.isEmpty then
      growing.fold(0L)(_.startMillis)
    else
      0L
  }

  /** The engine threads of the workers that take new tasks */
  def liveThreads: Int = lock.synchronized(liveStates.map(_.registration.threads).sum)

  /** The engine threads of the workers that take new tasks, and of those that can be started */
  def reachableThreads: Int = lock.synchronized {
    liveThreads + growing.fold(0)(s =>
      (
        s.maxWorkers - liveStates.size
      ).max(0) * s.threads
    )
  }

  /**
    * The task slots that running queries can fill now, up to those of the workers that their input
    * needs. A query is cut for all live workers, so its tasks alone would keep every worker wanted
    */
  def wantedSlots: Int = lock.synchronized {
    val queued = queue.groupMapReduce(_.run)(_ => 1)(_ + _)
    runs
      .iterator
      .filter(r => !r.isDone && r.needsWorkers)
      .map { r =>
        // A resumed query's input isn't known. The tasks of all its stages are queued at once
        val most = r
          .inputWorkers
          .flatMap(n => supply.map(n * _.slots))
          .getOrElse(r.tasks.iterator.map(_.length).max)
        (
          r.runningTasks + queued.getOrElse(r, 0)
        ).min(most).max(1)
      }
      .sum
  }

  /** Each known worker's status and slots, by id */
  def members: Map[String, (ClusterWorkerStatus, Int)] = lock.synchronized(
    workers.valuesIterator.map(w => w.info.id -> (w.status, w.slots)).toMap
  )

  /**
    * Have up to `n` of the workers `ids` leave as if they drained, without a deadline: those that
    * hold the least first. Each gets no new task, and is released once no query needs it. Returns
    * their ids
    */
  def retire(ids: Set[String], n: Int): Seq[String] = lock.synchronized {
    val chosen = present
      .filter(w => ids.contains(w.info.id))
      .sortBy(w =>
        (holdsNeeded(w), runs.iterator.map(_.runningTasksOn(w)).sum, -w.registeredMillis)
      )
      .take(n)
    chosen.foreach { w =>
      w.drainingSince = System.currentTimeMillis()
      w.isRetired = true
    }
    chosen.map(_.info.id)
  }

  /** Keep up to `n` of the workers that [[retire]] chose and that haven't left yet */
  def recall(n: Int): Seq[String] = lock.synchronized {
    val kept = workers.valuesIterator.filter(w => w.isRetired && !w.gone).take(n).toSeq
    kept.foreach { w =>
      w.drainingSince = 0L
      w.isRetired = false
    }
    if kept.nonEmpty then
      lock.notifyAll()
    kept.map(_.info.id)
  }

  // The workers that take new tasks. Called with the lock held
  private def liveStates: Iterator[WorkerState] =
    val (struck, healthy) = present.partition(_.isStruck)
    // Work goes on even if every worker looks bad
    if healthy.nonEmpty then
      healthy.iterator
    else
      struck.iterator

  private def present: Seq[WorkerState] =
    workers.valuesIterator.filter(w => !w.gone && !w.draining).toSeq

  private def isSuspended(w: WorkerState): Boolean =
    !w.gone && !w.draining && w.isStruck && present.exists(!_.isStruck)

  private def statusOf(w: WorkerState): ClusterWorkerStatus =
    if isSuspended(w) then
      ClusterWorkerStatus.SUSPENDED
    else
      w.status

  // CoordinatorApi

  def register(r: WorkerRegistration): Option[ObjectDatabase] =
    r.checkBuild()
    val location = options.exchangeStore.flatMap(_.location)
    if location == r.exchange then
      join(r)
    location

  private def join(r: WorkerRegistration): Unit = lock.synchronized {
    // A process restarted under the same id or address: the earlier one's attempts are gone
    workers
      .values
      .toSeq
      .filter(w => !w.gone && (w.info.id == r.worker.id || w.info.address == r.worker.address))
      .foreach { w =>
        if holdsNeeded(w) then
          workerLost(w)
        else
          w.lost = true
      }
    workers(r.worker.id) = WorkerState(r)
    lock.notifyAll()
  }

  def heartbeat(worker: String, load: WorkerLoad, draining: Boolean): HeartbeatReply = lock
    .synchronized {
      // Ended queries, and failed ones whose tasks may still run
      val stop = ended.toSet ++ runs.filter(_.isDone).map(_.id)
      workers.get(worker) match
        // One that isn't draining took the id of the worker that left, and registers again
        case Some(w) if w.left && (draining || w.isRetired) =>
          // The answer that released it got lost
          HeartbeatReply(stop, released = true)
        case Some(w) if !w.gone =>
          w.contacted()
          w.load = load
          w.loadMillis = w.lastHeartbeat
          if !load.isShortOfMemory then
            w.shortSince = 0L
          else if w.shortSince == 0L then
            w.shortSince = w.loadMillis
          limitMemory()
          if draining && !w.draining then
            w.drainingSince = w.lastHeartbeat
            info(s"Worker ${w.info.id} is draining")
          if draining then
            // It was told to stop, so nobody can keep it
            w.isRetired = false
          // Readers of ended or failed queries' attempts are dropped with them
          val readers = w.readerUpdates.toMap.filter((a, _) => !stop.contains(a.query))
          w.readerUpdates.clear()
          // Without another worker, it stays for the queries it may still run, which may start over
          val awaited  = liveStates.isEmpty && asking.exists(_ <= w.drainingSince)
          val released = w.draining && !awaited && !holdsNeeded(w)
          if released then
            workerLeft(w)
          HeartbeatReply(stop, readers = readers, released = released)
        case _ =>
          // A lost worker's attempts were given to others: it registers again before leasing
          HeartbeatReply(stop, known = false)
      end match
    }

  /**
    * The queued tasks worker `w` may run. A draining one takes no new task, unless no other worker
    * takes tasks: then it finishes the queries that started before it drained
    */
  private def mayRun(w: WorkerState): Pending => Boolean =
    val live = liveStates.toSeq
    if live.isEmpty then
      p => w.draining && p.run.mayRunOn(w)
    else if live.exists(_ eq w) then
      val alone = live.sizeIs == 1
      p =>
        alone || !p.run.avoid.contains(w) ||
          live.forall(p.run.avoid.contains) && !p.run.tasks(p.stage)(p.task).failedOn.contains(w)
    else
      _ => false

  // Whether a query still needs an attempt on `w`
  private def holdsNeeded(w: WorkerState): Boolean = runs.exists(r => !r.isDone && r.needs(w))

  def lease(
      worker: String,
      leafOnly: Boolean,
      waitMillis: Long,
      call: LeaseCall
  ): Option[TaskLease] = lock.synchronized {
    def answered = workers.get(worker).filter(!_.gone).flatMap(_.answerTo(call))
    def state    = workers.get(worker).filter(!_.gone)
    def pick(w: WorkerState): Pending => Boolean =
      val may = mayRun(w)
      p =>
        (
          !leafOnly || isLeaf(p)
        ) && may(p)
    state.foreach(_.contacted())
    def leasable = !closed && queue.nonEmpty && state.exists(w => queue.exists(pick(w)))
    if waitMillis > 0 && answered.isEmpty && !leasable then
      lock.wait(waitMillis)
    val w       = state
    val earlier = answered
    val i       =
      if closed || earlier.isDefined then
        -1
      else
        w.fold(-1)(s => next(pick(s)))
    if earlier.isDefined then
      earlier.flatten
    else if i < 0 then
      w.foreach(_.answer(call, None))
      None
    else
      val p = queue.remove(i)
      val l = p.run.newAttempt(p.stage, p.task, w.get)
      p.run.lastLease = stats.tasks.incrementAndGet()
      p.run.awaits.foreach(_.workerAwaited(System.currentTimeMillis() - p.run.startedMillis))
      p.run.awaits = None
      w.get.answer(call, Some(l))
      lock.notifyAll()
      Some(l)
  }

  // The first queued task to pick, of the run with the fewest tasks running, and of those the one
  // that got a slot the longest ago. A lost worker's task goes first, as its consumers hold slots
  private def firstOfFairRun(pick: Pending => Boolean): Int =
    val first = queue.indexWhere(pick)
    if !fairLeases || first < 0 || queue(first).retry || runs.sizeIs < 2 then
      first
    else
      val firsts = mutable.LinkedHashMap.empty[QueryRun, Int]
      var i      = first
      while i < queue.size do
        val p = queue(i)
        if !firsts.contains(p.run) && pick(p) then
          firsts(p.run) = i
        i += 1
      firsts.minBy((r, i) => (r.runningTasks, r.lastLease, i))._2

  /**
    * The queued task to lease next: the first of the query whose turn it is (see
    * `distributed_fair_leases`), or with `distributed_stage_order_leases` the first of the lowest
    * stage of that query's run, as producers are numbered before their consumers. With
    * `distributed_build_first_leases`, the run's probes held for a join filter and their builds go
    * before its other stages, those of the largest probe first, once no stage they read has a
    * queued task. A lost worker's task queued again goes first either way
    */
  private def next(pick: Pending => Boolean): Int =
    val first = firstOfFairRun(pick)
    if !stageOrderLeases || first < 0 || queue(first).retry then
      first
    else
      val run    = queue(first).run
      val ranks  = mutable.Map.empty[Int, Double]
      val queued =
        if buildFirstLeases then
          queue.iterator.filter(_.run eq run).map(_.stage).toSet
        else
          Set.empty[Int]
      def rank(stage: Int): Double =
        if buildFirstLeases then
          ranks.getOrElseUpdate(
            stage,
            if run.stages.stages(stage).inputs.exists(i => queued(i.stage)) then
              0.0
            else
              run.leaseRank(stage)
          )
        else
          0.0
      var best     = first
      var bestRank = rank(queue(first).stage)
      var i        = first + 1
      while i < queue.size do
        val p = queue(i)
        if (
            p.run eq run
          ) && pick(p)
        then
          val r = rank(p.stage)
          if r > bestRank || r == bestRank && p.stage < queue(best).stage then
            best = i
            bestRank = r
        i += 1
      best
    end if

  end next

  def locate(task: ProducerTask, avoid: Int, waitMillis: Long): ProducerLocation = lock
    .synchronized {
      runs.find(_.id == task.query) match
        case None =>
          ProducerLocation.Stopped(s"Query ${task.query} ended", retry = false)
        case Some(run) =>
          def current: ProducerLocation = run.location(task, avoid)
          var loc                       = current
          if loc == ProducerLocation.Wait && waitMillis > 0 then
            lock.wait(waitMillis)
            loc = current
          loc
    }

  def complete(
      worker: String,
      attempt: AttemptId,
      bucketStats: IndexedSeq[BucketStats],
      keys: Map[Int, KeyStats],
      files: Seq[WrittenFile],
      used: ResourceUsage
  ): Unit =
    // Under `durable` the worker committed in the store, and its marker names the winner, maybe
    // another attempt. Read outside the lock, as the store is remote
    val (durable, open, writes) = lock.synchronized {
      val run  = runs.find(_.id == attempt.query).filter(_.durable)
      val open = run.exists(_.tasks(attempt.stage)(attempt.task).committed < 0)
      (run.isDefined, open, open && run.exists(_.writesFiles(attempt.stage)))
    }
    def stored: Option[(Int, IndexedSeq[BucketStats], Map[Int, KeyStats])] =
      if !durable then
        None
      else
        store.markers.committed(attempt.producer) match
          case Some(CommitRecord.Committed(w)) if w == attempt.attempt =>
            Some((w, bucketStats, keys))
          case Some(CommitRecord.Committed(w)) =>
            val index      = ObjectStoreSpool.readIndex(store.io, store.root, attempt.producer, w)
            val winnerKeys =
              if open && keys.nonEmpty then
                keysOf(attempt.producer, w)
              else
                Map.empty
            Some((w, index.stats, winnerKeys))
          case _ =>
            None
    val (winner, written) =
      try
        val w = stored
        (w, w.filter(_ => writes).map((n, _, _) => filesOf(attempt.producer, n)))
      catch
        case NonFatal(e) =>
          // The task runs again, and finds the marker if this attempt committed
          lock.synchronized {
            workers.get(worker).filter(!_.gone).foreach(_.contacted())
            runs
              .find(_.id == attempt.query)
              .filter(!_.isDone)
              .foreach { run =>
                run
                  .tasks(attempt.stage)(attempt.task)
                  .attemptOf(attempt.attempt)
                  .foreach(_.reports(used))
                run.taskFailed(attempt, e, TaskFailure.LostInput, None, elsewhere = false)
              }
            lock.notifyAll()
          }
          return
    lock.synchronized {
      workers.get(worker).filter(!_.gone).foreach(_.contacted())
      runs
        .find(_.id == attempt.query)
        .foreach { run =>
          val ts = run.tasks(attempt.stage)(attempt.task)
          // Whether or not its output is used
          ts.attemptOf(attempt.attempt).foreach(_.reports(used))
          ts.attemptOf(attempt.attempt)
            .foreach { a =>
              // The first commit wins; a later attempt's output is abandoned
              if !a.lost && ts.committed < 0 && !run.durable &&
                run.takes(attempt.stage, attempt.task, a, files)
              then
                run.commit(ts, a.number, a.worker, bucketStats, keys)
            }
          winner.foreach { (w, st, k) =>
            if ts.committed < 0 && written.forall(run.takesStored(attempt.task, _)) then
              val on =
                if w == attempt.attempt then
                  workers.get(worker).orNull
                else
                  null
              run.commit(ts, w, on, st, k)
          }
          // It ended even if another attempt's output is used
          ts.attemptOf(attempt.attempt)
            .foreach { a =>
              a.end(
                if ts.committed == a.number then
                  ClusterTaskStatus.FINISHED
                else
                  ClusterTaskStatus.STOPPED
              )
            }
          if !run.isDone then
            try
              run.advance()
            catch
              // The task is committed and won't report again, so nobody else would go on
              case NonFatal(e) =>
                run.fail(e, retry = run.durable)
        }
      lock.notifyAll()
    }

  end complete

  def fail(worker: String, attempt: AttemptId, error: Throwable, cause: TaskFailure): Unit = lock
    .synchronized {
      val on = workers.get(worker).filter(!_.gone)
      on.foreach(_.contacted())
      runs
        .find(_.id == attempt.query)
        .filter(!_.isDone)
        .foreach { run =>
          val elsewhere = cause.fault.isDefined && liveStates.exists(w => !on.contains(w))
          if elsewhere then
            warn(s"Task ${attempt} failed on worker ${worker}, which ${cause.fault.get}: ${error}")
          if cause == TaskFailure.NoWriteFolder then
            run.fail(
              WriteFolderMissing(s"worker ${worker} doesn't see the target's folder"),
              retry = false
            )
          else
            val failure =
              if cause == TaskFailure.NoTableFolder then
                // As the worker raised it, which HTTP doesn't tell
                TableFolderMissing(error.getMessage)
              else
                error
            run.taskFailed(attempt, failure, cause, on, elsewhere)
        }
      lock.notifyAll()
    }

  def bloom(query: String, id: Long): Array[Byte] = lock
    .synchronized(runs.find(_.id == query))
    .flatMap(r => Option(r.sharedBlooms.get(id)))
    .getOrElse(Array.emptyByteArray)

  // The coordinator

  // The exchange store of a durable cluster
  private def store: ExchangeStore = options.exchangeStore.get

  // The join keys that a committed attempt reported, or was about to
  private def keysOf(task: ProducerTask, attempt: Int): Map[Int, KeyStats] =
    store.keys(task, attempt).fold(Map.empty)(ClusterWire.read(_)(ClusterWire.readKeyColumns))

  // The files of a write's committed attempt
  private def filesOf(task: ProducerTask, attempt: Int): TaskFiles = store
    .files(task, attempt)
    .map(ClusterWire.read(_)(ClusterWire.readTaskFiles))
    .getOrElse(
      throw StatusCode.UNEXPECTED_STATE.newException(s"The files of task ${task} aren't recorded")
    )

  private def start(
      plan: ClusterPlan,
      resumeId: Option[String],
      asked: Long,
      avoid: Map[WorkerState, TaskFailure],
      write: Option[ClusterWrite],
      progress: ClusterProgress
  ): QueryRun =
    val id  = resumeId.getOrElse(s"${idPrefix}${querySeq.incrementAndGet()}")
    val run = QueryRun(id, plan, resumed = resumeId.isDefined, asked, avoid, write, progress.used)
    if run.resumed then
      // The coordinator that stopped knew what its tasks used
      progress.used.add(ResourceUsage.unknown)
    try
      launch(run, progress)
    catch
      case e: Exception =>
        write
          .filter(_ => run.durable)
          .foreach { w =>
            giveUp(run, w.commit)
            if !endsHere(run) then
              w.commit.leave()
          }
        forget(run)
        throw e
    run

  end start

  private def launch(run: QueryRun, progress: ClusterProgress): Unit =
    run.recordWrite()
    run.prefetch()
    if run.durable && !run.resumed then
      ClusterCoordinator
        .journaled(run.initial)
        .foreach { b =>
          store.journal(run.id).record(ClusterCoordinator.PlanRecord, b)
          run.isKept = progress.startedDurable(run.id)
        }
    lock.synchronized {
      if closed then
        throw StatusCode.QUERY_CANCELLED.newException("The cluster is closed")
      runs += run
      if liveStates.isEmpty then
        run.awaits = Some(progress)
      timings = None
      run.init()
      lock.notifyAll()
    }

  end launch

  // Whether nobody else can go on with the run
  private def finish(run: QueryRun): Boolean =
    forget(run)
    endsHere(run)

  // The run gets no more workers, and they drop what they hold of it
  private def forget(run: QueryRun): Unit = lock.synchronized {
    if options.taskTimings && run.resultWasRead then
      timings = Some(run.timings(liveStates.map(_.slots).sum))
    if !run.isDone then
      run.fail(StatusCode.QUERY_CANCELLED.newException(s"Query ${run.id} ended"), retry = false)
    run.tasks.foreach(_.foreach(ts => Option(ts.current).foreach(_.end(ClusterTaskStatus.STOPPED))))
    runs -= run
    workers.values.foreach(_.forgetLeases(run.id))
    queue.filterInPlace(_.run ne run)
    ended += run.id
    while ended.size > ClusterCoordinator.EndedQueriesKept do
      ended -= ended.head
    lock.notifyAll()
  }

  private def endsHere(run: QueryRun): Boolean = run
    .ending
    .forall(e => !stays(run) && end(run.id, e))

  // Whether a server goes on with the run after a restart, so that it stays as it is
  private def stays(run: QueryRun): Boolean = crashed || (closed && cleaner.isDefined && run.isKept)

  // End a durable query and delete its objects. False if another coordinator took it over, or if
  // the store can't tell now
  private def end(query: String, ending: QueryEnding): Boolean =
    // The query's thread may be interrupted at any time, which would fail the requests
    Uninterruptible {
      try
        val ended = ending.end()
        if ended then
          deleteObjects(query)
        ended
      catch
        case e: Exception =>
          warn(s"Failed to end query ${query} in the exchange store: ${e}")
          if cleaner.isDefined then
            unended.add(query -> ending)
          false
    }

  // Queries to end once the exchange store answers again
  private val unended = java.util.concurrent.ConcurrentLinkedQueue[(String, QueryEnding)]()

  private def endLate(): Unit =
    (
      0 until unended.size
    ).foreach(_ => Option(unended.poll()).foreach(end(_, _)))

  // Of a durable query that ended
  private def deleteObjects(query: String): Unit =
    cleaner match
      case Some(c) =>
        c.queryEnded(query)
      case None =>
        val journal = store.journal(query)
        journal.purge()
        journal.deleteEpochs()

  private def isReplaced(run: QueryRun): Boolean =
    try
      run.ending.exists(_.isReplaced)
    catch
      case e: StorageException =>
        warn(s"Can't tell whether another server took over query ${run.id}: ${e.getMessage}")
        false

  // Stops the queries that another coordinator took over, as it runs their tasks too
  private def stopReplaced(): Unit =
    val durable = lock.synchronized(runs.filter(r => r.durable && !r.isDone).toSeq)
    durable.filter(isReplaced).foreach(r => r.fail(ClusterCoordinator.replaced(r.id), false))

  // Only for a store shared with other processes, which may be far away and hold leftovers
  private val cleaner: Option[ExchangeCleaner] = options
    .exchangeStore
    .filter(_.location.isDefined)
    .map(s =>
      ExchangeCleaner(
        s,
        () => lock.synchronized(runs.iterator.filter(_.durable).map(_.id).toSet),
        check =
          () =>
            endLate()
            stopReplaced()
      )
    )

  cleaner.foreach(_.start())

  /** A failure after which the query runs again */
  private class RetryQuery(msg: String, cause: Throwable = null) extends Exception(msg, cause)

  // `retry`: a lost worker's task, queued first and leased before stage order applies
  private case class Pending(run: QueryRun, stage: Int, task: Int, retry: Boolean = false)

  // A queued task that reads no exchange, so it never waits for another task
  private def isLeaf(p: Pending): Boolean = p.run.stages.stages(p.stage).inputs.isEmpty

  private final class WorkerState(val registration: WorkerRegistration):
    def info: WorkerInfo = registration.worker
    def slots: Int       = registration.slots

    val registeredMillis = System.currentTimeMillis()

    @volatile
    var lastHeartbeat = System.currentTimeMillis()

    // The lease runs from here: the last call, moved forward by pauses of the coordinator
    @volatile
    var heardMillis = lastHeartbeat

    // What answered at its address since its last call
    @volatile
    var probe = Option.empty[WorkerProbe]

    @volatile
    var probing = false

    var probedMillis = 0L

    /** It called the coordinator. With the lock */
    def contacted(): Unit =
      lastHeartbeat = System.currentTimeMillis()
      heardMillis = lastHeartbeat
      probe = None

    // When queries that failed here worked without this worker, and why they failed
    val strikes = mutable.ArrayBuffer.empty[(Long, TaskFailure)]

    /** Whether enough of its strikes are recent to give its tasks to others */
    def isStruck: Boolean =
      strikes.nonEmpty && {
        val old = System.currentTimeMillis() - ClusterCoordinator.StrikeKeptMillis
        strikes.filterInPlace((at, _) => at > old)
        strikes.size >= ClusterCoordinator.Strikes
      }

    def strikeSummary: String =
      s"${strikes.size} queries failed here in ${ClusterCoordinator.StrikeKeptMillis /
          60_000} minutes and worked on other workers. The last time, it ${strikes
          .lastOption
          .flatMap(_._2.fault)
          .getOrElse("failed")}"

    var load = WorkerLoad()

    // When its last heartbeat reported `load`
    var loadMillis = 0L

    // When its heartbeats began to say it is short of memory (0: the last one didn't)
    var shortSince = 0L

    var lost = false

    // It drained, and no query needed it anymore
    var left = false

    // When it said it is about to leave (0: it didn't)
    var drainingSince = 0L

    def draining: Boolean = drainingSince != 0L

    // Whether the coordinator chose it to leave: it doesn't know until it is released
    var isRetired = false

    /** It runs no task and serves no page */
    def gone: Boolean = lost || left

    def status: ClusterWorkerStatus =
      if left then
        ClusterWorkerStatus.LEFT
      else if lost then
        ClusterWorkerStatus.LOST
      else if draining then
        ClusterWorkerStatus.DRAINING
      else
        ClusterWorkerStatus.ACTIVE

    // The last lease call of each of its callers, and the answer
    private val leaseCalls = mutable.HashMap.empty[Long, (Long, Option[TaskLease])]

    /**
      * The answer that `call` already got, or no task if its caller has made a later one since.
      * None for a new call
      */
    def answerTo(call: LeaseCall): Option[Option[TaskLease]] = leaseCalls
      .get(call.caller)
      .filter((number, _) => call.number <= number)
      .map((number, lease) => lease.filter(_ => call.number == number))

    def answer(call: LeaseCall, lease: Option[TaskLease]): Unit =
      leaseCalls(call.caller) = (call.number, lease)

    def forgetLeases(query: String): Unit = leaseCalls.mapValuesInPlace { case (_, (n, l)) =>
      (n, l.filter(_.attempt.query != query))
    }

    // Readers decided after this worker leased their attempts, sent with the next heartbeat
    val readerUpdates = mutable.LinkedHashMap.empty[AttemptId, IndexedSeq[Set[String]]]

  end WorkerState

  /** One attempt of a task, on a worker */
  private final class Attempt(
      val number: Int,
      val worker: WorkerState,
      query: String,
      stage: Int,
      task: Int,
      used: QueryResources
  ):
    var lost = false

    private var hasReported = false

    /** Count what it used, unknown if it ended without telling. Only the first report counts */
    def reports(u: ResourceUsage): Unit =
      if !hasReported then
        hasReported = true
        used.add(u)

    // Its number in the query's write, if it writes files
    var writes = Option.empty[Int]

    private val startedMillis = System.currentTimeMillis()
    // 0 while it runs
    private var endedMillis = 0L
    private var status      = ClusterTaskStatus.RUNNING

    /** It ended now, unless it did before. With the lock */
    def end(s: ClusterTaskStatus): Unit =
      if endedMillis == 0L then
        endedMillis = math.max(System.currentTimeMillis(), startedMillis)
        status = s
        reports(ResourceUsage.unknown)

    def endedBefore(millis: Long): Boolean = endedMillis != 0L && endedMillis < millis

    def overlaps(from: Long, to: Long): Boolean = startedMillis <= to && !endedBefore(from)

    def span: ClusterTaskSpan = ClusterTaskSpan(
      worker.info.id,
      query,
      stage,
      task,
      number,
      status,
      lost,
      startedMillis,
      Option.when(endedMillis != 0L)(endedMillis)
    )

  end Attempt

  private final class TaskState:
    var attempts = 0
    // The attempt consumers read: the latest one
    var current: Attempt = null
    // The committed attempt (-1: none), and its statistics per bucket. Under `none` the marker
    // lives here, in the coordinator's memory; it is cleared when the committed attempt's pages
    // are lost with its worker
    var committed                      = -1
    var stats: IndexedSeq[BucketStats] = IndexedSeq.empty
    // The committed attempt's join keys, when it was asked for them (a join filter's build)
    var keys: Map[Int, KeyStats] = Map.empty
    // The key columns whose Bloom filter this task ORed into its build's (`blooms`)
    var bloomed: Set[Int] = Set.empty
    // The worker holding the committed attempt's pages in memory (null: none, read the store)
    var committedOn: WorkerState = null
    // When the current attempt was leased and the task committed, and the streams it reads
    var leasedNanos    = 0L
    var committedNanos = 0L
    var reads          = Map.empty[Int, IndexedSeq[(Int, Int)]]
    // The worker an attempt failed on through what may be that worker's fault
    var failedOn = Option.empty[WorkerState]
    // The bytes of `reads` once the task committed (-1: not summed yet)
    var inputBytes = -1L

    def isRunning: Boolean = committed < 0 && current != null && !current.lost

    def attemptOf(n: Int): Option[Attempt] = Option(current).filter(_.number == n)

  private final class QueryRun(
      val id: String,
      val initial: ClusterPlan,
      val resumed: Boolean,
      askedMillis: Long,
      startsWithout: Map[WorkerState, TaskFailure],
      write: Option[ClusterWrite],
      val used: QueryResources
  ):
    // The worker whose failure ended this run, if that may be the worker's fault
    var blamed = Option.empty[(WorkerState, TaskFailure)]

    /** The workers that get no task of this run while others do, and why tasks failed there */
    @volatile
    var avoid: Map[WorkerState, TaskFailure] = startsWithout

    /** Those of `avoid` that got a task after all */
    @volatile
    var usedAvoided = Set.empty[WorkerState]

    // Whom to tell how long it waited for a worker, until its first task starts. With the lock
    var awaits = Option.empty[ClusterProgress]

    // The number of its latest lease among all queries' (0: none yet)
    var lastLease = 0L

    def runningTasks: Int = tasks.iterator.map(_.count(_.isRunning)).sum

    def runningTasksOn(w: WorkerState): Int =
      tasks.iterator.map(_.count(t => t.isRunning && (t.current.worker eq w))).sum

    // When a draining worker that may run this query was last there
    var drainingMillis = 0L

    /** Whether draining worker `w` still runs this query: its first run began before the drain */
    def mayRunOn(w: WorkerState): Boolean = askedMillis <= w.drainingSince

    // The Bloom filters this query's fragments name by id, as KeyBloom.write wrote them
    val sharedBlooms = java.util.concurrent.ConcurrentHashMap[Long, Array[Byte]]()

    // A filter of at least SharedBloomWords words, registered for workers to fetch once each
    private def shareBloom(b: KeyBloom): Option[Long] =
      Option.when(workerSharedBlooms && b.words.length >= ClusterCoordinator.SharedBloomWords) {
        val id = bloomIds.incrementAndGet()
        sharedBlooms.put(id, ClusterWire.write(b.write(_)))
        id
      }

    // The plan as re-planned so far: stages not yet queued may change at a barrier
    var plan: ClusterPlan = initial

    /** The workers its input keeps busy, if known */
    def inputWorkers: Option[Int] = initial.inputWorkers

    // This query's durability: the plan's, or the cluster's
    val durability: ExchangeDurability = initial.durability.getOrElse(options.durability)
    val durable: Boolean               = durability == ExchangeDurability.Durable
    if durability == ExchangeDurability.Local then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException("A cluster runs exchanges at durability none or durable")

    if durable && options.exchangeStore.isEmpty then
      throw StatusCode.INVALID_ARGUMENT.newException("A durable query needs an exchange store")

    // Whether nothing reads a stage before all of it committed
    private val byStage: Boolean = options.stageByStage && durable

    private val journal: Option[QueryJournal] = Option.when(durable)(store.journal(id))
    // This run's epoch: its attempt numbers differ from any an earlier coordinator gave
    private val epoch: Int =
      journal.fold(0)(_.claimEpoch(resumed).getOrElse(throw ClusterCoordinator.alreadyEnded(id)))

    /** Of a durable run */
    val ending: Option[QueryEnding] = journal.map(QueryEnding(_, epoch))

    /** Whether a server that restarts goes on with this run */
    @volatile
    var isKept: Boolean = resumed

    val startedMillis: Long            = System.currentTimeMillis()
    def stages: StagePlan              = plan.stages
    val tasks: Array[Array[TaskState]] =
      stages.stages.map(s => Array.fill(s.tasks)(TaskState())).toArray

    // Re-planning state, guarded by the lock: the build stages of broadcast candidates, stages
    // waiting to map their buckets from statistics, the bucket assignments made, and the stages
    // whose tasks are queued
    private val pendingBroadcast = mutable.LinkedHashSet.empty[Int]
    // Whether each stage that could merge into its consumer does (distributed_copartitioned_joins)
    private val mergeDecisions = mutable.Map.empty[Int, Boolean]
    private val unmapped       = mutable.LinkedHashSet.empty[Int]
    private val assignments    = mutable.Map.empty[Int, BucketAssignment]
    private val queued         = mutable.Set.empty[Int]
    // Probe stages waiting for their build's keys, and the builds' key columns
    private val pendingFilters = mutable.LinkedHashMap.empty[Int, IndexedSeq[StageJoinFilter]]

    // The estimated rows of each probe stage held for a join filter, as planned
    private val filteredProbeRows = mutable.Map.empty[Int, Double]
    private val keyColumns        = mutable.Map.empty[Int, IndexedSeq[Int]]
    // The words of the Bloom filter each build stage's tasks report its keys in
    private val bloomWords  = mutable.Map.empty[Int, Int]
    private val provisional = mutable.Set.empty[Int]

    // Each build stage's and key column's Bloom filter, ORed from its tasks' as they commit, so
    // that one copy is held instead of one per task
    private val blooms = mutable.Map.empty[(Int, Int), KeyBloom]

    // Tasks' filters not ORed into `blooms` yet: a build that is broadcast never needs them
    private val packedBlooms = mutable.Map.empty[(Int, Int), mutable.ArrayBuffer[PackedBloom]]

    private def addPacked(key: (Int, Int), p: PackedBloom): Unit =
      val waiting = packedBlooms.getOrElseUpdate(key, mutable.ArrayBuffer.empty)
      waiting += p
      if !sparseBlooms || waiting.iterator.map(_.bytes.length.toLong).sum > p.words * 8L then
        mergePacked(key)

    // The filter of a build stage's key column, with every task's keys so far
    private def mergePacked(key: (Int, Int)): Option[KeyBloom] =
      packedBlooms
        .remove(key)
        .foreach { ps =>
          val acc = blooms.getOrElseUpdate(key, KeyBloom.empty(ps.head.words))
          ps.foreach(_.addTo(acc))
        }
      blooms.get(key)

    @volatile
    private var failure: Throwable = null

    @volatile
    private var retry = false

    @volatile
    private var resultRead = false

    def isDone: Boolean = failure != null || resultRead

    def resultWasRead: Boolean = resultRead

    /** Whether the result still depends on a worker, instead of only on pages in the store */
    def needsWorkers: Boolean =
      !(
        (
          durable || write.isDefined
        ) && queued(stages.root.id) && committed(stages.root.id)
      )

    /** Whether task `ts` of `stage` wrote its files: nothing of it is on its worker anymore */
    def wrote(stage: Int, ts: TaskState): Boolean =
      write.isDefined && stage == stages.root.id && ts.committed >= 0

    /** Whether attempt `a` may commit its task: a write's attempt, with its `files` */
    def takes(stage: Int, task: Int, a: Attempt, files: Seq[WrittenFile]): Boolean =
      write match
        case Some(w) if stage == stages.root.id =>
          a.writes.exists(w.commit.complete(task, _, files))
        case _ =>
          true

    /** Whether the tasks of `stage` write files to the target, instead of pages */
    def writesFiles(stage: Int): Boolean = write.isDefined && stage == stages.root.id

    /** Take the files of the committed attempt of the write's `task`. With the lock */
    def takesStored(task: Int, f: TaskFiles): Boolean = write.forall { w =>
      w.commit.plan(stages.root.tasks)
      w.commit.complete(task, f.attemptOf(w.commit.writeId), f.files)
    }

    /** Whether it failed as a worker doesn't see the target's folder. The query's caller writes */
    def missesFolder: Boolean = !resumed && failure.isInstanceOf[WriteFolderMissing]

    /**
      * Make a durable write one that another coordinator can finish, or go on with it as it was
      * recorded. Without the lock
      */
    def recordWrite(): Unit =
      for
        w <- write
        j <- journal
      do
        val sink   = FragmentCodec.encodeSink(w.sink)
        val record = s"${ClusterCoordinator.DecisionRecords}/write"
        if resumed then
          val (first, to, was) = j
            .recorded(record)
            .map(ClusterWire.read(_)(ClusterCoordinator.readWrite))
            .getOrElse(
              throw StatusCode
                .UNEXPECTED_STATE
                .newException(s"Query ${id} has no write to go on with")
            )
          if to != w.commit.targetId || !was.sameElements(sink) then
            throw StatusCode
              .COMMIT_CONFLICT
              .newException(
                s"Write ${w.commit.writeId} can't go on: its target changed since it started"
              )
          w.commit.resume(outcome(j), first, first + j.attempt(epoch, 0))
        else
          val first = w.commit.nextAttempt
          j.record(
            record,
            ClusterWire.write(ClusterCoordinator.writeWrite(_, first, w.commit.targetId, sink))
          )
          w.commit.recordedIn(outcome(j))

    private def outcome(j: QueryJournal): WriteRecord =
      d =>
        val decided = j.record(
          s"${ClusterCoordinator.DecisionRecords}/publish",
          ClusterWire.write(ClusterCoordinator.writeDecision(_, d))
        )
        // Its record may be of a query whose objects are deleted
        if ending.exists(_.isReplaced) then
          throw ClusterCoordinator.replaced(id)
        ClusterWire.read(decided)(ClusterCoordinator.readDecision)

    private def readsCommitted(ts: TaskState): Boolean = ts.reads.keys.forall(committed)

    // The bytes `ts` reads from other stages. With the lock
    private def readBytes(ts: TaskState): Long =
      if ts.inputBytes >= 0 then
        ts.inputBytes
      else
        val read =
          ts.reads
            .iterator
            .flatMap((p, xs) => xs.iterator.map((t, b) => (tasks(p)(t), b)))
            .toIndexedSeq
        val bytes = read.map((p, b) => p.stats.lift(b).map(_.bytes).getOrElse(0L)).sum
        // A producer's commit may arrive after its consumer's
        if ts.committed >= 0 && read.forall(_._1.stats.nonEmpty) then
          ts.inputBytes = bytes
        bytes

    // Labels only read the plan, which a barrier may replace
    private var labels = (null: StagePlan, IndexedSeq.empty[String])

    /** Each stage's progress. With the lock */
    def stageSummaries: Seq[ClusterStage] =
      if labels._1 ne stages then
        labels = (stages, stages.stages.map(s => QueryTimings.label(s.plan.explain)).toIndexedSeq)
      val now = System.nanoTime()
      stages
        .stages
        .map { s =>
          val isQueued = queued(s.id)
          ClusterProgress.stage(
            s.id,
            labels._2(s.id),
            s.inputs.map(_.stage).distinct,
            isQueued,
            tasks(s.id)
              .toIndexedSeq
              .zipWithIndex
              .map { (ts, i) =>
                val done = ts.committed >= 0
                ClusterTask(
                  i,
                  status =
                    if done then
                      ClusterTaskStatus.FINISHED
                    else if ts.isRunning then
                      ClusterTaskStatus.RUNNING
                    else if isQueued then
                      ClusterTaskStatus.QUEUED
                    else
                      ClusterTaskStatus.PLANNED
                  ,
                  attempts = ts.attempts,
                  worker = Option(ts.current).map(_.worker.info.id),
                  runMillis =
                    if ts.leasedNanos == 0L || !done && !ts.isRunning then
                      0L
                    else if done then
                      math.max(ts.committedNanos - ts.leasedNanos, 0L) / 1_000_000L
                    else
                      (
                        now - ts.leasedNanos
                      ) / 1_000_000L
                  ,
                  inputBytes =
                    if done || ts.isRunning && readsCommitted(ts) then
                      readBytes(ts)
                    else
                      0L
                  ,
                  outputRows =
                    if done then
                      ts.stats.map(_.rows).sum
                    else
                      0L
                  ,
                  outputBytes =
                    if done then
                      ts.stats.map(_.bytes).sum
                    else
                      0L
                )
              }
          )
        }

    end stageSummaries

    /** The committed tasks' timings and bytes. With the lock */
    def timings(slots: Int): QueryTimings =
      def bytes(ts: TaskState): Long = ts.stats.map(_.bytes).sum
      val all                        =
        for
          (row, stage) <- tasks.zipWithIndex.toIndexedSeq
          (ts, task)   <- row.zipWithIndex
          if ts.committed >= 0 && ts.leasedNanos > 0 && ts.committedNanos > 0
        yield TaskTiming(stage, task, ts.leasedNanos, ts.committedNanos, readBytes(ts), bytes(ts))
      QueryTimings(stages.stages.map(s => QueryTimings.label(s.plan.explain)), all, slots)

    /** Find the re-planning barriers and queue every stage that waits for none. With the lock */
    def init(): Unit =
      if adaptiveBroadcast then
        stages
          .stages
          .filter(_.broadcastCandidate)
          .filter(b => Replanner.probeStage(stages, b.id).nonEmpty)
          .foreach(b => pendingBroadcast += b.id)
      if adaptiveBuckets then
        stages.stages.filter(waitsForStatistics).foreach(s => unmapped += s.id)
      if joinFilters || bloomJoinFilters then
        // Each candidate filters by one key of a probe's join; the build reports them all
        filterCandidates
          .filter(fs => !inBroadcast(fs.head.build))
          // A build an earlier coordinator merged into its reader has no keys to wait for
          .filter(fs =>
            !(
              resumed && mayMerge(fs.head.build) && decidesMerge(fs.head.build, false)
            )
          )
          .filter(fs => !inBroadcast(fs.head.probe) || candidateFilters && waitsForSwitch(fs.head))
          .foreach { fs =>
            val f    = fs.head
            val firm =
              // The probe waits for this build anyway, to know whether it is broadcast
              inBroadcast(f.probe) ||
                joinFilters && JoinFilters.buildRows(stages, f) <= options.joinFilterBuildRows ||
                bloomJoinFilters && (
                  JoinFilters.worthWaiting(stages, f, bloomProbeRatio) ||
                    havingBuildFilters && JoinFilters.havingBuild(stages, f)
                )
            if firm ||
              provisionalFilters && stages.stages(f.build).inputs.nonEmpty &&
              JoinFilters.worthWaiting(
                stages,
                f,
                bloomProbeRatio,
                s => Option.when(s != f.build)(0.0)
              )
            then
              if !firm then
                provisional += f.probe
              hold(fs)
          }
      end if
      // Of builds that no probe waits for after all
      blooms.filterInPlace((k, _) => keyColumns.contains(k._1))
      packedBlooms.filterInPlace((k, _) => keyColumns.contains(k._1))
      advance()

    end init

    private def filterCandidates: IndexedSeq[IndexedSeq[StageJoinFilter]] = JoinFilters.candidates(
      stages,
      if bloomJoinFilters then
        Double.MaxValue
      else
        options.joinFilterBuildRows
    )

    // Whether the probe stage of `f` waits for the build of `f` as a broadcast candidate
    private def waitsForSwitch(f: StageJoinFilter): Boolean = broadcastStages.exists(
      (build, probe, _) => build == f.build && probe == f.probe
    )

    private def hold(fs: IndexedSeq[StageJoinFilter]): Unit =
      val f = fs.head
      pendingFilters(f.probe) = fs
      filteredProbeRows(f.probe) = Stats.rows(stages.stages(f.probe).plan)
      keyColumns(f.build) =
        (
          keyColumns.getOrElse(f.build, IndexedSeq.empty) ++ fs.map(_.buildColumn)
        ).distinct
      if bloomJoinFilters then
        // A HAVING build bounded only by its input rows: its output is usually far smaller
        val maxWords =
          if provisional(f.probe) || JoinFilters.worthWaiting(stages, f, bloomProbeRatio) then
            bloomMaxWords
          else
            math.min(bloomMaxWords, KeyBloom.MaxWords)
        bloomWords(f.build) = KeyBloom.wordsFor(JoinFilters.boundRows(stages, f.build), maxWords)

    private def committedRows(stage: Int): Option[Double] =
      Option.when(tasks(stage).nonEmpty && committed(stage))(outputStats(stage).totalRows.toDouble)

    private def inputsCommitted(stage: Int): Boolean = stages
      .stages(stage)
      .inputs
      .forall(i => committed(i.stage) && inputsCommitted(i.stage))

    // A stage that maps its buckets once its hashed producers commit: when it can't read a row
    // before then anyway, or when a hot probe bucket may split and the cluster waits for joins
    private def waitsForStatistics(s: QueryStage): Boolean =
      val hashed = Replanner.hashedInputs(s)
      hashed.nonEmpty && (
        hashed.forall(p => Replanner.endsInBarrier(stages.stages(p))) ||
          options.waitForJoinInputs && Replanner.splitInputs(s, skewJoin).nonEmpty
      )

    // A stage whose plan may still change: its tasks wait
    private def held(stage: Int): Boolean =
      unmapped.contains(stage) || inBroadcast(stage) || pendingFilters.contains(stage)

    // A stage after a probe held for a build of table scans only, which commits soon: queued once
    // the probe is, so that the probe doesn't wait for slots it would have had without its filter
    private def deferred(stage: Int): Boolean =
      bloomJoinFilters &&
        !(
          buildFirstLeases && heldProbeRows(stage) > 0
        ) &&
        pendingFilters.exists { (probe, fs) =>
          probe < stage && fs.head.build != stage && stages.stages(fs.head.build).inputs.isEmpty
        }

    // The estimated rows of the largest probe stage held for build stage `stage`'s join filter, or
    // 0 when no probe waits for it
    private def heldProbeRows(stage: Int): Double =
      pendingFilters
        .valuesIterator
        .filter(_.head.build == stage)
        .map(fs => filteredProbeRows(fs.head.probe))
        .foldLeft(0.0)(math.max)

    /**
      * How early `distributed_build_first_leases` leases `stage`: the estimated rows of the probe
      * it is, or is the build of, when that probe was held for a join filter; 0 for other stages
      */
    def leaseRank(stage: Int): Double = math.max(
      heldProbeRows(stage),
      filteredProbeRows.getOrElse(stage, 0.0)
    )

    // The probe and join stages of the pending broadcast candidates. Computed from the current
    // plan, as an earlier switch may have merged a candidate's join stage into another
    private def broadcastStages: Iterator[(Int, Int, Int)] = pendingBroadcast
      .iterator
      .flatMap(b => Replanner.probeStage(stages, b).map((probe, c) => (b, probe, c)))

    private def inBroadcast(stage: Int): Boolean = broadcastStages.exists((_, probe, c) =>
      probe == stage || c == stage
    )

    private def committed(stage: Int): Boolean = tasks(stage).forall(_.committed >= 0)

    /** Task `ts` committed `attempt`, served by `on` (null: from the store) */
    def commit(
        ts: TaskState,
        attempt: Int,
        on: WorkerState,
        bucketStats: IndexedSeq[BucketStats],
        keys: Map[Int, KeyStats]
    ): Unit =
      ts.committed = attempt
      ts.committedOn = on
      // A superseded attempt's commit has no lease time here
      ts.committedNanos =
        if ts.current != null && ts.current.number == attempt then
          ts.current.end(ClusterTaskStatus.FINISHED)
          System.nanoTime()
        else
          0L
      ts.stats = bucketStats
      lazy val stage = tasks.indexWhere(_.contains(ts))
      if keys.nonEmpty then
        if keyColumns.contains(stage) then
          ts.bloomed ++= mergeBlooms(stage, keys, Some(bloomWords.getOrElse(stage, 0)))
        ts.keys = keys.map((c, k) => c -> k.noBlooms())
      bucketStats.foreach { b =>
        stats.pages.addAndGet(b.pages)
        stats.pageRows.addAndGet(b.rows)
        stats.pageBytes.addAndGet(b.bytes)
      }

    end commit

    // Add the Bloom filters of a build task's `keys` to those of its stage. The columns added. Packed
    // filters must have `words` words, if given
    private def mergeBlooms(stage: Int, keys: Map[Int, KeyStats], words: Option[Int]): Set[Int] =
      keys
        .filter { (c, k) =>
          val key  = (stage, c)
          val size = blooms
            .get(key)
            .map(_.words.length)
            .orElse(packedBlooms.get(key).flatMap(_.headOption).map(_.words))
          val sizes  = words.toSeq ++ size
          val packed = k.packed.filter(p => sizes.forall(_ == p.words))
          val bloom  = k.bloom.filter(b => size.forall(_ == b.words.length))
          packed.foreach(addPacked(key, _))
          bloom.foreach(b => blooms.getOrElseUpdate(key, KeyBloom.empty(b.words.length)).addAll(b))
          packed.nonEmpty || bloom.nonEmpty
        }
        .keySet

    /** Whether some consumer may have read pages of `stage`: a task reading it was leased */
    def consumersLeased(stage: Int): Boolean =
      val cs = stages.consumersOf(stage)
      if cs.isEmpty then
        // The result is read once the root stage committed
        !byStage
      else
        cs.exists((c, _) => tasks(c.id).exists(_.attempts > 0))

    private def outputStats(stage: Int): StageOutputStats =
      val ts = tasks(stage).toIndexedSeq.map(_.stats)
      StageOutputStats(ts.map(_.map(_.rows)), ts.map(_.map(_.bytes)))

    /**
      * Make the re-planning decisions whose barriers passed, then queue every stage that no longer
      * waits and whose inputs are queued (producers first, so a consumer is leased only after every
      * task it reads was). Called with the lock held
      */
    def advance(): Unit =
      var changed = queued.size < stages.stages.size
      while changed do
        changed = false
        // Each candidate's probe and join stages from the current plan: an earlier switch may
        // have merged its join stage into another, or reshaped it so that it is no longer one
        pendingBroadcast
          .toSeq
          .foreach { build =>
            Replanner.probeStage(stages, build) match
              case None =>
                pendingBroadcast -= build
                changed = true
              case Some((probe, c)) if committed(build) && !awaitsProbeInputs(build, probe) =>
                pendingBroadcast -= build
                changed = true
                val switch =
                  decide(s"broadcast-${build}")(
                    Array(
                      if fitsBroadcast(build) && !copiesOutweighProbe(build, probe) then
                        1.toByte
                      else
                        0.toByte
                    )
                  )
                if switch(0) != 0 then
                  switchToBroadcast(build, probe, c)
                decided(c)
                decided(probe)
              case _ =>
          }
        if mergesStages then
          Replanner
            .copartitioned(stages, (p, c) => mergesUnexchanged(p, c) && decidesMerge(p, true))
            .foreach { (p, c) =>
              changed = true
              replaceProbe(Replanner.mergeCopartitioned(stages, p, c), p, c)
              stats.copartitionedJoins.incrementAndGet()
              decided(c)
            }
        provisional
          .toSeq
          .foreach { probe =>
            pendingFilters.get(probe) match
              case None =>
                provisional -= probe
              case Some(fs) =>
                val f = fs.head
                if JoinFilters.worthWaiting(stages, f, bloomProbeRatio, committedRows) then
                  provisional -= probe
                  changed = true
                else if !committed(f.build) && inputsCommitted(f.build) then
                  provisional -= probe
                  changed = true
                  resolveFilter(probe, fs, release = true)
          }
        pendingFilters
          .toSeq
          .foreach { (probe, fs) =>
            if committed(fs.head.build) && !inBroadcast(probe) then
              changed = true
              resolveFilter(probe, fs, release = false)
          }
        unmapped
          .toSeq
          .foreach { s =>
            val stage = stages.stages(s)
            if !inBroadcast(s) && Replanner.hashedInputs(stage).forall(committed) then
              unmapped -= s
              changed = true
              mapBuckets(stage)
              decided(s)
          }
        stages
          .stages
          .foreach { s =>
            if !queued(s.id) && !held(s.id) && !deferred(s.id) &&
              s.inputs.forall(i => queued(i.stage)) &&
              (!byStage || s.inputs.forall(i => committed(i.stage))) &&
              !(
                mergesStages && mayMerge(s.id) && decidesMerge(s.id, false)
              )
            then
              queued += s.id
              changed = true
              restore(s.id)
              for
                t <- 0 until s.tasks
                if tasks(s.id)(t).committed < 0
              do
                queue += Pending(this, s.id, t)
          }
      end while
      lock.notifyAll()

    end advance

    /**
      * Whether committed build stage `build` is small enough to read whole in every task: a
      * verified candidate when each worker's copies of its table (its page bytes and the index per
      * row, one copy per slot) are at most `broadcastWorkerBytes`; another candidate when it has at
      * most `adaptiveBroadcastRows` rows
      */
    private def fitsBroadcast(build: Int): Boolean =
      val out = outputStats(build)
      if stages.stages(build).verifyBroadcast then
        (
          out.totalBytes + out.totalRows * wvlet.lang.engine.exec.JoinBuild.IndexBytesPerRow
        ) *
          workerCopies <= options.broadcastWorkerBytes
      else
        out.totalRows <= options.adaptiveBroadcastRows

    // Whether every task's copies of `build` are large enough to compare with `probe`'s rows
    private def checksProbe(build: Int, probe: Int): Boolean =
      broadcastProbeCheck &&
        outputStats(build).totalBytes.toDouble * stages.stages(probe).tasks >=
        options.probeCheckBytes

    // Whether the decision for `build` needs rows that `probe`'s inputs haven't committed yet.
    // `probe` can't end before them, so waiting holds back little
    private def awaitsProbeInputs(build: Int, probe: Int): Boolean =
      !stages.stages(probe).inputs.forall(i => committed(i.stage)) && checksProbe(build, probe) &&
        fitsBroadcast(build)

    // Whether every task reading `build` whole costs far more than exchanging `probe`'s rows
    private def copiesOutweighProbe(build: Int, probe: Int): Boolean =
      checksProbe(build, probe) &&
        Replanner
          .outputBytes(stages, probe, committedRows, engine.optimizer)
          .exists(
            Replanner.copiesOutweighProbe(
              outputStats(build).totalBytes.toDouble,
              stages.stages(probe).tasks,
              _
            )
          )

    // Switch the join of stage `c` to read `build` broadcast, merging stage `probe` into it
    private def switchToBroadcast(build: Int, probe: Int, c: Int): Unit = Replanner
      .broadcastSwitch(stages, build)
      .foreach { next =>
        replaceProbe(next, probe, c)
        stats.broadcastSwitches.incrementAndGet()
      }

    // Whether stage `p` may still merge into its consumer `c` instead of exchanging its rows:
    // neither started, no broadcast switch may take either's partitioning away, and no probe waits
    // for the keys of `p`
    private def mergesUnexchanged(p: Int, c: Int): Boolean =
      !queued(p) && !queued(c) && !keyColumns.contains(p) && !pendingBroadcast(p) &&
        !pendingFilters.contains(p) && !pendingFilters.contains(c) && !inBroadcast(p) &&
        !broadcastStages.exists(_._3 == c)

    // A resumed run follows the merges its first run recorded, whatever the toggle says now
    private def mergesStages: Boolean = copartitionedJoins || resumed

    private def mayMerge(stage: Int): Boolean =
      Replanner.copartitioned(stages, (p, _) => p == stage).nonEmpty

    // Whether stage `p` merges into its consumer: `merge`, or as an earlier coordinator recorded.
    // Without a record, the earlier one may have run both stages, before it could merge them
    private def decidesMerge(p: Int, merge: Boolean): Boolean = mergeDecisions.getOrElseUpdate(
      p, {
        val made =
          decide(s"merge-${p}")(
            Array(
              if merge && !resumed then
                1.toByte
              else
                0.toByte
            )
          )
        made(0) != 0
      }
    )

    // Run `next`, the plan with stage `probe` merged into its consumer `c`
    private def replaceProbe(next: StagePlan, probe: Int, c: Int): Unit =
      val bound = mutable.Map.from(plan.processBound) -= c -= probe
      val bytes = plan.fragments.updated(c, encode(next.stages(c), plan.locals, bound, shareBloom))
      plan = ClusterPlan(next, bytes, plan.locals, bound.toMap)
      tasks(c) = Array.fill(next.stages(c).tasks)(TaskState())
      tasks(probe) = Array.empty
      unmapped -= probe
      unmapped -= c
      pendingFilters.remove(probe).foreach(releaseKeys)
      if adaptiveBuckets && waitsForStatistics(next.stages(c)) then
        unmapped += c

    private def resolveFilter(probe: Int, fs: IndexedSeq[StageJoinFilter], release: Boolean): Unit =
      pendingFilters -= probe
      filterProbe(fs, release)
      decided(probe)
      releaseKeys(fs)

    // Drop the keys and Bloom filters of the build of `fs`, unless another probe waits for them
    private def releaseKeys(fs: IndexedSeq[StageJoinFilter]): Unit =
      val build = fs.head.build
      if !pendingFilters.values.exists(_.head.build == build) then
        tasks(build).foreach { t =>
          t.keys = Map.empty
          t.bloomed = Set.empty
        }
        blooms.filterInPlace((k, _) => k._1 != build)
        packedBlooms.filterInPlace((k, _) => k._1 != build)
        keyColumns -= build
        bloomWords -= build

    // The probe stage reads only the build's keys of the candidate `fs` that passes the fewest
    // probe rows, of those whose column every build task reported
    private def filterProbe(fs: IndexedSeq[StageJoinFilter], release: Boolean): Unit =
      val probe = stages.stages(fs.head.probe)
      val made  =
        decide(s"filter-${probe.id}") {
          val keys =
            if release then
              Seq.empty
            else
              tasks(fs.head.build).toSeq.map(_.keys)
          // A build merged into another stage by a broadcast switch has no tasks, and no keys
          val chosen = fs
            .indices
            .flatMap { i =>
              val per = keys.map(_.get(fs(i).buildColumn))
              Option
                .when(per.nonEmpty && per.forall(_.nonEmpty))(KeyStats.mergeAll(per.flatten))
                .map { k =>
                  val col = fs(i).buildColumn
                  k.copy(bloom =
                    mergePacked((fs.head.build, col)).filter(_ =>
                      tasks(fs.head.build).forall(_.bloomed.contains(col))
                    )
                  )
                }
                // Sized for the build's bound, folded to about its keys: a smaller filter probes
                // in cache more often
                .map(k =>
                  if foldBlooms then
                    k.copy(bloom =
                      k.bloom.map(b => b.folded(KeyBloom.wordsFor(b.keys, b.words.length)))
                    )
                  else
                    k
                )
                .filter(JoinFilters.selective(probe, fs(i), _))
                .map(i -> _)
            }
            .minByOption((i, k) => JoinFilters.passShare(probe, fs(i), k))
          ClusterWire.write { out =>
            out.writeInt(chosen.fold(-1)(_._1))
            ClusterWire.writeKeys(out, chosen.map(_._2))
          }
        }
      ClusterWire
        .read(made) { in =>
          val i = in.readInt()
          ClusterWire.readKeys(in).map(fs(i) -> _)
        }
        .foreach { (f, merged) =>
          val next  = JoinFilters(probe, f, merged)
          val bound = mutable.Map.from(plan.processBound) -= f.probe
          plan = ClusterPlan(
            StagePlan(stages.stages.updated(f.probe, next)),
            plan.fragments.updated(f.probe, encode(next, plan.locals, bound, shareBloom)),
            plan.locals,
            bound.toMap
          )
          stats.joinFilters.incrementAndGet()
        }

    end filterProbe

    // Map stage `s`'s hashed buckets to tasks from its producers' statistics
    private def mapBuckets(s: QueryStage): Unit =
      val made =
        decide(s"buckets-${s.id}") {
          val a = Replanner.reads(
            s,
            outputStats,
            maxTasks =
              if largeTaskInputs then
                Replanner.maxTasks(s, outputStats, options.maxTaskBytes)
              else
                s.tasks
            ,
            minTaskBytes = options.minTaskBytes,
            split = true,
            bothSides = skewJoin
          )
          ClusterWire.write(ClusterCoordinator.writeAssignment(_, a))
        }
      ClusterWire
        .read(made)(ClusterCoordinator.readAssignment)
        .foreach { a =>
          assignments(s.id) = a
          val next = s.copy(tasks = a.tasks)
          plan = ClusterPlan(
            StagePlan(stages.stages.updated(s.id, next)),
            plan.fragments,
            plan.locals,
            plan.processBound
          )
          tasks(s.id) = Array.fill(a.tasks)(TaskState())
          stats.bucketReplans.incrementAndGet()
          val splits = a.assign.count(_.distinct.size > 1)
          stats.bucketSplits.addAndGet(splits)
          val splitTasks = a.assign.map(_.distinct.size - 1).sum
          if largeTaskInputs && a.tasks - splitTasks > s.tasks then
            stats.largeInputStages.incrementAndGet()
          if a.splitInput.exists(i => !Replanner.splitInput(s).contains(i)) then
            stats.skewJoinSplits.addAndGet(splits)
        }

    end mapBuckets

    /**
      * The decision `name` as bytes: the one this query's journal holds under `durable` (an earlier
      * coordinator's), or `make`'s, recorded first
      */
    private def decide(name: String)(make: => Array[Byte]): Array[Byte] =
      journal match
        case None =>
          make
        case Some(j) =>
          val record = s"${ClusterCoordinator.DecisionRecords}/${name}"
          if resumed then
            j.recorded(record).getOrElse(j.record(record, make))
          else
            j.record(record, make)

    // A commit an earlier coordinator's attempt made. The Bloom filters of the columns `bloomed` are
    // in `blooms` already
    private case class Restored(
        attempt: Int,
        stats: IndexedSeq[BucketStats],
        keys: Map[Int, KeyStats] = Map.empty,
        bloomed: Set[Int] = Set.empty,
        files: Option[TaskFiles] = None
    )

    // When resuming, by task: read before the run starts, as the store is remote
    private val restored = mutable.Map.empty[ProducerTask, Restored]

    /** Read the commits of the plan's tasks, when resuming. Without the lock */
    def prefetch(): Unit =
      if resumed then
        val builds = undecidedBuilds
        for
          s <- recordedSwitches.stages
          t <- 0 until recordedTasks(s)
        do
          val task = ProducerTask(id, s.id, t)
          committedIn(task, builds.contains(s.id)).foreach { r =>
            // One by one, as each filter may take many megabytes
            val bloomed = mergeBlooms(s.id, r.keys, None)
            restored(task) = r.copy(
              keys = r.keys.map((c, k) => c -> k.noBlooms()),
              bloomed = bloomed
            )
          }

    // The builds of join filters that the earlier coordinator hadn't decided
    private def undecidedBuilds: Set[Int] =
      if joinFilters || bloomJoinFilters then
        filterCandidates
          .map(_.head)
          .filter(f => recordedDecision(s"filter-${f.probe}").isEmpty)
          .map(_.build)
          .toSet
      else
        Set.empty

    // The plan with the broadcast switches that the earlier coordinator made, whose join stages have
    // as many tasks as their probes
    private def recordedSwitches: StagePlan =
      if adaptiveBroadcast then
        stages
          .stages
          .filter(b =>
            b.broadcastCandidate && recordedDecision(s"broadcast-${b.id}").exists(_(0) != 0)
          )
          .foldLeft(stages)((p, b) => Replanner.broadcastSwitch(p, b.id).getOrElse(p))
      else
        stages

    // The tasks of stage `s`, more than planned if the earlier coordinator split its buckets
    private def recordedTasks(s: QueryStage): Int =
      if adaptiveBuckets && s.inputs.nonEmpty then
        recordedDecision(s"buckets-${s.id}")
          .flatMap(ClusterWire.read(_)(ClusterCoordinator.readAssignment))
          .fold(s.tasks)(_.tasks)
      else
        s.tasks

    private def recordedDecision(name: String): Option[Array[Byte]] = journal.flatMap(
      _.recorded(s"${ClusterCoordinator.DecisionRecords}/${name}")
    )

    private def committedIn(task: ProducerTask, withKeys: Boolean): Option[Restored] =
      store.markers.committed(task) match
        case Some(CommitRecord.Committed(a)) =>
          val stats = ObjectStoreSpool.readIndex(store.io, store.root, task, a).stats
          Some(
            Restored(
              a,
              stats,
              if withKeys then
                keysOf(task, a)
              else
                Map.empty
              ,
              files = Option.when(writesFiles(task.stage))(filesOf(task, a))
            )
          )
        case _ =>
          None

    // Tasks of `stage`, queued in its final shape, that an earlier coordinator's attempts committed
    private def restore(stage: Int): Unit =
      if resumed then
        tasks(stage)
          .indices
          .foreach { t =>
            val task = ProducerTask(id, stage, t)
            // One of its attempts may have committed since
            restored
              .remove(task)
              .orElse(committedIn(task, keyColumns.contains(stage)))
              .filter(_.files.forall(takesStored(t, _)))
              .foreach { r =>
                val ts = tasks(stage)(t)
                commit(ts, r.attempt, null, r.stats, r.keys)
                ts.bloomed ++= r.bloomed
                stats.restoredTasks.incrementAndGet()
              }
          }

    // Stage `c` is planned: its producers' leased attempts learn their readers
    private def decided(c: Int): Unit =
      if !held(c) then
        stages
          .stages(c)
          .inputs
          .foreach { in =>
            tasks(in.stage)
              .indices
              .foreach { t =>
                val a = tasks(in.stage)(t).current
                if a != null && !a.lost then
                  readers(in.stage, t).foreach(r =>
                    a.worker.readerUpdates(AttemptId(id, in.stage, t, a.number)) = r
                  )
              }
          }

    /** Whether task `ts` of `stage` can run again on its own. Called with the lock held */
    def mayRunAgain(stage: Int, ts: TaskState): Boolean =
      val s = stages.stages(stage)
      ts.attempts < options.taskAttempts && {
        if durable then
          s.replayable || !consumersLeased(stage)
        else
          s.replayable && s.inputs.isEmpty
      }

    /** Queue a task whose attempt is lost, before all others. Called with the lock held */
    def runAgain(stage: Int, task: Int): Unit =
      stats.taskRetries.incrementAndGet()
      queue.insert(0, Pending(this, stage, task, retry = true))

    /**
      * An attempt failed on worker `on` with `e`; `elsewhere`, if that may be the worker's fault
      * and another one can take its tasks. Under `durable`, what the task reads is in the exchange
      * store, so only the task runs again. Otherwise the query does. Called with the lock held
      */
    def taskFailed(
        attempt: AttemptId,
        e: Throwable,
        cause: TaskFailure,
        on: Option[WorkerState],
        elsewhere: Boolean
    ): Unit =
      val ts      = tasks(attempt.stage)(attempt.task)
      val current = ts.attemptOf(attempt.attempt).filter(a => !a.lost && ts.committed < 0)
      // Its readers may hold every slot of the other workers, where they run only leaf tasks
      val blocked =
        !byStage && stages.stages(attempt.stage).inputs.nonEmpty && consumersLeased(attempt.stage)
      // A task that fails on a second worker too is at fault itself
      val moves = elsewhere && ts.failedOn.isEmpty
      if current.isEmpty then
        // Another attempt took its place, or the task committed
        ()
      else if durable && (moves || cause == TaskFailure.LostInput) &&
        mayRunAgain(attempt.stage, ts) && !blocked
      then
        current.foreach { a =>
          a.lost = true
          a.end(ClusterTaskStatus.STOPPED)
        }
        if moves then
          ts.failedOn = on
          on.foreach(w => avoid = avoid.updatedWith(w)(_.orElse(Some(cause))))
        runAgain(attempt.stage, attempt.task)
      else
        // Once: a query that fails again without that worker is at fault itself
        val restarts = moves && startsWithout.isEmpty
        if restarts then
          blamed = on.map(_ -> cause)
        fail(e, retry = restarts || cause == TaskFailure.LostInput)
    end taskFailed

    def fail(e: Throwable, retry: Boolean): Unit = lock.synchronized {
      if failure == null then
        // First, as `check` reads both without the lock
        this.retry = retry
        failure = e
        queue.filterInPlace(_.run ne this)
        lock.notifyAll()
    }

    /** Throw if the query failed: as [[RetryQuery]] when it runs again */
    def check(): Unit =
      val f = failure
      if f != null then
        if retry then
          throw RetryQuery(f.getMessage, f)
        else
          throw f

    /** Whether a consumer may still read pages of `stage` */
    def needs(stage: Int): Boolean =
      val cs = stages.consumersOf(stage)
      if cs.isEmpty then
        !resultRead
      else
        cs.exists((c, _) => !tasks(c.id).forall(_.committed >= 0))

    /**
      * Whether this query still needs an attempt on worker `w`: one that runs, or whose pages only
      * `w` has
      */
    def needs(w: WorkerState): Boolean = stages
      .stages
      .exists(s =>
        tasks(s.id).exists { ts =>
          val a = ts.current
          a != null &&
          (a.worker eq w) && !a.lost && needs(s.id) &&
          !(
            durable && ts.committed >= 0
          ) && !wrote(s.id, ts)
        }
      )

    /**
      * The consumers that read each bucket of task `task` of `stage`, from every stage reading it;
      * None while one of those stages waits for a re-planning barrier
      */
    def readers(stage: Int, task: Int): Option[IndexedSeq[Set[String]]] =
      val s   = stages.stages(stage)
      val b   = s.output.buckets
      val all = stages.consumersOf(stage)
      // A consumer stage that committed reads no page of a later attempt
      val cs = all.filter((c, _) => !committed(c.id))
      if all.isEmpty then
        Some(IndexedSeq.fill(b)(Set(ClusterCoordinator.ResultConsumer)))
      else if cs.isEmpty then
        Some(IndexedSeq.fill(b)(Set.empty[String]))
      else if cs.exists((c, _) => held(c.id)) then
        None
      else
        Some(
          cs.map { (c, mode) =>
              Replanner
                .readersOf(c, stage, task, mode, b, assignments.get(c.id))
                .map(_.map(ClusterCoordinator.consumerId(c.id, _)))
            }
            .reduce((x, y) => x.zip(y).map(_ ++ _))
        )

    /** The (producer task, bucket) streams task `task` of `stage` reads from each producer stage */
    def inputs(stage: Int, task: Int): Map[Int, IndexedSeq[(Int, Int)]] =
      val a       = assignments.get(stage)
      val streams = Replanner.streamsOf(stages, stages.stages(stage), task, id, a)
      // The coordinator's record of reads, which keeps later re-plans off these buckets
      a.foreach { as =>
        as.splitInput match
          case Some(p) =>
            streams.getOrElse(p, IndexedSeq.empty).foreach((t, b) => as.read(b, t.task))
          case None =>
            as.assign.indices.filter(as.consumer(_, 0) == task).foreach(as.read(_, 0))
      }
      streams.map((s, xs) => s -> xs.map((t, b) => (t.task, b)))

    /** A new attempt of task `task` of `stage` on worker `w`. Called with the lock held */
    def newAttempt(stage: Int, task: Int, w: WorkerState): TaskLease =
      val ts = tasks(stage)(task)
      ts.attempts += 1
      if avoid.contains(w) then
        usedAvoided += w
      val number = journal.fold(ts.attempts)(_.attempt(epoch, ts.attempts))
      if ts.current != null then
        ts.current.reports(ResourceUsage.unknown)
      ts.current = Attempt(number, w, id, stage, task, used)
      remember(ts.current)
      ts.leasedNanos = System.nanoTime()
      val s   = stages.stages(stage)
      val ins = inputs(stage, task)
      val out = write
        .filter(_ => stage == stages.root.id)
        .flatMap { w =>
          w.commit.plan(s.tasks)
          ts.current.writes = w.commit.start(task)
          ts.current
            .writes
            .map(n => TaskWrite(WriteFiles.prefix(w.commit.writeId, task, n), w.sink))
        }
      ts.reads = ins
      ts.inputBytes = -1L
      TaskLease(
        AttemptId(id, stage, task, number),
        plan.fragments(stage),
        plan.locals,
        s.tasks,
        s.output,
        ins,
        readers(stage, task),
        durability,
        options.pageRows,
        options.chunkRows,
        keyColumns.getOrElse(stage, IndexedSeq.empty),
        bloomWords.getOrElse(stage, 0),
        inputsCommitted = ins.keys.forall(committed),
        write = out
      )

    end newAttempt

    /** Where `task`'s pages are now. Called with the lock held */
    def location(task: ProducerTask, avoid: Int): ProducerLocation =
      if failure != null then
        ProducerLocation.Stopped(failure.getMessage, retry)
      else
        val ts = tasks(task.stage)(task.task)
        val c  = ts.current
        if durable && ts.committed >= 0 then
          val on = ts.committedOn
          if on != null && !on.gone && ts.committed != avoid then
            ProducerLocation.At(on.info, ts.committed)
          else
            ProducerLocation.Stored(ts.committed)
        else if c != null && !c.lost && c.number != avoid then
          ProducerLocation.At(c.worker.info, c.number)
        else
          ProducerLocation.Wait

    // An uncommitted task whose attempt may still write to the store. An attempt that nobody reads
    // anymore isn't marked lost with its worker, which never reports it
    private def writing(ts: TaskState): Boolean =
      ts.committed < 0 && ts.current != null && !ts.current.lost && !ts.current.worker.gone

    /** Wait until every task of the root stage committed its files */
    def awaitFiles(): Unit =
      def written = queued(stages.root.id) && committed(stages.root.id)
      lock.synchronized {
        while !written && failure == null && !closed do
          lock.wait(options.heartbeatMillis)
      }
      awaitInnerReports()
      lock.synchronized {
        if failure == null && !written then
          failure = ClusterCancel.cancelled()
        resultRead = failure == null
      }
      check()

    // A worker reports a task after its last page, so its rows can be read first
    private def awaitReports(awaited: => Iterator[TaskState], millis: Long): Unit =
      val until = System.currentTimeMillis() + millis
      lock.synchronized {
        def left = until - System.currentTimeMillis()
        while awaited.exists(_.isRunning) && failure == null && !closed && left > 0 do
          lock.wait(left.max(1L))
      }

    // Tasks below a limit may run on, as nobody needs their rows
    private def awaitInnerReports(): Unit = awaitReports(
      if stages.stages.exists(s => ClusterCoordinator.stopsEarly(s.plan)) then
        Iterator.empty
      else
        tasks.iterator.flatten
      ,
      ClusterCoordinator.InnerReportMillis
    )

    /** Read the root stage's rows, in task order */
    def readResult(): SpooledResult =
      // The root's task count is known once it is queued (re-planning may change it)
      def ready = queued(stages.root.id) && (!byStage || committed(stages.root.id))
      lock.synchronized {
        while !ready && failure == null && !closed do
          lock.wait(options.heartbeatMillis)
      }
      check()
      val root   = stages.root
      val reader = ExchangeReader(
        root.plan.schema,
        IndexedSeq.tabulate(root.tasks)(ProducerTask(id, root.id, _)),
        IndexedSeq(0),
        LocatingProducers(
          ClusterCoordinator.this,
          transport,
          ClusterCoordinator.ResultConsumer,
          options.heartbeatMillis,
          help = () => false,
          check = () => check(),
          reader = "The server",
          unreachableMillis = options.leaseMillis * LocatingProducers.UnreachableLeases,
          store = options.exchangeStore
        ),
        idle = () => check()
      )
      var rows: SpooledResult = null
      var kept                = false
      try
        val batches = reader.batches
        rows = SpooledResult.drain(
          root.plan.schema,
          () =>
            MemoryContext.current.checkKilled()
            if batches.hasNext then
              batches.next()
            else
              null
          ,
          // Bounded by the budget, and the reader of the result reserves the rows it keeps
          MemoryContext.NoOp,
          options.resultMemoryBytes,
          engine.spillDirectory.getOrElse(SpillCompat.defaultDirectory),
          latin1Strings = engine.optimizer.isEnabled(Optimization.Latin1SpillStrings)
        )
        check()
        if durable then
          // Every commit lands before the query's objects are deleted
          lock.synchronized {
            while tasks.exists(_.exists(writing)) && failure == null && !closed do
              lock.wait(options.heartbeatMillis)
          }
          check()
          // A coordinator that took the query over gives the rows to the reader
          if closed || !ending.forall(_.end()) then
            throw ClusterCoordinator.replaced(id)
        else
          awaitReports(tasks(root.id).iterator, ClusterCoordinator.LastReportMillis)
          awaitInnerReports()
        resultRead = true
        kept = true
        rows
      catch
        case e: WvletLangException
            if e.statusCode == StatusCode.QUERY_EXECUTION_FAILURE && failure == null =>
          // A page released under `none` (a consumer attempt ran again)
          throw RetryQuery(e.getMessage, e)
      finally
        // The reader isn't closed: that waits for producers, also of a query that was cancelled.
        // The workers drop what it didn't read when the query ends
        if !kept && rows != null then
          rows.close()
      end try

    end readResult

  end QueryRun

  // What each query holds on `on`, by the workers' last heartbeats
  private def queryBytes(on: Iterable[WorkerState]): Map[String, Long] =
    on.toSeq.flatMap(_.load.queryBytes).groupMapReduce(_._1)(_._2)(_ + _)

  /** Fail the queries that hold too much memory on the workers. With the lock */
  private def limitMemory(): Unit =
    def mb(bytes: Long): String = s"${bytes >> 20} MB"
    val live                    = workers.values.filter(!_.gone)
    options
      .queryMemoryBytes
      .foreach { limit =>
        val held = queryBytes(live)
        runs
          .filter(r => !r.isDone && held.getOrElse(r.id, 0L) > limit)
          .foreach { r =>
            r.fail(
              StatusCode
                .RESOURCE_EXHAUSTED
                .newException(
                  s"Query exceeded its memory limit of ${mb(limit)} on the cluster: it holds ${mb(
                      held(r.id)
                    )} on ${live.count(_.load.queryBytes.contains(r.id))} workers"
                ),
              retry = false
            )
          }
      }
    options
      .lowMemoryKillMillis
      .foreach { delay =>
        // A silent worker's last report says nothing about its memory now
        val since =
          System.currentTimeMillis() -
            options.heartbeatMillis * ClusterCoordinator.ProbeAfterHeartbeats
        val short = live.filter(w =>
          w.loadMillis >= since && w.shortSince != 0L && w.loadMillis - w.shortSince >= delay
        )
        val held    = queryBytes(short)
        val running = runs.filter(!_.isDone)
        // One at a time: a failed query frees its memory once its tasks stop
        val freeing = held.keysIterator.exists(id => !running.exists(_.id == id))
        if short.nonEmpty && running.sizeIs > 1 && !freeing then
          running
            .filter(r => held.contains(r.id))
            .maxByOption(r => held(r.id))
            .foreach { r =>
              stats.memoryKills.incrementAndGet()
              warn(
                s"Query ${r.id} is stopped to free memory on ${short.map(_.info.id).mkString(", ")}"
              )
              r.fail(
                StatusCode
                  .RESOURCE_EXHAUSTED
                  .newException(
                    s"Query was killed to free memory: it held ${mb(
                        held(r.id)
                      )}, the most of ${running
                        .size} queries, on cluster workers short of memory for more than ${delay} ms. " +
                      "Retry when fewer queries run, or add workers"
                  ),
                retry = false
              )
            }
      }
  end limitMemory

  private def monitorLoop(): Unit =
    try
      var last = System.currentTimeMillis()
      while !closed do
        Thread.sleep(options.heartbeatMillis)
        val now  = System.currentTimeMillis()
        val late = now - last - options.heartbeatMillis
        last = now
        lock.synchronized {
          val here = workers.values.filter(!_.gone).toSeq
          // While this process was paused, no worker could be heard
          if late > options.heartbeatMillis then
            here.foreach(w => w.heardMillis = math.min(w.heardMillis + late, now))
          here.filter(isLost(_, now)).foreach(workerLost)
        }
        failWithoutWorkers(now)
        // Worker ids are per process, so a server would collect every worker it ever lost
        lock.synchronized(
          workers.filterInPlace((_, w) =>
            !w.gone || now - w.lastHeartbeat < ClusterCoordinator.LostWorkerKeptMillis
          )
        )
    catch
      case _: InterruptedException =>
        ()

  // Whether silent worker `w` is gone. One whose process still answers may only be paused, so it
  // gets more time, and one whose process doesn't exist gets none
  private def isLost(w: WorkerState, now: Long): Boolean =
    val silent = now - w.heardMillis
    val apart  = options.heartbeatMillis * ClusterCoordinator.ProbeAfterHeartbeats
    // A paused process accepts no connection, so probes in quick succession fill its queue
    if silent > apart && now - w.probedMillis > apart && !w.probing then
      w.probing = true
      w.probedMillis = now
      val t = Thread(
        () =>
          try
            val heard = w.heardMillis
            val found = transport.probe(w.info)
            lock.synchronized {
              if w.heardMillis == heard then
                w.probe = Some(found)
            }
          finally
            w.probing = false
        ,
        s"wvlet-cluster-probe-${w.info.id}"
      )
      t.setDaemon(true)
      t.start()
    w.probe match
      case Some(WorkerProbe.Refused) =>
        true
      case Some(WorkerProbe.Reachable) =>
        silent > options.leaseMillis * ClusterCoordinator.PausedLeases
      case _ =>
        silent > options.leaseMillis

  end isLost

  // Queries that no worker can run: nothing else would ever end them
  private def failWithoutWorkers(now: Long): Unit = lock.synchronized {
    if liveStates.nonEmpty then
      lastLiveMillis = now
    else
      // Draining workers finish the queries they work on
      runs
        .filter(r => workers.valuesIterator.exists(w => !w.gone && r.mayRunOn(w)))
        .foreach(_.drainingMillis = now)
      val stuck                                = runs.toSeq.filter(r => !r.isDone && r.needsWorkers)
      def fail(r: QueryRun, why: String): Unit = r.fail(
        StatusCode.QUERY_EXECUTION_FAILURE.newException(why),
        retry = false
      )
      supply match
        case Some(s) =>
          // They wait as long as workers may still start
          for
            why <- s.failure
            r   <- stuck
            if r.drainingMillis != now
          do
            fail(r, s"No cluster worker is connected: ${why}")
        case None =>
          stuck
            .filter(r =>
              now - r.startedMillis.max(lastLiveMillis).max(r.drainingMillis) >=
                options.noWorkerMillis
            )
            .foreach(
              fail(
                _,
                s"No cluster worker is connected (waited ${options
                    .noWorkerMillis} ms). Start one " +
                  "with `wvlet cluster worker --coordinator <url>`"
              )
            )
  }

  // Worker `w` drained: no query needs its attempts, so none of them runs again
  private def workerLeft(w: WorkerState): Unit =
    w.left = true
    info(s"Worker ${w.info.id} left")
    for
      run <- runs
      row <- run.tasks
      ts  <- row
    do
      if ts.committedOn eq w then
        ts.committedOn = null
      val a = ts.current
      if a != null && (a.worker eq w) && !a.lost then
        a.lost = true
        a.end(ClusterTaskStatus.STOPPED)
    lock.notifyAll()

  /**
    * Every attempt of worker `w` is lost: a task whose output some consumer still needs runs again
    * when it is replayable and reads no exchange (its consumers skip the pages they read), and
    * otherwise the query runs again
    */
  private def workerLost(w: WorkerState): Unit = lock.synchronized {
    w.lost = true
    stats.lostWorkers.incrementAndGet()
    warn(s"Worker ${w.info.id} is lost")
    for
      run <- runs.toSeq
      if !run.isDone
      s <- run.stages.stages
      t <- 0 until s.tasks
    do
      val ts = run.tasks(s.id)(t)
      val a  = ts.current
      if ts.committedOn eq w then
        // Its pages are read from the store now
        ts.committedOn = null
      if a != null && (a.worker eq w) && !a.lost && run.needs(s.id) && !run.wrote(s.id, ts) then
        a.lost = true
        a.end(ClusterTaskStatus.STOPPED)
        if ts.committed == a.number && !run.durable then
          ts.committed = -1
        if run.durable && ts.committed >= 0 then
          ()
        else if run.mayRunAgain(s.id, ts) then
          run.runAgain(s.id, t)
        else
          run.fail(
            StatusCode.QUERY_EXECUTION_FAILURE.newException(s"Worker ${w.info.id} was lost"),
            retry = true
          )
    end for
    lock.notifyAll()
  }

end ClusterCoordinator

object ClusterCoordinator:
  /** How long a lost worker stays listed ([[ClusterCoordinator.status]]) */
  final val LostWorkerKeptMillis: Long = 60L * 60 * 1000

  /** How long, and how many, ended attempts are remembered ([[ClusterCoordinator.taskSpans]]) */
  final val AttemptsKeptMillis: Long = 60L * 60 * 1000
  final val AttemptsKept             = 20_000

  /** Missed heartbeats after which the coordinator looks whether the worker's process is there */
  final val ProbeAfterHeartbeats = 3

  /** Leases a silent worker keeps while its process still accepts connections */
  final val PausedLeases = 3

  /**
    * Queries that failed on a worker and worked without it before it gets no tasks, and for how
    * long each counts
    */
  final val Strikes                = 3
  final val StrikeKeptMillis: Long = 10L * 60 * 1000

  /** How long a finished result waits for the root tasks' own reports, which carry their counts */
  final val LastReportMillis: Long = 500L

  /**
    * How long it then waits for those of the other tasks. Short, as one whose reader ended early,
    * such as a join without matches, may still run
    */
  final val InnerReportMillis: Long = 150L

  // Whether `plan` may end before it has read all of its input
  private def stopsEarly(plan: RuntimePlan): Boolean =
    plan match
      case RuntimePlan.Limit(_, _, _) =>
        true
      case p =>
        p.children.exists(stopsEarly)

  /**
    * The fewest words (512 KB) of a Bloom filter that fragments name by id for workers to fetch
    * once each, with `distributed_worker_shared_blooms`
    */
  final val SharedBloomWords = 1 << 16

  /** The consumer id of the coordinator reading the root stage */
  final val ResultConsumer = "coordinator"

  /** How many ended queries heartbeats keep naming, so that slow workers stop their tasks */
  final val EndedQueriesKept = 64

  /** The consumer id of task `task` of `stage` */
  def consumerId(stage: Int, task: Int): String = s"${stage}.${task}"

  private def replaced(query: String): WvletLangException = StatusCode
    .QUERY_CANCELLED
    .newException(s"Another server goes on with query ${query}")

  private def alreadyEnded(query: String): WvletLangException = StatusCode
    .QUERY_EXECUTION_FAILURE
    .newException(s"Query ${query} had ended, and its result was not stored")

  /** The journal record of a durable query's plan, and the folder of its decisions */
  final val PlanRecord      = "plan"
  final val DecisionRecords = "decision"

  // A write as its query started: the number of its first attempt, its target, and its sink
  private def writeWrite(
      out: java.io.DataOutputStream,
      first: Int,
      target: String,
      sink: Array[Byte]
  ): Unit =
    out.writeInt(first)
    out.writeUTF(target)
    out.writeInt(sink.length)
    out.write(sink)

  private def readWrite(in: java.io.DataInputStream): (Int, String, Array[Byte]) =
    (in.readInt(), in.readUTF(), in.readNBytes(in.readInt()))

  private def writeDecision(out: java.io.DataOutputStream, d: WriteDecision): Unit =
    d match
      case WriteDecision.Publish(base) =>
        out.writeBoolean(true)
        out.writeLong(base)
      case WriteDecision.Fail =>
        out.writeBoolean(false)

  private def readDecision(in: java.io.DataInputStream): WriteDecision =
    if in.readBoolean() then
      WriteDecision.Publish(in.readLong())
    else
      WriteDecision.Fail

  /**
    * `plan` as a journal record, unless a stage can't be journaled (it runs only in this process,
    * or its output has no codec yet): such a query can't resume
    */
  def journaled(plan: ClusterPlan): Option[Array[Byte]] =
    if plan.processBound.nonEmpty then
      None
    else
      try
        Some(ClusterWire.write(ClusterWire.writePlan(_, plan)))
      catch
        case e: WvletLangException if e.statusCode == StatusCode.NOT_IMPLEMENTED =>
          None

  def writeAssignment(out: java.io.DataOutputStream, a: Option[BucketAssignment]): Unit =
    out.writeBoolean(a.isDefined)
    a.foreach { a =>
      out.writeInt(a.assign.size)
      a.assign.foreach(ClusterWire.writeInts(out, _))
      out.writeInt(a.splitInput.getOrElse(-1))
    }

  def readAssignment(in: java.io.DataInputStream): Option[BucketAssignment] =
    Option.when(in.readBoolean()) {
      val assign = IndexedSeq.fill(WireInput.count(in))(ClusterWire.readInts(in))
      val split  = in.readInt()
      BucketAssignment(assign, Option.when(split >= 0)(split))
    }

end ClusterCoordinator
