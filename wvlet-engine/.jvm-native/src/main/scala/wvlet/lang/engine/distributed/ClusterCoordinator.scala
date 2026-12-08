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

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.engine.WvletEngine
import wvlet.lang.engine.runtime.RuntimePlan
import wvlet.lang.engine.vector.*
import wvlet.uni.log.LogSupport

import java.util.concurrent.atomic.AtomicLong
import scala.collection.mutable

/**
  * How a cluster runs queries: `workers` worker engines with `slots` task threads each, `pageRows`
  * rows per exchange page, scans cut into chunks of `chunkRows` rows (to spread small test tables
  * over tasks), worker heartbeats every `heartbeatMillis` and a worker lost after `leaseMillis`
  * without one, `taskAttempts` attempts per task and `queryAttempts` per query. `workerThreads`
  * gives each worker a pool of its own of that many threads for its operators (by default the
  * process's shared pool), as a worker process would have
  */
final case class ClusterOptions(
    workers: Int = 2,
    slots: Int = 2,
    tasks: Int = 4,
    buckets: Int = 16,
    broadcastRows: Double = 100_000,
    pageRows: Int = ExchangeSink.DefaultPageRows,
    chunkRows: Option[Int] = None,
    heartbeatMillis: Long = 100,
    leaseMillis: Long = 10_000,
    taskAttempts: Int = 3,
    queryAttempts: Int = 2,
    bufferBytes: Long = 256L << 20,
    spillAfterMillis: Long = 1_000,
    workerThreads: Option[Int] = None
):
  require(workers > 0 && slots > 0, s"A cluster needs a worker slot: ${workers} x ${slots}")
  require(workerThreads.forall(_ > 0), s"A worker needs a thread: ${workerThreads}")

  def withWorkers(n: Int): ClusterOptions             = copy(workers = n)
  def withSlots(n: Int): ClusterOptions               = copy(slots = n)
  def withTasks(n: Int): ClusterOptions               = copy(tasks = n)
  def withBuckets(n: Int): ClusterOptions             = copy(buckets = n)
  def withBroadcastRows(rows: Double): ClusterOptions = copy(broadcastRows = rows)
  def withPageRows(n: Int): ClusterOptions            = copy(pageRows = n)
  def withChunkRows(n: Int): ClusterOptions           = copy(chunkRows = Some(n))
  def noChunkRows(): ClusterOptions                   = copy(chunkRows = None)
  def withHeartbeatMillis(ms: Long): ClusterOptions   = copy(heartbeatMillis = ms)
  def withLeaseMillis(ms: Long): ClusterOptions       = copy(leaseMillis = ms)
  def withTaskAttempts(n: Int): ClusterOptions        = copy(taskAttempts = n)
  def withQueryAttempts(n: Int): ClusterOptions       = copy(queryAttempts = n)
  def withBufferBytes(n: Long): ClusterOptions        = copy(bufferBytes = n)
  def withSpillAfterMillis(ms: Long): ClusterOptions  = copy(spillAfterMillis = ms)
  def withWorkerThreads(n: Int): ClusterOptions       = copy(workerThreads = Some(n))
  def noWorkerThreads(): ClusterOptions               = copy(workerThreads = None)

end ClusterOptions

/**
  * A distributed query planned for a cluster: its stages, each stage's fragment as bytes, the local
  * objects those bytes refer to, and, for each stage whose fragment can't leave this process, why
  */
final class ClusterPlan(
    val stages: StagePlan,
    val fragments: IndexedSeq[Array[Byte]],
    val locals: LocalTable,
    val processBound: Map[Int, String]
):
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
  val processBound        = AtomicLong()
  val stagesPlanned       = AtomicLong()
  val pages               = AtomicLong()
  val pageRows            = AtomicLong()
  val pageBytes           = AtomicLong()
  val fragmentEncodeNanos = AtomicLong()
  val resultRows          = AtomicLong()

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
    "result_rows"           -> resultRows.get
  )

end ClusterStats

/** A cluster that runs planned distributed queries ([[ClusterAccelerator]]'s target) */
trait QueryCluster:
  /** The stages of `plan`, with each stage's fragment encoded */
  def prepare(plan: RuntimePlan): ClusterPlan

  /** Run a planned query and return its rows */
  def execute(plan: ClusterPlan): IndexedSeq[Batch]

  /**
    * Counters by name, for benchmarks: monotonic except those ending in `peak_bytes`. Empty for a
    * cluster that keeps none
    */
  def counters: Seq[(String, Long)] = Nil

  /** Whether this cluster can run `plan`; the planner runs it on the local engine otherwise */
  def accepts(plan: ClusterPlan): Boolean = true

/**
  * The coordinator of a cluster (`design/distributed.md`): cuts each query into stages
  * ([[StageCutter]]) and queues every task of every stage at once, producers first. Workers lease
  * tasks through [[CoordinatorApi]] and keep their leases by heartbeats; each worker holds its
  * attempts' output buffers, and consumers (worker tasks, and this coordinator reading the result)
  * fetch pages through `transport` from the attempt [[locate]] names.
  *
  * The commit marker of a task lives here (durability `none`): the first attempt to complete wins.
  * A worker without a heartbeat for `leaseMillis` is lost with its attempts: a replayable task
  * without exchange inputs runs again, and its consumers skip the pages they already read; any
  * other loss runs the query again, up to `queryAttempts` times.
  *
  * `engine` gives the optimizer toggles of the cut.
  */
class ClusterCoordinator(
    engine: WvletEngine,
    val options: ClusterOptions,
    transport: => PageTransport
) extends QueryCluster
    with CoordinatorApi
    with AutoCloseable
    with LogSupport:

  val stats = ClusterStats()

  private val cutOptions = CutOptions
    .of(engine.optimizer)
    .withTasks(options.tasks)
    .withBuckets(options.buckets)
    .withBroadcastRows(options.broadcastRows)

  private val lock     = Object()
  private val queue    = mutable.ArrayBuffer.empty[Pending]
  private val runs     = mutable.LinkedHashSet.empty[QueryRun]
  private val workers  = mutable.LinkedHashMap.empty[String, WorkerState]
  private val ended    = mutable.LinkedHashSet.empty[String]
  private val querySeq = AtomicLong()
  @volatile
  private var closed = false

  private val monitor = Thread(() => monitorLoop(), "wvlet-cluster-monitor")
  monitor.setDaemon(true)
  monitor.start()

  def prepare(plan: RuntimePlan): ClusterPlan =
    val stages = StageCutter(cutOptions).cut(plan)
    val start  = System.nanoTime()
    val locals = LocalObjects.table()
    val bound  = mutable.Map.empty[Int, String]
    val bytes  = stages
      .stages
      .map { s =>
        try
          FragmentCodec.encode(s.plan, LocalObjects.none)
        catch
          case e: WvletLangException if e.statusCode == StatusCode.NOT_IMPLEMENTED =>
            bound(s.id) = e.getMessage
            FragmentCodec.encode(s.plan, locals)
      }
    stats.fragmentEncodeNanos.addAndGet(System.nanoTime() - start)
    stats.stagesPlanned.addAndGet(stages.stages.size)
    stats.processBound.addAndGet(bound.size)
    ClusterPlan(stages, bytes, locals, bound.toMap)

  /** Run a planned query and return its rows, running it again after a retryable failure */
  def execute(plan: ClusterPlan): IndexedSeq[Batch] =
    stats.queries.incrementAndGet()
    var attempt = 1
    var result  = Option.empty[IndexedSeq[Batch]]
    while result.isEmpty do
      val run = start(plan)
      try
        result = Some(run.readResult())
        stats.resultRows.addAndGet(result.get.map(_.size.toLong).sum)
      catch
        case e: RetryQuery if attempt < options.queryAttempts =>
          warn(s"Running query ${run.id} again: ${e.getMessage}")
          stats.queryRetries.incrementAndGet()
          attempt += 1
        case e: RetryQuery =>
          throw StatusCode
            .QUERY_EXECUTION_FAILURE
            .newException(s"The distributed query failed ${attempt} times: ${e.getMessage}", e)
      finally
        finish(run)
    result.get

  def close(): Unit =
    closed = true
    lock.synchronized {
      runs.foreach(
        _.fail(StatusCode.QUERY_CANCELLED.newException("The cluster closed"), retry = false)
      )
      lock.notifyAll()
    }
    monitor.interrupt()

  // CoordinatorApi

  def register(worker: WorkerInfo): Unit = lock.synchronized {
    workers(worker.id) = WorkerState(worker)
    lock.notifyAll()
  }

  def heartbeat(worker: String): HeartbeatReply = lock.synchronized {
    // Ended queries, and failed ones whose tasks may still run
    val stop = ended.toSet ++ runs.filter(_.isDone).map(_.id)
    workers.get(worker) match
      case Some(w) if !w.lost =>
        w.lastHeartbeat = System.currentTimeMillis()
        HeartbeatReply(stop)
      case _ =>
        // A lost worker's attempts were given to others: it registers again before leasing
        HeartbeatReply(stop, known = false)
  }

  def lease(worker: String, leafOnly: Boolean, waitMillis: Long): Option[TaskLease] = lock
    .synchronized {
      val pick: Pending => Boolean =
        if leafOnly then
          isLeaf
        else
          _ => true
      def leasable = !closed && workers.get(worker).exists(!_.lost) && queue.exists(pick)
      if waitMillis > 0 && !leasable then
        lock.wait(waitMillis)
      val w = workers.get(worker).filter(!_.lost)
      val i = queue.indexWhere(pick)
      if closed || w.isEmpty || i < 0 then
        None
      else
        val p = queue.remove(i)
        val l = p.run.newAttempt(p.stage, p.task, w.get)
        stats.tasks.incrementAndGet()
        lock.notifyAll()
        Some(l)
    }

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

  def complete(worker: String, attempt: AttemptId, bucketStats: IndexedSeq[BucketStats]): Unit =
    lock.synchronized {
      runs
        .find(_.id == attempt.query)
        .foreach { run =>
          val ts = run.tasks(attempt.stage)(attempt.task)
          ts.attemptOf(attempt.attempt)
            .foreach { a =>
              // The first commit wins; a later attempt's output is abandoned
              if !a.lost && ts.committed < 0 then
                ts.committed = a.number
                ts.stats = bucketStats
                bucketStats.foreach { b =>
                  stats.pages.addAndGet(b.pages)
                  stats.pageRows.addAndGet(b.rows)
                  stats.pageBytes.addAndGet(b.bytes)
                }
            }
        }
      lock.notifyAll()
    }

  def fail(worker: String, attempt: AttemptId, error: Throwable, retry: Boolean): Unit = lock
    .synchronized(runs.find(_.id == attempt.query))
    .foreach(_.fail(error, retry))

  // The coordinator

  private def start(plan: ClusterPlan): QueryRun =
    val run = QueryRun(s"q${querySeq.incrementAndGet()}", plan)
    lock.synchronized {
      if closed then
        throw StatusCode.QUERY_CANCELLED.newException("The cluster is closed")
      runs += run
      // Producers first: a consumer is leased only after every task it reads was
      for
        s <- plan.stages.stages
        t <- 0 until s.tasks
      do
        queue += Pending(run, s.id, t)
      lock.notifyAll()
    }
    run

  private def finish(run: QueryRun): Unit = lock.synchronized {
    if !run.isDone then
      run.fail(StatusCode.QUERY_CANCELLED.newException(s"Query ${run.id} ended"), retry = false)
    runs -= run
    queue.filterInPlace(_.run ne run)
    ended += run.id
    while ended.size > ClusterCoordinator.EndedQueriesKept do
      ended -= ended.head
    lock.notifyAll()
  }

  /** A failure after which the query runs again */
  private class RetryQuery(msg: String, cause: Throwable = null) extends Exception(msg, cause)

  private case class Pending(run: QueryRun, stage: Int, task: Int)

  // A queued task that reads no exchange, so it never waits for another task
  private def isLeaf(p: Pending): Boolean = p.run.plan.stages.stages(p.stage).inputs.isEmpty

  private final class WorkerState(val info: WorkerInfo):
    @volatile
    var lastHeartbeat = System.currentTimeMillis()

    var lost = false

  /** One attempt of a task, on a worker */
  private final class Attempt(val number: Int, val worker: WorkerState):
    var lost = false

  private final class TaskState:
    var attempts = 0
    // The attempt consumers read: the latest one
    var current: Attempt = null
    // The committed attempt (-1: none), and its statistics per bucket. Under `none` the marker
    // lives here, in the coordinator's memory; it is cleared when the committed attempt's pages
    // are lost with its worker
    var committed                      = -1
    var stats: IndexedSeq[BucketStats] = IndexedSeq.empty

    def attemptOf(n: Int): Option[Attempt] = Option(current).filter(_.number == n)

  private final class QueryRun(val id: String, val plan: ClusterPlan):
    private def stages                 = plan.stages
    val tasks: Array[Array[TaskState]] =
      stages.stages.map(s => Array.fill(s.tasks)(TaskState())).toArray

    @volatile
    private var failure: Throwable = null

    @volatile
    private var retry = false

    @volatile
    private var resultRead = false

    def isDone: Boolean = failure != null || resultRead

    def fail(e: Throwable, retry: Boolean): Unit = lock.synchronized {
      if failure == null then
        failure = e
        this.retry = retry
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
      stages.consumerOf(stage) match
        case None =>
          !resultRead
        case Some((c, _)) =>
          !tasks(c.id).forall(_.committed >= 0)

    /** The consumers that read each bucket of `stage`'s output */
    def readers(stage: Int): IndexedSeq[Set[String]] =
      val s = stages.stages(stage)
      val b = s.output.buckets
      stages.consumerOf(stage) match
        case None =>
          IndexedSeq.fill(b)(Set(ClusterCoordinator.ResultConsumer))
        case Some((c, mode)) =>
          IndexedSeq.tabulate(b) { bucket =>
            (0 until c.tasks)
              .filter(t => mode.buckets(t, c.tasks, b).contains(bucket))
              .map(ClusterCoordinator.consumerId(c.id, _))
              .toSet
          }

    /** The (producer task, bucket) streams task `task` of `stage` reads from each producer stage */
    def inputs(stage: Int, task: Int): Map[Int, IndexedSeq[(Int, Int)]] = Replanner
      .streamsOf(stages, stages.stages(stage), task, id, None)
      .map((s, xs) => s -> xs.map((t, b) => (t.task, b)))

    /** A new attempt of task `task` of `stage` on worker `w`. Called with the lock held */
    def newAttempt(stage: Int, task: Int, w: WorkerState): TaskLease =
      val ts = tasks(stage)(task)
      ts.attempts += 1
      ts.current = Attempt(ts.attempts, w)
      val s = stages.stages(stage)
      TaskLease(
        AttemptId(id, stage, task, ts.attempts),
        plan.fragments(stage),
        plan.locals,
        s.tasks,
        s.output,
        inputs(stage, task),
        readers(stage),
        ExchangeDurability.None,
        options.pageRows,
        options.chunkRows
      )

    /** Where `task`'s pages are now. Called with the lock held */
    def location(task: ProducerTask, avoid: Int): ProducerLocation =
      if failure != null then
        ProducerLocation.Stopped(failure.getMessage, retry)
      else
        val c = tasks(task.stage)(task.task).current
        if c != null && !c.lost && c.number != avoid then
          ProducerLocation.At(c.worker.info, c.number)
        else
          ProducerLocation.Wait

    /** Read the root stage's rows, in task order */
    def readResult(): IndexedSeq[Batch] =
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
          check = () => check()
        ),
        idle = () => check()
      )
      try
        val rows = reader.batches.toIndexedSeq
        check()
        resultRead = true
        rows
      catch
        case e: WvletLangException
            if e.statusCode == StatusCode.QUERY_EXECUTION_FAILURE && failure == null =>
          // A page released under `none` (a consumer attempt ran again)
          throw RetryQuery(e.getMessage, e)
      finally
        reader.close()

  end QueryRun

  private def monitorLoop(): Unit =
    try
      while !closed do
        Thread.sleep(options.heartbeatMillis)
        val now  = System.currentTimeMillis()
        val lost = lock.synchronized(
          workers.values.filter(w => !w.lost && now - w.lastHeartbeat > options.leaseMillis).toSeq
        )
        lost.foreach(workerLost)
    catch
      case _: InterruptedException =>
        ()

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
      s <- run.plan.stages.stages
      t <- 0 until s.tasks
    do
      val ts = run.tasks(s.id)(t)
      val a  = ts.current
      if a != null && (a.worker eq w) && !a.lost && run.needs(s.id) then
        a.lost = true
        if ts.committed == a.number then
          ts.committed = -1
        if s.replayable && s.inputs.isEmpty && ts.attempts < options.taskAttempts then
          stats.taskRetries.incrementAndGet()
          queue.insert(0, Pending(run, s.id, t))
        else
          run.fail(
            StatusCode.QUERY_EXECUTION_FAILURE.newException(s"Worker ${w.info.id} was lost"),
            retry = true
          )
    lock.notifyAll()
  }

end ClusterCoordinator

object ClusterCoordinator:
  /** The consumer id of the coordinator reading the root stage */
  final val ResultConsumer = "coordinator"

  /** How many ended queries heartbeats keep naming, so that slow workers stop their tasks */
  final val EndedQueriesKept = 64

  /** The consumer id of task `task` of `stage` */
  def consumerId(stage: Int, task: Int): String = s"${stage}.${task}"
