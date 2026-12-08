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
import wvlet.lang.engine.exec.MemoryContext
import wvlet.lang.engine.exec.QueryToken
import wvlet.lang.engine.runtime.RuntimePlan
import wvlet.lang.engine.vector.*
import wvlet.uni.log.LogSupport

import java.util.concurrent.atomic.AtomicLong
import scala.collection.mutable

/**
  * How a [[LocalCluster]] runs queries: `workers` worker engines with `slots` task threads each,
  * `pageRows` rows per exchange page, scans cut into chunks of `chunkRows` rows (to spread small
  * test tables over tasks), worker heartbeats every `heartbeatMillis` and a worker lost after
  * `leaseMillis` without one, `taskAttempts` attempts per task and `queryAttempts` per query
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
    spillAfterMillis: Long = 1_000
):
  require(workers > 0 && slots > 0, s"A cluster needs a worker slot: ${workers} x ${slots}")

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

end ClusterOptions

/**
  * A distributed query planned for a [[LocalCluster]]: its stages, each stage's fragment as bytes,
  * the local objects those bytes refer to, and, for each stage whose fragment can't leave this
  * process, why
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

/** What a cluster did, for tests and logs */
final class ClusterStats:
  val queries       = AtomicLong()
  val queryRetries  = AtomicLong()
  val tasks         = AtomicLong()
  val taskRetries   = AtomicLong()
  val lostWorkers   = AtomicLong()
  val processBound  = AtomicLong()
  val stagesPlanned = AtomicLong()

/**
  * An in-process cluster (milestone D3 of `design/distributed.md`): a coordinator cuts each query
  * into stages ([[StageCutter]]) and schedules every task of every stage at once, producers first;
  * `options.workers` worker engines pull tasks with a lease kept by heartbeats. A task decodes its
  * stage's fragment ([[FragmentCodec]]), binds it to its slice and buckets ([[TaskBinder]]), runs
  * it on its worker's engine, and writes its rows through an [[ExchangeSink]] into its attempt's
  * [[ExchangeBuffer]], which consumers pull from with [[ExchangeReader]]s. Exchanges are at
  * durability `none`: pages live in memory and are released by acknowledgements.
  *
  * A lost worker (no heartbeat for `leaseMillis`) loses its attempts. A replayable task without
  * exchange inputs runs again, and its consumers skip the pages they already read; any other loss
  * runs the query again, up to `queryAttempts` times.
  *
  * `engine` gives the optimizer toggles of the cut and of the workers' engines.
  */
class LocalCluster(engine: WvletEngine, val options: ClusterOptions = ClusterOptions())
    extends AutoCloseable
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
  private val querySeq = AtomicLong()
  @volatile
  private var closed = false

  // Test hook: runs on the worker thread as a task attempt starts
  @volatile
  private var onTaskStart: (Int, Int, Int, Int) => Unit = (_, _, _, _) => ()

  private val workers = IndexedSeq.tabulate(options.workers)(i => Worker(i))

  private val monitor = Thread(() => monitorLoop(), "wvlet-cluster-monitor")
  monitor.setDaemon(true)
  monitor.start()
  workers.foreach(_.start())

  /** The stages of `plan`, with each stage's fragment encoded */
  def prepare(plan: RuntimePlan): ClusterPlan =
    val stages = StageCutter(cutOptions).cut(plan)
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

  /** Stop worker `i`'s heartbeats and task threads, as if its process died (for tests) */
  def killWorker(i: Int): Unit = workers(i).kill()

  /** Call `f(stage, task, attempt, worker)` on the worker thread as each task attempt starts */
  def setOnTaskStart(f: (Int, Int, Int, Int) => Unit): Unit = onTaskStart = f

  def close(): Unit =
    closed = true
    lock.synchronized {
      runs.foreach(
        _.fail(StatusCode.QUERY_CANCELLED.newException("The cluster closed"), retry = false)
      )
      lock.notifyAll()
    }
    workers.foreach(_.kill())
    monitor.interrupt()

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
    lock.notifyAll()
  }

  /** A failure after which the query runs again */
  private class RetryQuery(msg: String, cause: Throwable = null) extends Exception(msg, cause)

  /** The worker thread's task was stopped (its worker was killed, or its query ended) */
  private class Stopped extends Exception("stopped", null, false, false)

  private case class Pending(run: QueryRun, stage: Int, task: Int)

  // A queued task that reads no exchange, so it never waits for another task
  private def isLeaf(p: Pending): Boolean = p.run.plan.stages.stages(p.stage).inputs.isEmpty

  /** One attempt of a task: its output buffer, on a worker */
  private final class Attempt(
      val run: QueryRun,
      val stage: Int,
      val task: Int,
      val number: Int,
      val worker: Worker,
      val buffer: ExchangeBuffer
  ):
    @volatile
    var lost = false

  private final class TaskState:
    var attempts = 0
    // The attempt consumers read: the latest one
    var current: Attempt = null
    // The committed attempt (-1: none). Under `none` the marker lives here, in the coordinator's
    // memory; it is cleared when the committed attempt's pages are lost with its worker
    var committed = -1

  private final class QueryRun(val id: String, val plan: ClusterPlan):
    private val stages                 = plan.stages
    val tasks: Array[Array[TaskState]] =
      stages.stages.map(s => Array.fill(s.tasks)(TaskState())).toArray

    @volatile
    private var failure: Throwable = null

    @volatile
    private var retry = false

    @volatile
    private var resultRead = false

    private val progress = AtomicLong()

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

    /** Pages were added or an attempt changed */
    def signal(): Unit =
      progress.incrementAndGet()
      lock.synchronized(lock.notifyAll())

    /** Wait for progress, failing when the query or `worker` stopped */
    def awaitProgress(worker: Option[Worker]): Unit =
      val seen = progress.get()
      lock.synchronized {
        if progress.get() == seen && failure == null then
          lock.wait(options.heartbeatMillis)
      }
      worker.foreach(w =>
        if !w.alive then
          throw Stopped()
      )
      check()

    /** Whether a consumer may still read pages of `stage` */
    def needs(stage: Int): Boolean =
      stages.consumerOf(stage) match
        case None =>
          !resultRead
        case Some((c, _)) =>
          !tasks(c.id).forall(_.committed >= 0)

    /** The consumer id of task `task` of `stage` */
    def consumer(stage: Int, task: Int): String = s"${stage}.${task}"

    /** The consumers that read each bucket of `stage`'s output */
    def readers(stage: Int): IndexedSeq[Set[String]] =
      val s = stages.stages(stage)
      val b = s.output.buckets
      stages.consumerOf(stage) match
        case None =>
          IndexedSeq.fill(b)(Set("coordinator"))
        case Some((c, mode)) =>
          IndexedSeq.tabulate(b) { bucket =>
            (0 until c.tasks)
              .filter(t => mode.buckets(t, c.tasks, b).contains(bucket))
              .map(consumer(c.id, _))
              .toSet
          }

    /**
      * Where `consumer` fetches the pages of a producer task: its current attempt. While the task
      * has no live attempt (it runs again after a lost worker), the consumer's `worker` runs queued
      * tasks that read no exchange, so that consumers holding every slot don't starve them
      */
    def producers(consumer: String, worker: Option[Worker]): ExchangeProducers =
      (task: ProducerTask) =>
        val ts         = tasks(task.stage)(task.task)
        var a: Attempt = null
        while a == null do
          check()
          worker.foreach(w =>
            if !w.alive then
              throw Stopped()
          )
          a = lock.synchronized {
            val c = ts.current
            if c != null && !c.lost then
              c
            else
              if !worker.exists(_ => queue.exists(isLeaf)) then
                lock.wait(options.heartbeatMillis)
              null
          }
          if a == null then
            worker.foreach(_.helpLeaf())
        new PageFetcher:
          def fetch(bucket: Int, token: Long, maxBytes: Long): FetchResult =
            if a.lost then
              FetchResult.UnknownAttempt
            else
              a.buffer.fetch(consumer, bucket, token, maxBytes)

          override def done(): Unit =
            if !a.lost then
              a.buffer.finishReader(consumer)

    /** The task slice of task `task` of `stage` */
    def slice(stage: Int, task: Int, worker: Worker): TaskSlice =
      val s      = stages.stages(stage)
      val inputs =
        s.inputs
          .map { in =>
            val p = stages.stages(in.stage)
            in.stage -> (
              IndexedSeq.tabulate(p.tasks)(ProducerTask(id, in.stage, _)),
              in.mode.buckets(task, s.tasks, p.output.buckets)
            )
          }
          .toMap
      TaskSlice(
        task,
        s.tasks,
        inputs,
        producers(consumer(stage, task), Some(worker)),
        () => awaitProgress(Some(worker)),
        options.chunkRows
      )

    /** Read the root stage's rows, in task order */
    def readResult(): IndexedSeq[Batch] =
      val root   = stages.root
      val reader = ExchangeReader(
        root.plan.schema,
        IndexedSeq.tabulate(root.tasks)(ProducerTask(id, root.id, _)),
        IndexedSeq(0),
        producers("coordinator", None),
        idle = () => awaitProgress(None)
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

  /**
    * A worker: an engine with `options.slots` task threads that lease tasks, and a heartbeat. A
    * killed worker's threads stop at their next check, as if its process died
    */
  private final class Worker(val index: Int):
    @volatile
    var alive = true

    @volatile
    var lastHeartbeat = System.currentTimeMillis()

    @volatile
    var reportedLost = false

    val engine: WvletEngine = LocalCluster.this.engine.noAccelerator()
    private val threads     =
      IndexedSeq.tabulate(options.slots) { i =>
        val t = Thread(() => loop(), s"wvlet-worker-${index}-${i}")
        t.setDaemon(true)
        t
      }

    private val heartbeat = Thread(
      () =>
        try
          while alive && !closed do
            lastHeartbeat = System.currentTimeMillis()
            Thread.sleep(options.heartbeatMillis)
        catch
          case _: InterruptedException =>
            ()
      ,
      s"wvlet-worker-${index}-heartbeat"
    )

    heartbeat.setDaemon(true)

    def start(): Unit =
      heartbeat.start()
      threads.foreach(_.start())

    def kill(): Unit =
      alive = false
      lock.synchronized(lock.notifyAll())

    private def loop(): Unit =
      while alive && !closed do
        lease().foreach(run)

    /** Run a queued task that reads no exchange on this thread, if there is one */
    def helpLeaf(): Unit = lease(isLeaf, waiting = false).foreach(run)

    private def lease(
        pick: Pending => Boolean = _ => true,
        waiting: Boolean = true
    ): Option[Attempt] = lock.synchronized {
      if waiting && queue.isEmpty then
        lock.wait(options.heartbeatMillis)
      val i = queue.indexWhere(pick)
      if !alive || i < 0 then
        None
      else
        val p  = queue.remove(i)
        val ts = p.run.tasks(p.stage)(p.task)
        ts.attempts += 1
        val stage  = p.run.plan.stages.stages(p.stage)
        val buffer = ExchangeBuffer(
          ProducerTask(p.run.id, p.stage, p.task),
          stage.output.buckets,
          ExchangeDurability.None,
          null,
          options.bufferBytes,
          options.spillAfterMillis
        )
        p.run.readers(p.stage).zipWithIndex.foreach((r, b) => buffer.setReaders(b, r))
        val a = Attempt(p.run, p.stage, p.task, ts.attempts, this, buffer)
        ts.current = a
        stats.tasks.incrementAndGet()
        lock.notifyAll()
        Some(a)
    }

    private def run(a: Attempt): Unit =
      val q = a.run
      try
        onTaskStart(a.stage, a.task, a.number, index)
        val stage = q.plan.stages.stages(a.stage)
        val plan  = TaskBinder.bind(
          FragmentCodec.decode(q.plan.fragments(a.stage), q.plan.locals),
          q.slice(a.stage, a.task, this)
        )
        runPlan(a, stage, plan)
        if !alive then
          throw Stopped()
        lock.synchronized {
          if !a.lost then
            val ts = q.tasks(a.stage)(a.task)
            // The first commit wins; a later attempt's output is abandoned
            if ts.committed < 0 then
              ts.committed = a.number
          lock.notifyAll()
        }
        q.signal()
      catch
        case _: Stopped =>
          ()
        case e: RetryQuery =>
          q.fail(e, retry = true)
        case e: Throwable if q.isDone =>
          debug(s"Task ${a.stage}.${a.task} of ${q.id} stopped after the query ended: ${e}")
        case e: Throwable =>
          q.fail(e, retry = false)

    end run

    private def runPlan(a: Attempt, stage: QueryStage, plan: RuntimePlan): Unit = engine.asQuery {
      QueryToken.asQuery { token =>
        val memory = engine.newQueryMemory()
        try
          MemoryContext.withCurrent(memory) {
            val op = engine.fragmentOperator(plan)
            try
              val sink = ExchangeSink(op.schema, stage.output, a.buffer, options.pageRows)
              var b    = op.next()
              while b != null do
                if !alive then
                  throw Stopped()
                a.run.check()
                sink.add(b)
                a.run.signal()
                b = op.next()
              sink.finish()
            catch
              case e: Throwable =>
                token.abandon()
                memory.abandon()
                throw e
            finally
              QueryToken.closing(token)(op.close())
          }
        finally memory.close()
      }
    }

  end Worker

  private def monitorLoop(): Unit =
    try
      while !closed do
        Thread.sleep(options.heartbeatMillis)
        val now = System.currentTimeMillis()
        workers
          .filter(w => !w.reportedLost && now - w.lastHeartbeat > options.leaseMillis)
          .foreach(workerLost)
    catch
      case _: InterruptedException =>
        ()

  /**
    * Every attempt of worker `w` is lost: a task whose output some consumer still needs runs again
    * when it is replayable and reads no exchange (its consumers skip the pages they read), and
    * otherwise the query runs again
    */
  private def workerLost(w: Worker): Unit = lock.synchronized {
    w.reportedLost = true
    stats.lostWorkers.incrementAndGet()
    warn(s"Worker ${w.index} is lost")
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
            StatusCode.QUERY_EXECUTION_FAILURE.newException(s"Worker ${w.index} was lost"),
            retry = true
          )
    lock.notifyAll()
  }

end LocalCluster
