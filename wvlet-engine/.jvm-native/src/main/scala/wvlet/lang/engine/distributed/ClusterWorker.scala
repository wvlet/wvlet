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

import wvlet.lang.compiler.query.QueryResources
import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.engine.exec.EndedUsage
import wvlet.lang.engine.WvletEngine
import wvlet.lang.engine.catalog.ObjectDatabase
import wvlet.lang.engine.catalog.SourceDescriptor
import wvlet.lang.engine.catalog.TableSource
import wvlet.lang.engine.exec.MemoryContext
import wvlet.lang.engine.exec.QueryToken
import wvlet.lang.engine.exec.SharedMemoryLimit
import wvlet.lang.engine.exec.SpillCompat
import wvlet.lang.engine.exec.TaskRunner
import wvlet.lang.engine.exec.ThreadPoolRunner
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.runtime.RuntimePlan
import wvlet.uni.log.LogSupport

import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicLong
import scala.jdk.CollectionConverters.*

/**
  * The output of one attempt on its worker: its [[ExchangeBuffer]], and fetches that wait for the
  * next page (the long poll of the pull protocol)
  */
final class AttemptOutput(
    val buffer: ExchangeBuffer,
    val spool: Option[ExchangeSpool] = None,
    durable: Boolean = false
):
  private val monitor = Object()

  /** Whether the worker dropped this attempt (its spool is deleted) */
  @volatile
  var dropped = false

  @volatile
  private var version = 0L

  /**
    * Delete the attempt's spool, unless it is `durable` output: that may be the task's committed
    * output, which the coordinator deletes with its query
    */
  def deleteSpool(): Unit =
    if !durable then
      spool.foreach(_.delete())

  /** Pages were added, the producer finished, or it stopped */
  def signal(): Unit = monitor.synchronized {
    version += 1
    monitor.notifyAll()
  }

  /**
    * [[ExchangeBuffer.fetch]], waiting up to `waitMillis` when no page is ready and the producer
    * hasn't finished
    */
  def fetch(
      consumer: String,
      bucket: Int,
      token: Long,
      maxBytes: Long,
      waitMillis: Long
  ): FetchResult =
    val seen = version
    buffer.fetch(consumer, bucket, token, maxBytes) match
      case FetchResult.Pages(pages, _, false) if pages.isEmpty && waitMillis > 0 =>
        monitor.synchronized {
          if version == seen then
            monitor.wait(waitMillis)
        }
        buffer.fetch(consumer, bucket, token, maxBytes)
      case r =>
        r

end AttemptOutput

/**
  * A worker of a cluster: `engine` with `options.taskSlots` task threads that lease tasks from
  * `coordinator`, and a heartbeat that keeps the leases. Each task decodes its stage's fragment
  * ([[FragmentCodec]]), binds it to its slice and buckets ([[TaskBinder]]), and writes its rows
  * through an [[ExchangeSink]] into its attempt's [[ExchangeBuffer]], which this worker holds and
  * serves ([[output]]). Exchange inputs are fetched through `transport` from the attempts the
  * coordinator names. Tasks of a query the coordinator reports ended stop, and their output is
  * dropped.
  *
  * With `distributed_exchange_spill`, the worker takes `memoryShare` of the engine's spill
  * threshold (its fraction of the process, 1 for a worker process): a quarter, or
  * `options.exchangeMemoryBytes`, for the pages its buffers hold ([[exchangeMemory]]), and the rest
  * split over its slots as each task's spill threshold. Once the buffers hold more than their
  * share, finished attempts' pages move to their spools under `spoolDir`, oldest attempt first, and
  * past `options.localSpoolBytes` of an attempt to `options.exchangeStore`.
  *
  * Under `durable`, every page is written behind to `options.exchangeStore`, and the attempt
  * commits there before it reports to the coordinator.
  */
class ClusterWorker(
    val info: WorkerInfo,
    engine: WvletEngine,
    coordinator: CoordinatorApi,
    transport: PageTransport,
    clusterOptions: ClusterOptions,
    spoolDir: Option[java.io.File] = None,
    memoryShare: Double = 1.0
) extends AutoCloseable
    with LogSupport:

  private val options = clusterOptions.resolved(engine.optimizer)

  private val spills = engine.optimizer.isEnabled(Optimization.DistributedExchangeSpill)

  private val sparseBlooms = engine.optimizer.isEnabled(Optimization.DistributedSparseBlooms)

  private val parallelReads = engine
    .optimizer
    .isEnabled(Optimization.DistributedParallelExchangeReads)

  private val scatter = engine.optimizer.isEnabled(Optimization.DistributedExchangeScatter)

  private val sharedSources =
    Option.when(engine.optimizer.isEnabled(Optimization.DistributedSharedTaskSources))(
      SharedSources(
        sharedPlanning = engine.optimizer.isEnabled(Optimization.DistributedSharedScanSplits),
        parallelFooters = engine.optimizer.isEnabled(Optimization.ParallelFolderFooters)
      )
    )

  // The Bloom filters fragments of each query name by id, fetched and decoded once per worker
  private val sharedBlooms = java.util.concurrent.ConcurrentHashMap[(String, Long), KeyBloom]()

  private def blooms(query: String): Long => KeyBloom =
    id =>
      val b = sharedBlooms.computeIfAbsent(
        (query, id),
        _ =>
          val bytes = coordinator.bloom(query, id)
          if bytes.isEmpty then
            throw TaskStopped()
          ClusterWire.read(bytes)(KeyBloom.read)
      )
      // The query may have been dropped while this fetched it
      if dropped.synchronized(dropped.contains(query)) then
        sharedBlooms.remove((query, id))
        throw TaskStopped()
      b

  // The file sources of a task of `query`
  private def sources(query: String): SourceDescriptor.Files => TableSource =
    sharedSources match
      case Some(s) =>
        s.open(query, _)
      case None =>
        SourceDescriptor.openFiles

  private val concurrentSpoolReads = engine
    .optimizer
    .isEnabled(Optimization.DistributedConcurrentSpoolReads)

  // This worker's share of the engine's spill threshold
  private val shareBytes: Long =
    val t = engine.querySpillThresholdBytes
    if t == Long.MaxValue then
      t
    else
      (t * memoryShare).toLong

  /** The page bytes this worker's buffers hold, against its share for them */
  val exchangeMemory: ExchangeMemory =
    if !spills then
      ExchangeMemory.Unlimited
    else
      ExchangeMemory(
        if shareBytes == Long.MaxValue then
          options.exchangeMemoryBytes.getOrElse(Long.MaxValue)
        else
          // At most half the share, so that operators keep the rest
          math.min(options.exchangeMemoryBytes.getOrElse(shareBytes / 4), shareBytes / 2)
        ,
        engine.memoryPool
      )

  // Each task's spill threshold: the worker's share without its exchange pages', over its slots
  private val taskSpillBytes: Option[Long] =
    Option.when(spills && shareBytes < Long.MaxValue)(
      math.max(1L, (shareBytes - exchangeMemory.limitBytes) / options.taskSlots)
    )

  // The most one query's tasks and buffered pages hold here, so that a query running alone, which the
  // coordinator's low-memory killer spares, can't exhaust the heap. Tasks spill well below it
  private val queryLimitBytes: Long =
    val heap = SpillCompat.maxHeapBytes
    if heap == Long.MaxValue then
      Long.MaxValue
    else
      math.max(1L, (heap * memoryShare * WorkerLoad.QueryShareOfHeap).toLong)

  // What each query holds here, until it ends
  private val queryMemory = ConcurrentHashMap[String, SharedMemoryLimit]()

  // Each attempt's buffer limit: at most its slot's part of the exchange share
  private val bufferLimit: Long =
    if spills && exchangeMemory.limitBytes < Long.MaxValue then
      math.min(options.bufferBytes, math.max(1L, exchangeMemory.limitBytes / options.taskSlots))
    else
      options.bufferBytes

  // Finished attempts whose pages may still be in memory, oldest first
  private val finished = java.util.ArrayDeque[AttemptOutput]()

  @volatile
  private var alive = true

  // Test hook: runs on the task thread as an attempt starts
  @volatile
  var onTaskStart: AttemptId => Unit = _ => ()

  /** Called when a task has written files, before any other process knows of them */
  @volatile
  var onFilesWritten: (AttemptId, Seq[WrittenFile]) => Unit = (_, _) => ()

  /** What this worker's tasks did, for benchmarks */
  val stats = WorkerStats()

  // A pool of the worker's own for its operators, as a worker process would have
  private val ownRunner          = options.workerThreads.filter(_ > 1).map(ThreadPoolRunner(_))
  private val runner: TaskRunner =
    options.workerThreads match
      case Some(1) =>
        TaskRunner.Sequential
      case _ =>
        ownRunner.getOrElse(TaskRunner.default)

  private val outputs = ConcurrentHashMap[AttemptId, AttemptOutput]()
  private val running = ConcurrentHashMap[AttemptId, RunningTask]()
  // Attempts this worker dropped (their query ended, or the coordinator declared it lost)
  // (the most recent ones only, as a worker serves many queries)
  private val dropped = java
    .util
    .Collections
    .newSetFromMap(
      new java.util.LinkedHashMap[String, java.lang.Boolean]:
        override def removeEldestEntry(e: java.util.Map.Entry[String, java.lang.Boolean]): Boolean =
          size() > ClusterWorker.DroppedKept
    )

  private val threads =
    IndexedSeq.tabulate(options.taskSlots) { i =>
      val t = Thread(() => loop(), s"wvlet-worker-${info.id}-${i}")
      t.setDaemon(true)
      t
    }

  private val heartbeat = Thread(() => heartbeatLoop(), s"wvlet-worker-${info.id}-heartbeat")
  heartbeat.setDaemon(true)

  def isAlive: Boolean = alive

  /** Page bytes this worker's attempts spilled to their spools */
  def spilledBytes: AtomicLong = stats.spilledBytes

  /** Attempts running here or holding output, for tests that check a cancelled query left none */
  def liveAttempts: Int = running.size + outputs.size

  /** Attempts whose threads may still write, also after [[kill]] (for tests) */
  private[distributed] def runningTasks: Int = running.size

  @volatile
  private var registration = WorkerRegistration(
    info,
    slots = options.taskSlots,
    threads = options.workerThreads.getOrElse(TaskRunner.default.parallelism)
  )

  // The options', or the one at the location the coordinator names
  @volatile
  private var exchangeStore: Option[ExchangeStore] = options.exchangeStore

  // The location this process couldn't use, when, and why. Heartbeats ask to join again much sooner
  // than an operator can change that
  private var refusedExchange = Option.empty[(ObjectDatabase, Long, Throwable)]

  private def openExchange(location: ObjectDatabase): ExchangeStore =
    val now = System.currentTimeMillis()
    refusedExchange.foreach { (l, at, e) =>
      if l == location && now - at < ClusterWorker.ExchangeRetryMillis then
        throw e
    }
    try
      val opened = ExchangeStore.open(location)
      opened.check(s"Worker ${info.id}")
      refusedExchange = None
      opened
    catch
      case e: WvletLangException =>
        refusedExchange = Some((location, now, e))
        throw e

  /**
    * Join the cluster, first opening the location of its exchanges with this process's own
    * credentials. Fails when they don't give access to it
    */
  private def join(): Unit =
    var location = coordinator.register(registration)
    // The coordinator may restart with another location in between
    while location != registration.exchange && alive do
      location match
        case Some(l) =>
          exchangeStore = Some(openExchange(l))
          registration = registration.withExchange(l)
        case None =>
          exchangeStore = options.exchangeStore
          registration = registration.noExchange()
      location = coordinator.register(registration)

  // A coordinator that is down fails every heartbeat and lease until it is back
  private val failures      = RepeatedFailure()
  private val leaseFailures = RepeatedFailure()

  /** Register with the coordinator and start leasing tasks */
  def start(): Unit =
    try
      join()
      lastContact = System.currentTimeMillis()
    catch
      case e: java.io.IOException =>
        // The heartbeat registers once the coordinator answers
        warn(s"Worker ${info.id} can't reach the coordinator yet: ${e}")
      case e: WvletLangException if e.statusCode == StatusCode.WORKER_UNREACHABLE =>
        warn(s"${e.getMessage}. Trying again")
    heartbeat.start()
    threads.foreach(_.start())

  /** Stop heartbeats and task threads, as if the process died */
  def kill(): Unit =
    alive = false
    running.values.asScala.foreach(_.stop())
    outputs.values.asScala.foreach(_.signal())
    ownRunner.foreach(_.shutdown())
    outputs
      .values
      .asScala
      .foreach { o =>
        o.dropped = true
        o.deleteSpool()
        o.buffer.discard()
      }
    finished.synchronized(finished.clear())

  def close(): Unit = kill()

  /**
    * Leave the cluster without disturbing its queries: take no new tasks, finish the running ones,
    * and serve their pages until the coordinator says no query needs them, for up to
    * `timeoutMillis`. Returns whether it got that far; the caller closes the worker either way. A
    * worker the coordinator no longer answers has nothing to wait for
    */
  def drain(timeoutMillis: Long): Boolean =
    val until = System.currentTimeMillis() + timeoutMillis
    wake.synchronized {
      draining = true
      wake.notifyAll()
      var left = timeoutMillis
      while !released && isConnected && left > 0 do
        wake.wait(math.min(left, options.heartbeatMillis))
        left = until - System.currentTimeMillis()
    }
    released

  /** Called when the coordinator released this worker without a [[drain]] here, maybe repeatedly */
  @volatile
  var onReleased: () => Unit = () => ()

  // Guards `draining` and `released`, and ends the heartbeat's sleep when they change
  private val wake = Object()

  @volatile
  private var draining = false

  @volatile
  private var released = false

  /**
    * The output of `attempt` to serve: Left(true) when this worker no longer has it (dropped, or
    * the worker stopped), Left(false) when it doesn't have it yet (the lease is on its way)
    */
  def output(attempt: AttemptId): Either[Boolean, AttemptOutput] =
    if !alive then
      Left(true)
    else
      Option(outputs.get(attempt)) match
        case Some(o) =>
          Right(o)
        case None =>
          Left(isDropped(attempt))

  private final class RunningTask(val lease: TaskLease, val queryMemory: SharedMemoryLimit):
    @volatile
    var stopped = false

    @volatile
    var memory: MemoryContext = MemoryContext.NoOp

    @volatile
    private var token: QueryToken = null

    /** End the task, also inside an operator that reads its whole input before its first batch */
    def stop(): Unit =
      stopped = true
      Option(token).foreach(_.abandon())

    /** Have [[stop]] stop the operators run under `t` */
    def runsAs(t: QueryToken): Unit =
      token = t
      check()

    def check(): Unit =
      if stopped || !alive then
        throw TaskStopped()

  private val leaseCalls = LeaseCalls()

  private def lease(leafOnly: Boolean, waitMillis: Long): Option[TaskLease] =
    leaseCalls.run(leafOnly)(coordinator.lease(info.id, leafOnly, waitMillis, _))

  private def loop(): Unit =
    while alive do
      try
        lease(leafOnly = false, options.heartbeatMillis).foreach(run)
      catch
        case e: Throwable if alive =>
          leaseFailures.report(s"Worker ${info.id} failed to lease a task: ${e}")(warn(_))
          Thread.sleep(math.max(options.heartbeatMillis, 1_000L))
        case _: Throwable =>
          ()

  /** Run a queued task that reads no exchange on this thread, if there is one */
  private def helpLeaf(): Boolean =
    lease(leafOnly = true, 0) match
      case Some(l) =>
        // Stopping the waiting task, maybe of another query, must not stop this one
        QueryToken.withCurrent(null)(run(l))
        true
      case None =>
        false

  private def heartbeatLoop(): Unit =
    // Whether the last reply may have been applied in part. The next one names ended queries again
    var again = false
    try
      while alive do
        val reported = draining
        try
          val reply = coordinator.heartbeat(info.id, load(), reported)
          if alive then
            reply.endedQueries.foreach(dropQuery(_, again))
            again = false
            reply.readers.foreach(setReaders)
            if reply.released then
              wake.synchronized {
                released = true
                wake.notifyAll()
              }
              if !draining then
                // The coordinator chose it to leave
                onReleased()
            if reply.known then
              lastContact = System.currentTimeMillis()
            else
              // Declared lost: every attempt here was given to another worker
              running.keys.asScala.foreach(a => dropAttempt(a))
              outputs.keys.asScala.foreach(a => dropAttempt(a))
              queryMemory.clear()
              // A coordinator that stopped may have said that a query ended which this one resumes
              forgetDroppedQueries()
              if draining then
                // Nothing here is needed anymore: `drain` ends
                lastContact = 0L
              else
                join()
                if lastContact == 0L then
                  info(s"Worker ${info.id} joined the cluster")
                else
                  warn(s"Worker ${info.id} was declared lost and registered again")
          end if
          failures.reset()
        catch
          case e: Exception if !e.isInstanceOf[InterruptedException] =>
            failures.report(s"Worker ${info.id} heartbeat failed: ${e}")(warn(_))
          // A query took the heap: without heartbeats the worker would be lost. Logging allocates
          case _: OutOfMemoryError =>
            again = true
        end try
        wake.synchronized {
          // Tell the coordinator about a drain at once
          if draining == reported then
            wake.wait(options.heartbeatMillis)
        }
    catch
      case _: InterruptedException =>
        ()
    end try

  end heartbeatLoop

  // When the coordinator last answered that it knows this worker (0: never)
  @volatile
  private var lastContact = 0L

  /** Whether the coordinator answered recently enough to count this worker as live */
  def isConnected: Boolean = alive && System.currentTimeMillis() - lastContact < options.leaseMillis

  /** This worker's metrics in the OpenMetrics format */
  def metrics: String =
    val l                                               = load()
    def one(v: Double): (Seq[(String, String)], Double) = Nil -> v
    def seconds(nanos: AtomicLong)                      = one(nanos.get() / 1e9)
    OpenMetrics()
      .gauge("wvlet_worker_info", "The worker's id and version")(
        Seq("worker" -> info.id, "version" -> registration.build) -> 1.0
      )
      .gauge("wvlet_worker_connected", "1 while the coordinator answers its heartbeats")(
        one(
          if isConnected then
            1.0
          else
            0.0
        )
      )
      .gauge("wvlet_worker_slots", "Tasks it runs at once")(one(registration.slots))
      .gauge("wvlet_worker_running_tasks", "Tasks running now")(one(running.size))
      .counter("wvlet_worker_tasks", "Tasks started")(one(stats.tasks.get().toDouble))
      .gauge("wvlet_worker_heap_used_bytes", "JVM heap in use")(one(l.heapUsedBytes.toDouble))
      .gauge("wvlet_worker_heap_max_bytes", "JVM heap limit")(one(l.heapMaxBytes.toDouble))
      .gauge("wvlet_worker_exchange_memory_bytes", "Task output held in memory for its readers")(
        one(l.exchangeBytes.toDouble)
      )
      .counter("wvlet_worker_spilled_bytes", "Task output written to the spool folder")(
        one(l.spilledBytes.toDouble)
      )
      .counter("wvlet_worker_exchange_write_seconds", "Task time partitioning and encoding output")(
        seconds(stats.sinkNanos)
      )
      .counter("wvlet_worker_exchange_wait_seconds", "Task time waiting for other tasks' output")(
        seconds(stats.fetchNanos)
      )
      .result

  end metrics

  private def load(): WorkerLoad =
    val rt    = Runtime.getRuntime
    val pages = outputs.asScala.toSeq.map((a, o) => a.query -> o.buffer.memoryBytes)
    val tasks = running.asScala.toSeq.map((a, t) => a.query -> t.memory.reservedBytes)
    val bytes = pages.map(_._2).sum
    stats.exchangePeakBytes.accumulateAndGet(bytes, math.max)
    WorkerLoad(
      rt.totalMemory() - rt.freeMemory(),
      rt.maxMemory(),
      bytes,
      spilledBytes.get(),
      (pages ++ tasks).groupMapReduce(_._1)(_._2)(_ + _).filter(_._2 > 0)
    )

  // Readers that came before their attempt's lease reached a task thread
  private val earlyReaders = ConcurrentHashMap[AttemptId, IndexedSeq[Set[String]]]()

  private def setReaders(a: AttemptId, readers: IndexedSeq[Set[String]]): Unit =
    if !isDropped(a) then
      earlyReaders.put(a, readers)
    Option(outputs.get(a)).foreach { o =>
      Option(earlyReaders.remove(a)).foreach(
        _.zipWithIndex.foreach((r, b) => o.buffer.setReaders(b, r))
      )
    }

  private def isDropped(a: AttemptId): Boolean = dropped.synchronized(
    dropped.contains(a.query) || dropped.contains(a.toString)
  )

  private def dropQuery(query: String, again: Boolean): Unit =
    if dropped.synchronized(dropped.add(query)) || again then
      sharedSources.foreach(_.drop(query))
      sharedBlooms.keySet().removeIf(_._1 == query)
      queryMemory.remove(query)
      (running.keys.asScala ++ outputs.keys.asScala).filter(_.query == query).foreach(dropAttempt)

  // Their attempts stay dropped, whose ids no later coordinator uses
  private def forgetDroppedQueries(): Unit = dropped.synchronized(
    dropped.removeIf(id => !id.contains('/'))
  )

  private def dropAttempt(a: AttemptId): Unit =
    dropped.synchronized(dropped.add(a.toString))
    Option(running.get(a)).foreach(_.stop())
    Option(outputs.remove(a)).foreach { o =>
      o.dropped = true
      o.signal()
      o.deleteSpool()
      o.buffer.discard()
    }
    earlyReaders.remove(a)

  private def run(lease: TaskLease): Unit =
    val a       = lease.attempt
    val durable = lease.durability == ExchangeDurability.Durable
    val store   = exchangeStore
    if durable && store.isEmpty then
      val e = wvlet
        .lang
        .api
        .StatusCode
        .NOT_IMPLEMENTED
        .newException(s"Worker ${info.id} has no exchange store for durable task ${a}")
      report(a, isDropped(a))(coordinator.fail(info.id, a, e, TaskFailure.Environment))
      return
    val objectTier = store.map(st =>
      SpoolTier("object", Long.MaxValue, () => st.spool(a.producer, a.attempt): ExchangeSpool)
    )
    // Under `durable`, the object store every page is written behind to. Otherwise pages that
    // consumers don't take in time spill to local disk, then the object store, so the producer
    // never waits
    val tiers =
      if durable then
        objectTier.toIndexedSeq
      else
        spoolDir
          .toIndexedSeq
          .flatMap(d =>
            SpoolTier(
              "local",
              options.localSpoolBytes,
              () => LocalExchangeSpool(d.getPath, a.producer, a.attempt, concurrentSpoolReads)
            ) +: objectTier.toIndexedSeq
          )
    val spool  = Option.when(tiers.nonEmpty)(TieredSpool(tiers))
    val held   = queryMemory.computeIfAbsent(a.query, _ => SharedMemoryLimit(queryLimitBytes))
    val buffer = ExchangeBuffer(
      a.producer,
      lease.output.buckets,
      lease.durability,
      spool.orNull,
      bufferLimit,
      options.spillAfterMillis,
      workerMemory = exchangeMemory,
      queryMemory = Some(held)
    )
    lease.readers.foreach(_.zipWithIndex.foreach((r, b) => buffer.setReaders(b, r)))
    val out = AttemptOutput(buffer, spool, durable)
    val rt  = RunningTask(lease, held)
    running.put(a, rt)
    outputs.put(a, out)
    Option(earlyReaders.remove(a)).foreach(
      _.zipWithIndex.foreach((r, b) => buffer.setReaders(b, r))
    )
    // Its query may have ended while the lease was on its way
    if isDropped(a) then
      dropAttempt(a)
      if dropped.synchronized(dropped.contains(a.query)) then
        queryMemory.remove(a.query)
    try
      rt.check()
      stats.tasks.incrementAndGet()
      onTaskStart(a)
      // Before the query's work, which the coordinator would repeat
      lease.write.foreach(_.sink.check())
      val start = System.nanoTime()
      val plan  = TaskBinder.bind(
        FragmentCodec.decode(lease.fragment, lease.locals, sources(a.query), blooms(a.query)),
        slice(rt)
      )
      stats.fragmentDecodeNanos.addAndGet(System.nanoTime() - start)
      val keys = lease
        .keyColumns
        .map(c => c -> KeyStatsCollector(c, lease.keyBloomWords, sparseBlooms))
      val used  = QueryResources()
      val files = runPlan(rt, out, plan, keys, used)
      rt.check()
      out.signal()
      val buckets =
        IndexedSeq.tabulate(lease.output.buckets)(b =>
          BucketStats(b, buffer.pages(b), buffer.rows(b), buffer.bytes(b))
        )
      val keyStats = keys.flatMap((c, k) => k.result.map(c -> _)).toMap
      if files.nonEmpty then
        onFilesWritten(a, files)
      if durable then
        if keyStats.nonEmpty then
          store
            .get
            .putKeys(
              a.producer,
              a.attempt,
              ClusterWire.write(ClusterWire.writeKeyColumns(_, keyStats, packed = true))
            )
        lease
          .write
          .foreach(w =>
            store
              .get
              .putFiles(
                a.producer,
                a.attempt,
                ClusterWire.write(ClusterWire.writeTaskFiles(_, TaskFiles(w.prefix, files)))
              )
          )
        // The marker may name another attempt: the coordinator reads it either way
        buffer.commit(a.attempt, store.get.markers)
      else
        spool.foreach { sp =>
          spilledBytes.addAndGet(sp.bytesWritten)
          used.addMemory(Some(sp.bytesWritten), Some(0L))
        }
      used.addMemory(Some(0L), Some(held.peakBytes))
      val reported =
        report(a, rt.stopped)(
          coordinator.complete(info.id, a, buckets, keyStats, files, EndedUsage.of(used))
        )
      if reported && spills && exchangeMemory.limitBytes < Long.MaxValue then
        finished.synchronized {
          // Attempts dropped or with every page released hold nothing to spill
          finished.removeIf(o => o.dropped || o.buffer.memoryBytes == 0L)
          finished.add(out)
        }
        relieveFinished()
    catch
      case _: TaskStopped =>
        ()
      case e: Throwable if rt.stopped || !alive =>
        debug(s"Task ${a} stopped: ${e}")
      case e: Throwable =>
        report(a, rt.stopped)(coordinator.fail(info.id, a, e, TaskFailure.of(e)))
        // Its query may go on with another attempt, which this one's readers have to find
        if durable then
          dropAttempt(a)
    finally
      running.remove(a)
      out.signal()
    end try

  end run

  /**
    * Move finished attempts' pages to their spools, oldest attempt first, until the buffers hold no
    * more than their share. One thread at a time; an attempt's producer no longer adds pages
    */
  private def relieveFinished(): Unit =
    if exchangeMemory.isOver then
      finished.synchronized {
        val it = finished.iterator()
        while exchangeMemory.isOver && it.hasNext do
          val o = it.next()
          it.remove()
          if !o.dropped then
            val before = o.spool.map(_.bytesWritten).getOrElse(0L)
            try
              o.buffer.spillAll()
              spilledBytes.addAndGet(o.spool.map(_.bytesWritten).getOrElse(0L) - before)
            catch
              // Dropped while it spilled: its spool is gone
              case e: Throwable if o.dropped =>
                debug(s"Spilling a dropped attempt: ${e}")
              // Not this task's failure: the attempt keeps its pages in memory
              case e: Exception =>
                warn(s"Worker ${info.id} failed to spill a finished attempt: ${e}")
      }

  /**
    * Send a task's outcome to the coordinator, trying again while the call fails (a timeout, a
    * dropped connection) until the task is stopped: a lost report would leave its consumers
    * waiting. False if the task was stopped first. Never throws then: another task may be waiting
    * for this one on the same thread ([[helpLeaf]])
    */
  private def report(a: AttemptId, stopped: => Boolean)(call: => Unit): Boolean =
    var sent = false
    while !sent do
      try
        call
        sent = true
      catch
        case e: java.io.IOException =>
          if stopped || !alive then
            return false
          warn(s"Worker ${info.id} failed to report task ${a}: ${e.getMessage}")
          Thread.sleep(options.heartbeatMillis)
    true

  /** Task `rt`'s slice, reading its exchange inputs from the attempts the coordinator names */
  private def slice(rt: RunningTask): TaskSlice =
    val a = rt.lease.attempt
    // Leaf tasks run while waiting for a producer are not fetch time
    val helped = AtomicLong()
    // Readers on the engine's threads must not wait for producers that need those threads
    val split     = parallelReads && rt.lease.inputsCommitted
    val producers = TimedProducers(
      LocatingProducers(
        coordinator,
        transport,
        rt.lease.consumer,
        options.heartbeatMillis,
        help =
          () =>
            val t0 = System.nanoTime()
            try helpLeaf()
            finally helped.addAndGet(System.nanoTime() - t0)
        ,
        check = () => rt.check(),
        reader = s"Worker ${info.id}",
        unreachableMillis = options.leaseMillis * LocatingProducers.UnreachableLeases,
        store = exchangeStore,
        waitForLost = !split
      ),
      stats.fetchNanos,
      helped
    )
    TaskSlice(
      a.task,
      rt.lease.tasks,
      rt.lease
        .inputs
        .map((stage, streams) =>
          stage -> streams.map((t, b) => (ProducerTask(a.query, stage, t), b))
        ),
      producers,
      () => rt.check(),
      rt.lease.chunkRows,
      split
    )

  end slice

  private def runPlan(
      rt: RunningTask,
      out: AttemptOutput,
      plan: RuntimePlan,
      keys: IndexedSeq[(Int, KeyStatsCollector)],
      used: QueryResources
  ): Seq[WrittenFile] = engine.asQuery {
    QueryToken.asCountedQuery(used) { token =>
      rt.runsAs(token)
      val memory = engine.newQueryMemory(taskSpillBytes, Some(rt.queryMemory))
      rt.memory = memory
      try
        MemoryContext.withCurrent(memory) {
          val op                = engine.fragmentOperator(plan, runner)
          def sendPages(): Unit =
            val sink = ExchangeSink(
              op.schema,
              rt.lease.output,
              out.buffer,
              rt.lease.pageRows,
              scatter
            )
            var b = op.next()
            while b != null do
              rt.check()
              keys.foreach(_._2.add(b))
              val t0 = System.nanoTime()
              sink.add(b)
              stats.sinkNanos.addAndGet(System.nanoTime() - t0)
              if exchangeMemory.isOver then
                relieveFinished()
              out.signal()
              b = op.next()
            val t0 = System.nanoTime()
            sink.finish()
            stats.sinkNanos.addAndGet(System.nanoTime() - t0)
          end sendPages
          def writeFiles(w: TaskWrite): Seq[WrittenFile] = w
            .sink
            .write(
              w.prefix,
              op.schema,
              Iterator
                .continually {
                  rt.check()
                  op.next()
                }
                .takeWhile(_ != null)
            )
          try
            rt.lease.write match
              case Some(w) =>
                writeFiles(w)
              case None =>
                sendPages()
                Nil
          catch
            case e: Throwable =>
              token.abandon()
              memory.abandon()
              throw e
          finally
            QueryToken.closing(token)(op.close())
        }
      finally
        memory.addTo(used)
        memory.close()
      end try
    }
  }

end ClusterWorker

/**
  * Numbers a worker's lease calls. A call that failed may have leased a task, so the next call of
  * any thread repeats it. One that waits for a producer repeats only calls for leaf tasks, as it
  * can't run another task
  */
private[distributed] final class LeaseCalls:
  // The next call of each caller that has none in progress
  private var idle = List.empty[LeaseCall]
  // Calls to repeat, and whether they were for leaf tasks only
  private var failed = List.empty[(LeaseCall, Boolean)]
  // Random, since a process that restarts under the same id must not repeat an earlier one's calls
  private var callers = scala.util.Random.nextLong()

  private def next(leafOnly: Boolean): LeaseCall = synchronized {
    failed.find((_, leaf) => leaf || !leafOnly) match
      case Some(f) =>
        failed = failed.filterNot(_ eq f)
        f._1
      case None =>
        idle match
          case c :: rest =>
            idle = rest
            c
          case Nil =>
            callers += 1
            LeaseCall(callers, 1)
  }

  def run[A](leafOnly: Boolean)(send: LeaseCall => A): A =
    val call     = next(leafOnly)
    var answered = false
    try
      val a = send(call)
      answered = true
      a
    finally
      synchronized {
        if answered then
          idle = call.copy(number = call.number + 1) :: idle
        else
          failed = failed :+ (call, leafOnly)
      }

end LeaseCalls

/**
  * Reports a failure that repeats many times a second at most once per `intervalMillis`, until
  * [[reset]] says it stopped
  */
private[distributed] final class RepeatedFailure(intervalMillis: Long = 30_000):
  private var last = 0L

  def report(message: => String)(log: String => Unit): Unit = synchronized {
    val now = System.nanoTime()
    if last == 0L || now - last >= intervalMillis * 1_000_000L then
      last = now
      log(message)
  }

  def reset(): Unit = synchronized {
    last = 0L
  }

end RepeatedFailure

/**
  * What a worker's tasks did: nanoseconds in `ExchangeSink` (partitioning rows and encoding pages),
  * decoding and binding fragments, and in exchange fetches (finding the producer attempt and
  * waiting for its pages; decoding pages is not included), the largest sum of output pages held in
  * memory, sampled every heartbeat, and the page bytes written to spools
  */
final class WorkerStats:
  // Task attempts started
  val tasks               = AtomicLong()
  val sinkNanos           = AtomicLong()
  val fragmentDecodeNanos = AtomicLong()
  val fetchNanos          = AtomicLong()
  val exchangePeakBytes   = AtomicLong()
  val spilledBytes        = AtomicLong()

  def counters: Seq[(String, Long)] = Seq(
    "sink_nanos"             -> sinkNanos.get,
    "fragment_decode_nanos"  -> fragmentDecodeNanos.get,
    "fetch_nanos"            -> fetchNanos.get,
    "exchange_peak_bytes"    -> exchangePeakBytes.get,
    "exchange_spilled_bytes" -> spilledBytes.get
  )

end WorkerStats

/**
  * `producers`, adding the time spent finding producers and fetching pages to `nanos`, less the
  * time `helped` grew by meanwhile (other tasks run on the same thread)
  */
private class TimedProducers(producers: ExchangeProducers, nanos: AtomicLong, helped: AtomicLong)
    extends ExchangeProducers:
  def fetcher(task: ProducerTask): PageFetcher =
    val t0 = System.nanoTime()
    val h0 = helped.get()
    val f  = producers.fetcher(task)
    nanos.addAndGet(System.nanoTime() - t0 - (helped.get() - h0))
    new PageFetcher:
      def fetch(bucket: Int, token: Long, maxBytes: Long): FetchResult =
        val t0 = System.nanoTime()
        try f.fetch(bucket, token, maxBytes)
        finally nanos.addAndGet(System.nanoTime() - t0)

      override def fetchStarts(buckets: IndexedSeq[Int], maxBytes: Long): IndexedSeq[FetchResult] =
        val t0 = System.nanoTime()
        try f.fetchStarts(buckets, maxBytes)
        finally nanos.addAndGet(System.nanoTime() - t0)

      override def done(): Unit = f.done()

object ClusterWorker:
  /** How long a worker that can't use the exchange location waits before it tries again */
  final val ExchangeRetryMillis: Long = 30_000

  /** How many dropped queries and attempts a worker remembers, to answer *unknown attempt* */
  final val DroppedKept = 4096
