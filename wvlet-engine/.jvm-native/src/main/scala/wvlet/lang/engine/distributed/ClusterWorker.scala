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

import wvlet.lang.engine.WvletEngine
import wvlet.lang.engine.exec.MemoryContext
import wvlet.lang.engine.exec.QueryToken
import wvlet.lang.engine.runtime.RuntimePlan
import wvlet.uni.log.LogSupport

import java.util.concurrent.ConcurrentHashMap
import scala.jdk.CollectionConverters.*

/**
  * The output of one attempt on its worker: its [[ExchangeBuffer]], and fetches that wait for the
  * next page (the long poll of the pull protocol)
  */
final class AttemptOutput(val buffer: ExchangeBuffer):
  private val monitor = Object()
  @volatile
  private var version = 0L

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
  * A worker of a cluster: `engine` with `options.slots` task threads that lease tasks from
  * `coordinator`, and a heartbeat that keeps the leases. Each task decodes its stage's fragment
  * ([[FragmentCodec]]), binds it to its slice and buckets ([[TaskBinder]]), and writes its rows
  * through an [[ExchangeSink]] into its attempt's [[ExchangeBuffer]], which this worker holds and
  * serves ([[output]]). Exchange inputs are fetched through `transport` from the attempts the
  * coordinator names. Tasks of a query the coordinator reports ended stop, and their output is
  * dropped.
  */
class ClusterWorker(
    val info: WorkerInfo,
    engine: WvletEngine,
    coordinator: CoordinatorApi,
    transport: PageTransport,
    options: ClusterOptions
) extends AutoCloseable
    with LogSupport:

  @volatile
  private var alive = true

  // Test hook: runs on the task thread as an attempt starts
  @volatile
  var onTaskStart: AttemptId => Unit = _ => ()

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
    IndexedSeq.tabulate(options.slots) { i =>
      val t = Thread(() => loop(), s"wvlet-worker-${info.id}-${i}")
      t.setDaemon(true)
      t
    }

  private val heartbeat = Thread(() => heartbeatLoop(), s"wvlet-worker-${info.id}-heartbeat")
  heartbeat.setDaemon(true)

  def isAlive: Boolean = alive

  /** Register with the coordinator and start leasing tasks */
  def start(): Unit =
    coordinator.register(info)
    heartbeat.start()
    threads.foreach(_.start())

  /** Stop heartbeats and task threads, as if the process died */
  def kill(): Unit =
    alive = false
    running.values.asScala.foreach(_.stop())
    outputs.values.asScala.foreach(_.signal())

  def close(): Unit = kill()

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

  private final class RunningTask(val lease: TaskLease):
    @volatile
    var stopped = false

    def stop(): Unit = stopped = true

    def check(): Unit =
      if stopped || !alive then
        throw TaskStopped()

  private def loop(): Unit =
    while alive do
      try
        coordinator.lease(info.id, leafOnly = false, options.heartbeatMillis).foreach(run)
      catch
        case e: Throwable if alive =>
          warn(s"Worker ${info.id} failed to lease a task: ${e.getMessage}")
          Thread.sleep(options.heartbeatMillis)
        case _: Throwable =>
          ()

  /** Run a queued task that reads no exchange on this thread, if there is one */
  private def helpLeaf(): Boolean =
    coordinator.lease(info.id, leafOnly = true, 0) match
      case Some(l) =>
        run(l)
        true
      case None =>
        false

  private def heartbeatLoop(): Unit =
    try
      while alive do
        try
          val reply = coordinator.heartbeat(info.id)
          if alive then
            reply.endedQueries.foreach(dropQuery)
            if !reply.known then
              // Declared lost: every attempt here was given to another worker
              warn(s"Worker ${info.id} was declared lost; registering again")
              running.keys.asScala.foreach(a => dropAttempt(a))
              outputs.keys.asScala.foreach(a => dropAttempt(a))
              coordinator.register(info)
        catch
          case e: Exception if !e.isInstanceOf[InterruptedException] =>
            warn(s"Worker ${info.id} heartbeat failed: ${e.getMessage}")
        Thread.sleep(options.heartbeatMillis)
    catch
      case _: InterruptedException =>
        ()

  private def isDropped(a: AttemptId): Boolean = dropped.synchronized(
    dropped.contains(a.query) || dropped.contains(a.toString)
  )

  private def dropQuery(query: String): Unit =
    if dropped.synchronized(dropped.add(query)) then
      (running.keys.asScala ++ outputs.keys.asScala).filter(_.query == query).foreach(dropAttempt)

  private def dropAttempt(a: AttemptId): Unit =
    dropped.synchronized(dropped.add(a.toString))
    Option(running.get(a)).foreach(_.stop())
    Option(outputs.remove(a)).foreach(_.signal())

  private def run(lease: TaskLease): Unit =
    val a      = lease.attempt
    val buffer = ExchangeBuffer(
      a.producer,
      lease.output.buckets,
      lease.durability,
      null,
      options.bufferBytes,
      options.spillAfterMillis
    )
    lease.readers.zipWithIndex.foreach((r, b) => buffer.setReaders(b, r))
    val out = AttemptOutput(buffer)
    val rt  = RunningTask(lease)
    running.put(a, rt)
    outputs.put(a, out)
    // Its query may have ended while the lease was on its way
    if isDropped(a) then
      dropAttempt(a)
    try
      rt.check()
      onTaskStart(a)
      val plan = TaskBinder.bind(FragmentCodec.decode(lease.fragment, lease.locals), slice(rt))
      runPlan(rt, out, plan)
      rt.check()
      out.signal()
      val stats =
        IndexedSeq.tabulate(lease.output.buckets)(b =>
          BucketStats(b, buffer.pages(b), buffer.rows(b), buffer.bytes(b))
        )
      coordinator.complete(info.id, a, stats)
    catch
      case _: TaskStopped =>
        ()
      case e: Throwable if rt.stopped || !alive =>
        debug(s"Task ${a} stopped: ${e}")
      case e: Throwable =>
        coordinator.fail(info.id, a, e, retry = false)
    finally
      running.remove(a)
      out.signal()

  end run

  /** Task `rt`'s slice, reading its exchange inputs from the attempts the coordinator names */
  private def slice(rt: RunningTask): TaskSlice =
    val a         = rt.lease.attempt
    val producers = LocatingProducers(
      coordinator,
      transport,
      rt.lease.consumer,
      options.heartbeatMillis,
      help = () => helpLeaf(),
      check = () => rt.check()
    )
    TaskSlice(
      a.task,
      rt.lease.tasks,
      rt.lease
        .inputs
        .map { case (stage, (tasks, buckets)) =>
          stage -> (IndexedSeq.tabulate(tasks)(ProducerTask(a.query, stage, _)), buckets)
        },
      producers,
      () => rt.check(),
      rt.lease.chunkRows
    )

  private def runPlan(rt: RunningTask, out: AttemptOutput, plan: RuntimePlan): Unit = engine
    .asQuery {
      QueryToken.asQuery { token =>
        val memory = engine.newQueryMemory()
        try
          MemoryContext.withCurrent(memory) {
            val op = engine.fragmentOperator(plan)
            try
              val sink = ExchangeSink(op.schema, rt.lease.output, out.buffer, rt.lease.pageRows)
              var b    = op.next()
              while b != null do
                rt.check()
                sink.add(b)
                out.signal()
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

end ClusterWorker

object ClusterWorker:
  /** How many dropped queries and attempts a worker remembers, to answer *unknown attempt* */
  final val DroppedKept = 4096
