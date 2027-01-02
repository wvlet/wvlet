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
import wvlet.lang.BuildInfo
import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.engine.catalog.ObjectDatabase
import wvlet.lang.engine.catalog.TableFolderMissing
import wvlet.uni.cloud.CloudErrorCode
import wvlet.uni.cloud.CloudException

/** One attempt of a task, numbered from 1 */
final case class AttemptId(query: String, stage: Int, task: Int, attempt: Int):
  def producer: ProducerTask    = ProducerTask(query, stage, task)
  override def toString: String = s"${query}/${stage}/${task}/${attempt}"

/** A worker as the coordinator knows it: its id, and where its pages are served */
final case class WorkerInfo(id: String, address: String)

/**
  * What a worker tells the coordinator when it joins: the build it runs, which must be the
  * coordinator's, and its task slots and engine threads, from which a cluster with
  * [[ClusterOptions.liveSizing]] plans its queries. `exchange` is the exchange location it opened
  * with its own credentials
  */
final case class WorkerRegistration(
    worker: WorkerInfo,
    slots: Int,
    threads: Int,
    build: String = BuildInfo.version,
    exchange: Option[ObjectDatabase] = None
):
  def withExchange(location: ObjectDatabase): WorkerRegistration = copy(exchange = Some(location))
  def noExchange(): WorkerRegistration                           = copy(exchange = None)

  /**
    * Refuse a worker of another build: fragments and pages have no format of their own across
    * builds
    */
  def checkBuild(): Unit =
    if build != BuildInfo.version then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          s"Worker ${worker.id} runs wvlet ${build}, but the coordinator runs ${BuildInfo
              .version}: install the same version on every host"
        )

end WorkerRegistration

/**
  * A task attempt leased to a worker: everything the worker needs to run it without the rest of the
  * plan.
  *
  *   - `fragment`: the stage's encoded fragment; `locals`, the objects it refers to, when the
  *     worker runs in the coordinator's process ([[LocalObjects.none]] otherwise)
  *   - `tasks`: the stage's task count; `output`, how the task cuts its rows into buckets
  *   - `inputs`: for each producer stage the task reads, its (producer task, bucket) streams in
  *     read order
  *   - `readers`: the consumers of each output bucket, so the attempt's buffer knows when a page is
  *     released; None while the consumer stage is not planned yet (it waits for a re-planning
  *     barrier), and the readers come later in a heartbeat reply
  *   - `pageRows` and `chunkRows`: page and scan-chunk sizes, fixed per query so that every attempt
  *     makes the same pages
  *   - `keyColumns`: the output columns whose [[KeyStats]] the attempt reports when it completes (a
  *     join filter's build), with a [[KeyBloom]] of `keyBloomWords` words when that is positive
  */
final case class TaskLease(
    attempt: AttemptId,
    fragment: Array[Byte],
    locals: LocalObjects,
    tasks: Int,
    output: ExchangePartitioning,
    inputs: Map[Int, IndexedSeq[(Int, Int)]],
    readers: Option[IndexedSeq[Set[String]]],
    durability: ExchangeDurability,
    pageRows: Int,
    chunkRows: Option[Int],
    keyColumns: IndexedSeq[Int] = IndexedSeq.empty,
    keyBloomWords: Int = 0,
    // Every task of every input stage had committed when the task was leased
    inputsCommitted: Boolean = false,
    // The task writes its rows to files instead of returning them
    write: Option[TaskWrite] = None
):
  /** The consumer id this attempt's task reads its inputs as */
  def consumer: String = ClusterCoordinator.consumerId(attempt.stage, attempt.task)

/** The files of a write's task attempt: their sink, and what their names start with */
final case class TaskWrite(prefix: String, sink: WriteSink)

/** The files that an attempt of a write's task wrote, whose names start with `prefix` */
final case class TaskFiles(prefix: String, files: Seq[WrittenFile]):
  /** The attempt's number in write `writeId` */
  def attemptOf(writeId: String): Int = WriteFiles
    .attemptOf(writeId, s"${prefix}0")
    .getOrElse(
      throw StatusCode
        .UNEXPECTED_STATE
        .newException(s"The files ${prefix}* aren't those of write ${writeId}")
    )

/** Where a producer task's pages can be fetched now */
enum ProducerLocation:
  /** From `attempt` on `worker` */
  case At(worker: WorkerInfo, attempt: Int)

  /**
    * Committed `attempt`, read from the exchange store: under `durable`, once the attempt's worker
    * is gone
    */
  case Stored(attempt: Int)

  /** No live attempt yet (it is queued, or runs again after a lost worker): ask again */
  case Wait

  /** The query stopped; `retry` says it runs again */
  case Stopped(message: String, retry: Boolean)

/**
  * The coordinator's answer to a heartbeat: the queries whose tasks the worker stops and forgets,
  * and the readers of each output bucket of attempts leased before their consumer stage was
  * planned. `released` tells a draining worker that no query needs it anymore: it has left the
  * cluster
  */
final case class HeartbeatReply(
    endedQueries: Set[String],
    known: Boolean = true,
    readers: Map[AttemptId, IndexedSeq[Set[String]]] = Map.empty,
    released: Boolean = false
)

/**
  * Why a task attempt failed. Those with a `fault` may come from the worker's host instead of the
  * query, so the query runs once more without that worker, or under `durable` only the task does.
  * After a LostInput (a producer's output, or the coordinator's answer) it runs again on any worker
  */
enum TaskFailure(val fault: Option[String]):
  case Query       extends TaskFailure(None)
  case LostInput   extends TaskFailure(None)
  case Files       extends TaskFailure(Some("couldn't read or write files"))
  case Access      extends TaskFailure(Some("wasn't allowed to read the data"))
  case Memory      extends TaskFailure(Some("ran out of memory"))
  case Environment extends TaskFailure(Some("can't load a part of Wvlet or its setup"))
  // The server runs the query itself if no other worker sees the folder either
  case NoTableFolder extends TaskFailure(Some("doesn't see the folder of a table"))
  // The coordinator writes the rows itself then
  case NoWriteFolder extends TaskFailure(None)

object TaskFailure:
  def of(e: Throwable): TaskFailure = Iterator
    .iterate(e)(_.getCause)
    .takeWhile(_ != null)
    .take(20)
    .map(kind)
    .find(_ != Query)
    .getOrElse(Query)

  private def kind(e: Throwable): TaskFailure =
    e match
      case _: ProducerLost | _: CoordinatorUnreachable =>
        LostInput
      case _: WriteFolderMissing =>
        NoWriteFolder
      case _: java.nio.file.AccessDeniedException =>
        Access
      case _: java.io.IOException | _: java.io.UncheckedIOException =>
        Files
      case _: OutOfMemoryError =>
        Memory
      case _: LinkageError =>
        Environment
      case c: CloudException =>
        c.code match
          case CloudErrorCode.AccessDenied | CloudErrorCode.NoCredentials | CloudErrorCode
                .InvalidCredentials =>
            Access
          case _ =>
            Files
      case _: TableFolderMissing =>
        NoTableFolder
      case w: WvletLangException =>
        w.statusCode match
          case StatusCode.FILE_NOT_FOUND | StatusCode.CORRUPTED_DATA_FILE =>
            Files
          case StatusCode.PERMISSION_DENIED | StatusCode.UNAUTHENTICATED =>
            Access
          case StatusCode.CONNECTOR_NOT_INSTALLED =>
            Environment
          case _ =>
            Query
      case _ =>
        Query

end TaskFailure

/** A call to the coordinator got no answer: a dropped connection, or a timeout */
final class CoordinatorUnreachable(cause: java.io.IOException)
    extends java.io.IOException(cause.toString, cause)

/** What answers at a worker's address when its heartbeats stop */
enum WorkerProbe:
  /** Its process, though it may be paused */
  case Reachable

  /** Its host, which has no such process */
  case Refused

  /** Nothing, or it can't be told */
  case Unknown

/**
  * Tells a worker's calls of [[CoordinatorApi.lease]] apart: call `number` of `caller`, which makes
  * one at a time. A call without an answer is made again under the same number, and gets the task
  * that the first one leased, if any. Otherwise the coordinator would wait for that task forever
  */
final case class LeaseCall(caller: Long, number: Long)

/**
  * The control plane between workers and the coordinator (`design/distributed.md`, Leases and
  * retry). [[ClusterCoordinator]] implements it; a worker in the coordinator's process calls it
  * directly, and a worker in another process through a client of the same calls.
  */
trait CoordinatorApi:
  /**
    * A worker joins the cluster (again, after it was declared lost). One of another build is
    * refused. Returns the location of the cluster's exchanges ([[ExchangeStore.location]]): the
    * worker has joined only if that is the one it registered with. Otherwise it opens the location
    * and registers again
    */
  def register(registration: WorkerRegistration): Option[ObjectDatabase]

  /**
    * The worker is alive; the reply names the queries it stops. With `draining`, the worker is
    * about to leave: it gets no new tasks, and the reply releases it once its output was read
    */
  def heartbeat(worker: String, load: WorkerLoad, draining: Boolean): HeartbeatReply

  /**
    * Lease the next queued task, waiting up to `waitMillis` for one. With `leafOnly`, only a task
    * that reads no exchange, which a consumer waiting for a lost producer may run on its own thread
    */
  def lease(worker: String, leafOnly: Boolean, waitMillis: Long, call: LeaseCall): Option[TaskLease]

  /**
    * Where to fetch `task`'s pages, waiting up to `waitMillis` for a live attempt. `avoid` is an
    * attempt the caller found lost (0: none): it is not answered again
    */
  def locate(task: ProducerTask, avoid: Int, waitMillis: Long): ProducerLocation

  /**
    * The attempt finished with `stats` per output bucket, and the keys of its lease's `keyColumns`
    * (those of integer values), and the `files` of a [[TaskWrite]]; the first attempt of a task to
    * complete commits. `used` is what the attempt used
    */
  def complete(
      worker: String,
      attempt: AttemptId,
      stats: IndexedSeq[BucketStats],
      keys: Map[Int, KeyStats],
      files: Seq[WrittenFile],
      used: ResourceUsage
  ): Unit

  /** The attempt failed with `error`; `cause` says whether the query may run again */
  def fail(worker: String, attempt: AttemptId, error: Throwable, cause: TaskFailure): Unit

  /**
    * The Bloom filter `id` of `query`'s fragments ([[KeyBloom.write]]), which they name instead of
    * holding it (`distributed_worker_shared_blooms`); empty when the query ended
    */
  def bloom(query: String, id: Long): Array[Byte]

end CoordinatorApi

/** How a consumer reaches a producer attempt's pages: in this process, or over the network */
trait PageTransport:
  /**
    * A fetcher of the pages of `task`'s attempt `attempt` on `worker`, read as `consumer`. A worker
    * that can't be reached answers [[FetchResult.UnknownAttempt]]
    */
  def fetcher(worker: WorkerInfo, task: ProducerTask, attempt: Int, consumer: String): PageFetcher

  /** Whether `worker`'s process is still there, asked when its heartbeats stop */
  def probe(worker: WorkerInfo): WorkerProbe = WorkerProbe.Unknown

/** Page fetchers that read a worker's attempts in the consumer's process */
object PageTransport:
  /**
    * A fetcher of attempt `id`'s pages from the outputs of a worker in this process (`output`, as
    * [[ClusterWorker.output]]), read as `consumer` without copying them, with the answers of
    * `WorkerServer`: a fetch waits up to `waitMillis` for a page, `idleMillis` while the attempt
    * has not started, and a failed read is [[FetchResult.UnknownAttempt]]
    */
  def direct(
      output: AttemptId => Either[Boolean, AttemptOutput],
      id: AttemptId,
      consumer: String,
      waitMillis: Long,
      idleMillis: Long
  ): PageFetcher =
    new PageFetcher:
      def fetch(bucket: Int, token: Long, maxBytes: Long): FetchResult =
        output(id) match
          case Right(out) =>
            try
              out.fetch(consumer, bucket, token, maxBytes, waitMillis)
            catch
              case e: Exception if !e.isInstanceOf[InterruptedException] =>
                FetchResult.UnknownAttempt
          case Left(true) =>
            FetchResult.UnknownAttempt
          case Left(false) =>
            // Leased but not started yet
            Thread.sleep(idleMillis)
            FetchResult.Pages(IndexedSeq.empty, token, false)

      override def fetchStarts(buckets: IndexedSeq[Int], maxBytes: Long): IndexedSeq[FetchResult] =
        try
          output(id).fold(_ => IndexedSeq.empty, _.buffer.fetchStarts(consumer, buckets, maxBytes))
        catch
          // The stream's own fetch finds out what happened
          case e: Exception if !e.isInstanceOf[InterruptedException] =>
            IndexedSeq.empty

      override def done(): Unit = output(id).foreach(_.buffer.finishReader(consumer))

end PageTransport

/** A task's query stopped, or its worker died: the task ends without reporting */
final class TaskStopped extends Exception("stopped", null, false, false)

/**
  * A producer task that had committed has no live attempt (its worker was lost), and the reader
  * runs on a thread that must not wait for the task to run again: the query runs again
  */
final class ProducerLost(task: ProducerTask)
    extends Exception(s"Producer ${task} was lost under a parallel read", null, false, false)

/**
  * The producers of a consumer's exchange inputs, found through the coordinator: each fetcher reads
  * the attempt [[CoordinatorApi.locate]] names now. An attempt that answers
  * [[FetchResult.UnknownAttempt]] (its worker died) is avoided until the coordinator names another,
  * and asked again while the coordinator still counts it as live (a dropped connection). When it
  * gives `reader` no pages for `unreachableMillis`, the read fails. While a task has no live
  * attempt, `help` may run other work and says whether it did; `check` throws when the consumer
  * must stop. A [[ProducerLocation.Stored]] attempt is read from `store`.
  */
final class LocatingProducers(
    api: CoordinatorApi,
    transport: PageTransport,
    consumer: String,
    waitMillis: Long,
    help: () => Boolean,
    check: () => Unit,
    reader: String,
    unreachableMillis: Long,
    store: Option[ExchangeStore] = None,
    waitForLost: Boolean = true
) extends ExchangeProducers:
  import LocatingProducers.*

  // The attempts whose last fetch failed
  private val failed = java.util.concurrent.ConcurrentHashMap[ProducerTask, FailedFetches]()

  def fetcher(task: ProducerTask): PageFetcher =
    var loc: ProducerLocation = null
    var wait                  = 0L
    var waited                = false
    while loc == null do
      check()
      val last = Option(failed.get(task))
      api.locate(task, last.fold(0)(_.attempt), wait) match
        case at: ProducerLocation.At =>
          loc = at
        case s: ProducerLocation.Stored =>
          loc = s
        case ProducerLocation.Wait =>
          last.map(f => f -> api.locate(task, 0, 0)) match
            case Some((f, at: ProducerLocation.At)) if waited || at.attempt != f.attempt =>
              if at.attempt == f.attempt then
                checkReachable(f, at.worker)
              loc = at
            case Some((_, _: ProducerLocation.At)) if !waitForLost =>
              wait = waitMillis
            case _ if !waitForLost =>
              throw ProducerLost(task)
            case _ =>
              wait =
                if help() then
                  0L
                else
                  waitMillis
          waited = true
        case _: ProducerLocation.Stopped =>
          check()
          throw TaskStopped()
    loc match
      case ProducerLocation.Stored(attempt) =>
        store
          .getOrElse(
            throw wvlet
              .lang
              .api
              .StatusCode
              .NOT_IMPLEMENTED
              .newException(s"Reading ${task} from the exchange store, which this process lacks")
          )
          .fetcher(task, attempt)
      case at: ProducerLocation.At =>
        live(task, at)
      case other =>
        throw IllegalStateException(s"Located ${task} at ${other}")

  end fetcher

  private def checkReachable(f: FailedFetches, worker: WorkerInfo): Unit =
    val millis = (System.nanoTime() - f.sinceNanos) / 1_000_000L
    if f.count >= MinFailedFetches && millis >= unreachableMillis then
      throw StatusCode
        .WORKER_UNREACHABLE
        .newException(
          s"${reader} got no pages from worker ${worker.id} at ${worker.address} for ${millis /
              1000} s, although that worker is in the cluster. Check that every host can reach " +
            "this address, which --advertise sets on the worker"
        )

  private def live(task: ProducerTask, at: ProducerLocation.At): PageFetcher =
    val f = transport.fetcher(at.worker, task, at.attempt, consumer)
    new PageFetcher:
      def fetch(bucket: Int, token: Long, maxBytes: Long): FetchResult =
        f.fetch(bucket, token, maxBytes) match
          case FetchResult.UnknownAttempt =>
            failed.compute(
              task,
              (_, f) =>
                if f != null && f.attempt == at.attempt then
                  f.copy(count = f.count + 1)
                else
                  FailedFetches(at.attempt, System.nanoTime(), 1)
            )
            FetchResult.UnknownAttempt
          case r =>
            failed.remove(task)
            r

      override def fetchStarts(buckets: IndexedSeq[Int], maxBytes: Long): IndexedSeq[FetchResult] =
        f.fetchStarts(buckets, maxBytes)

      override def done(): Unit = f.done()

end LocatingProducers

object LocatingProducers:
  /**
    * Leases for which fetches may fail before a read does: longer than a paused worker keeps its
    * own, so that a lost worker's tasks run again first
    */
  final val UnreachableLeases = 6

  // A reader that ran other tasks between two fetches hasn't tried for all that time
  private final val MinFailedFetches = 5

  /** `count` fetches in a row from `attempt` failed since `sinceNanos` */
  private case class FailedFetches(attempt: Int, sinceNanos: Long, count: Int)
