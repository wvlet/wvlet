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
package wvlet.lang.server.job

import wvlet.lang.api.StatusCode
import wvlet.lang.api.v1.job.JobInfo
import wvlet.lang.api.v1.job.JobKind
import wvlet.lang.api.v1.job.JobSpec
import wvlet.lang.api.v1.job.JobState
import wvlet.lang.api.v1.query.QueryStatus
import wvlet.lang.server.QueryEvent
import wvlet.lang.server.QueryEventListener
import wvlet.lang.server.QueryEventType
import wvlet.uni.log.LogSupport
import wvlet.uni.util.ULID

import java.time.Instant
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.CountDownLatch
import java.util.concurrent.LinkedBlockingQueue
import java.util.concurrent.TimeUnit
import scala.jdk.CollectionConverters.*

/**
  * Records the server's queries and native statements as jobs in a [[JobStore]], from their
  * [[QueryEvent]]s. Writes go to the store on one thread of their own, several events per
  * transaction, so a query never waits for the store's disk; events of one query stay in order.
  * Jobs of queries run on the `local` target.
  */
class JobRecorder(store: JobStore) extends QueryEventListener with LogSupport:
  import JobRecorder.*

  private val pending  = LinkedBlockingQueue[Item]()
  private val attempts = ConcurrentHashMap[String, String]()

  @volatile
  private var closed = false

  private val writer: Thread =
    val t = Thread(() => run(), "wvlet-job-recorder")
    t.setDaemon(true)
    t.start()
    t

  override def onEvent(e: QueryEvent): Unit =
    if !closed then
      // offer, not put: an unbounded queue never blocks, and put would throw on a worker thread
      // whose interrupt flag a cancel set, failing the query's completion
      writeOf(e).foreach(w => pending.offer(Item.Write(w)))

  private def writeOf(e: QueryEvent): Option[JobWrite] =
    e.eventType match
      case QueryEventType.CREATED =>
        val attempt = ULID.newULIDString
        attempts.put(e.queryId, attempt)
        Some(JobWrite.Create(jobOf(e, attempt)))
      case QueryEventType.STARTED =>
        Option(attempts.get(e.queryId)).map(a =>
          JobWrite.Start(e.queryId, a, e.startedAt.getOrElse(Instant.now()))
        )
      case QueryEventType.RESUMED =>
        store
          .get(e.queryId)
          .map { job =>
            val attempt = ULID.newULIDString
            attempts.put(e.queryId, attempt)
            JobWrite.Resume(e.queryId, job.attemptId, attempt, Instant.now())
          }
      case QueryEventType.COMPLETED =>
        Option(attempts.remove(e.queryId)).map { a =>
          val state =
            e.status match
              case QueryStatus.FINISHED =>
                JobState.FINISHED
              case QueryStatus.CANCELED =>
                JobState.CANCELED
              case _ =>
                JobState.FAILED
          JobWrite.Finish(
            e.queryId,
            a,
            state,
            e.completedAt.getOrElse(Instant.now()),
            Option.when(e.statusCode != StatusCode.OK)(e.statusCode.name),
            e.errorMessage,
            e.resultRows.map(_.toLong),
            e.clusterQueries,
            usage = e.usage,
            earlierUsage = e.earlierUsage
          )
        }

  /** Waits until every event received so far is in the store */
  def flush(): Unit =
    if !closed then
      val done = CountDownLatch(1)
      pending.offer(Item.Flush(done))
      done.await(30, TimeUnit.SECONDS)

  override def close(): Unit =
    if !closed then
      flush()
      closed = true
      pending.offer(Item.Stop)
      writer.join(10000)

  private def run(): Unit =
    var running = true
    while running do
      val batch = java.util.ArrayList[Item]()
      try
        batch.add(pending.take())
        pending.drainTo(batch, MaxBatch - 1)
        record(
          batch
            .asScala
            .toSeq
            .collect { case Item.Write(w) =>
              w
            }
        )
      catch
        // Fatal ones too: without this thread, no job is recorded and `pending` only grows
        case e: Throwable =>
          warn(s"Failed to record a batch of ${batch.size} job changes: ${e}")
      batch.forEach {
        case Item.Flush(done) =>
          done.countDown()
        case Item.Stop =>
          running = false
        case _ =>
      }

  end run

  private def record(writes: Seq[JobWrite]): Unit =
    if writes.nonEmpty then
      writes
        .zip(write(writes))
        .filterNot(_._2)
        .foreach((w, _) => debug(s"Job store rejected a stale change: ${w}"))

  /** Whether each change was applied */
  protected def write(writes: Seq[JobWrite]): Seq[Boolean] = store.write(writes)

end JobRecorder

object JobRecorder:
  /** The queue of a job no rule matches */
  val DefaultQueue: String = QueuePath.default.toString

  /** The target of jobs this server's process runs, on its cluster too if their size asks for it */
  val LocalTarget: String = "local"

  private val MaxBatch = 256

  private enum Item:
    case Write(w: JobWrite)
    case Flush(done: CountDownLatch)
    case Stop

  /** The job a query's CREATED event starts */
  def jobOf(e: QueryEvent, attemptId: String): JobInfo =
    val user = e.user.getOrElse("")
    JobInfo(
      jobId = e.queryId,
      kind =
        if e.native then
          JobKind.STATEMENT
        else
          JobKind.QUERY
      ,
      state = JobState.QUEUED,
      queue = e.queue.getOrElse(DefaultQueue),
      target = e.target.getOrElse(LocalTarget),
      attemptId = attemptId,
      ownerUser = user,
      ownerOrg = e.org,
      ownerAdmin = e.admin,
      requestId = Some(e.requestId),
      spec = JobSpec(
        statement = e.query,
        language = e.language,
        debugRun = e.debugRun,
        profile = e.profile,
        sessionId = e.sessionId,
        runAsUser = user,
        runAsOrg = e.org
      ),
      createdAt = e.createdAt
    )

end JobRecorder
