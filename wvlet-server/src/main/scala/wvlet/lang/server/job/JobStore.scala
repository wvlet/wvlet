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
import wvlet.lang.api.WvletLangException
import wvlet.lang.api.v1.job.JobInfo
import wvlet.lang.api.v1.job.JobKind
import wvlet.lang.api.v1.job.JobList
import wvlet.lang.api.v1.job.JobListRequest
import wvlet.lang.api.v1.job.JobState
import wvlet.lang.api.v1.job.TaskLabels
import wvlet.lang.api.v1.job.TaskSpec
import wvlet.lang.api.v1.query.ClusterQuery
import wvlet.lang.access.Principal
import wvlet.lang.api.v1.query.ClusterStage
import wvlet.lang.api.v1.query.QueryTemplate
import wvlet.lang.api.v1.query.QueryUsage
import wvlet.lang.api.v1.query.TemplateScope
import wvlet.lang.engine.catalog.lstore.LogCatalog
import wvlet.lang.engine.catalog.lstore.LogDatabases
import wvlet.lang.engine.catalog.lstore.LogWarehouse
import wvlet.lang.engine.dispatch.DispatchOptions
import wvlet.lang.engine.vector.Field
import wvlet.lang.engine.vector.PType
import wvlet.lang.engine.vector.Schema
import wvlet.lang.oltp.Bytes
import wvlet.lang.oltp.LsmStore
import wvlet.lang.oltp.ObjectCommitLog
import wvlet.lang.oltp.OltpConfig
import wvlet.lang.oltp.OltpStore
import wvlet.lang.oltp.StoreLock
import wvlet.lang.oltp.Transaction
import wvlet.lang.oltp.mirror.MirrorConfig
import wvlet.lang.oltp.mirror.MirrorSubscriber
import wvlet.lang.oltp.mirror.MirrorTable
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.io.NoSuchFileException
import wvlet.uni.io.WriteOptions
import wvlet.uni.log.LogSupport
import wvlet.uni.util.ThreadUtil
import wvlet.uni.weaver.Weaver

import java.nio.charset.StandardCharsets
import java.time.Duration
import java.time.Instant
import java.time.ZoneOffset
import java.time.format.DateTimeFormatter
import java.util.concurrent.Executors
import java.util.concurrent.ScheduledExecutorService
import java.util.concurrent.TimeUnit
import scala.util.control.NonFatal

/**
  * Settings of a [[JobStore]].
  *
  * @param dir
  *   the store's folder (durable server state, in [[wvlet.lang.server.ServerState]] by default)
  * @param retention
  *   how long finished jobs are kept, counted from their creation
  * @param mirrorInterval
  *   how often new job changes are mirrored into the `wvlet_server` L-Store database
  * @param sweepInterval
  *   how often expired jobs are deleted
  * @param log
  *   a folder on an object store (`s3://bucket/jobs`) that holds the store's commit log instead of
  *   `dir`, which then keeps only the mirror
  */
case class JobStoreConfig(
    dir: String,
    retention: Duration = JobStoreConfig.DefaultRetention,
    mirrorInterval: Duration = Duration.ofSeconds(5),
    sweepInterval: Duration = Duration.ofHours(1),
    log: Option[String] = None
):
  def withDir(d: String): JobStoreConfig              = copy(dir = d)
  def withRetention(d: Duration): JobStoreConfig      = copy(retention = d)
  def withMirrorInterval(d: Duration): JobStoreConfig = copy(mirrorInterval = d)
  def withSweepInterval(d: Duration): JobStoreConfig  = copy(sweepInterval = d)
  def withLog(uri: String): JobStoreConfig            = copy(log = Some(uri))
  def noLog(): JobStoreConfig                         = copy(log = None)

object JobStoreConfig:
  val DefaultRetention: Duration = Duration.ofDays(90)

/** A change to the job store, applied by [[JobStore.write]] */
enum JobWrite:
  /** Records a new job; rejected when the id exists */
  case Create(job: JobInfo)

  /**
    * QUEUED → RUNNING, for the job's current attempt only. `target` is the machine a task starts
    * on, and `querier` the process that starts it, if the attempt was launched
    */
  case Start(
      jobId: String,
      attemptId: String,
      at: Instant,
      target: Option[String] = None,
      querier: Option[String] = None
  )

  /** Records a launch, before it is requested, for the current attempt of a QUEUED job only */
  case Launch(launch: TaskLaunch)

  /** Records the token of the process that used the code of a launch, for the first one only */
  case Claim(jobId: String, attemptId: String, tokenHash: String)

  /** Records that another process showed the code of a launch too */
  case Contest(jobId: String, attemptId: String)

  /** Records what runs the querier of a launch: a container of a cloud service */
  case Launched(jobId: String, attemptId: String, container: String)

  /** Ends a job that isn't finished, for its current attempt only */
  case Finish(
      jobId: String,
      attemptId: String,
      state: JobState,
      at: Instant,
      statusCode: Option[String] = None,
      error: Option[String] = None,
      resultRows: Option[Long] = None,
      clusterQueries: Seq[ClusterQuery] = Nil,
      exitCode: Option[Int] = None,
      usage: Option[QueryUsage] = None,
      earlierUsage: Seq[QueryUsage] = Nil
  )

  /**
    * Lets a query that ran when the server stopped go on under a new attempt, so that no report of
    * the old one applies
    */
  case Resume(jobId: String, attemptId: String, newAttemptId: String, at: Instant)

  /** Records that a running task is to stop, once, for its current attempt only */
  case RequestCancel(jobId: String, attemptId: String, at: Instant)

  /**
    * Lets a QUEUED job wait again, in `queue` with its target and under a new attempt, so that no
    * report of the old one applies: one that a stopped server left, or a task whose runner was lost
    * before it started
    */
  case Requeue(
      jobId: String,
      attemptId: String,
      newAttemptId: String,
      queue: String,
      target: String
  )

end JobWrite

/**
  * One stage a job ran on the cluster, as `job_stages` holds it. `part` counts the job's cluster
  * queries from 0; the fields up to `queryMillis` are of that cluster query
  */
case class JobStage(
    jobId: String,
    part: Long,
    clusterQueryId: String,
    attempt: Int,
    queryMillis: Long,
    stage: ClusterStage
)

/** What `job_tasks` holds of a task beside its job's row. `machine` is None until it starts */
case class JobTask(jobId: String, machine: Option[String], task: TaskSpec, exitCode: Option[Int])

/**
  * The launch of a querier for one attempt of a pool's task. It isn't mirrored.
  *
  * @param codeHash
  *   the SHA-256 of the code that its querier claims it with, in hex
  * @param tokenHash
  *   the SHA-256 of the token of the process that claimed it
  * @param container
  *   what runs the querier, as its launcher names it
  * @param querier
  *   the `runnerId` of the process that started the task
  * @param isContested
  *   whether another process showed the code after the first one had claimed the launch
  */
case class TaskLaunch(
    jobId: String,
    attemptId: String,
    launchId: String,
    pool: String,
    codeHash: String,
    launchedAt: Instant,
    tokenHash: Option[String] = None,
    container: Option[String] = None,
    querier: Option[String] = None,
    isContested: Boolean = false
)

/** The name of a task, under [[TaskLabels.NameKey]], or one of its labels, as in `job_labels` */
case class JobLabel(jobId: String, key: String, value: String)

/**
  * What a query used that ended, over all its runs, and whose it was, as `query_usage` holds it. It
  * is written once, with the end of its job
  */
case class JobUsage(
    jobId: String,
    user: String,
    org: Option[String],
    endedAt: Instant,
    usage: QueryUsage
)

/** What ended queries used */
trait UsageHistory:
  /** Calls `f` for each query that ended from `from` until just before `until`, oldest first */
  def foreachUsage(from: Instant, until: Instant)(f: JobUsage => Unit): Unit

object UsageHistory:
  /** Knows of no query */
  val empty: UsageHistory =
    new UsageHistory:
      override def foreachUsage(from: Instant, until: Instant)(f: JobUsage => Unit): Unit = ()

/** One state change of a job, as `job_events` holds it */
case class JobEvent(
    jobId: String,
    seq: Long,
    at: Instant,
    state: JobState,
    attemptId: String,
    statusCode: Option[String] = None,
    message: Option[String] = None
)

/**
  * The server's durable job store: an OLTP store in `<dir>/store`, mirrored into the L-Store
  * database `<dir>/wvlet_server` (tables `jobs`, the current row per job, `job_events`, its state
  * changes, `job_stages`, the cluster stages of finished jobs, `job_tasks`, what tasks asked for,
  * `job_labels`, their names and labels, `query_runs`, what the latest runs of repeated queries
  * used, and `query_usage`, what each query used).
  *
  *   - Every state change is a fenced transaction: it applies only to the job's current attempt and
  *     only along QUEUED → RUNNING → finished, so a late or repeated report changes nothing.
  *   - `<dir>/format.json` records [[JobStore.FormatVersion]]. A store of another version, or one
  *     whose files are damaged, moves aside with its mirror to `<dir>/unreadable-<time>/`, and an
  *     empty store starts. After any other failure, such as an I/O error, opening fails.
  *   - One process owns the folder (`<dir>/LOCK`).
  *   - With [[JobStoreConfig.log]], every commit is an object under `<log>/v1` instead, and the
  *     mirror is `<dir>/object-log-v1/<log id>/wvlet_server`. A server that opens the log takes it
  *     over from the one before, which then records nothing more.
  */
class JobStore private (
    val config: JobStoreConfig,
    store: OltpStore,
    lock: StoreLock,
    mirror: Option[MirrorSubscriber],
    /** The L-Store database the jobs are mirrored into */
    val mirrorPath: String,
    val movedAside: Option[String],
    ownsLog: () => Boolean = () => true
) extends AutoCloseable
    with UsageHistory
    with LogSupport:
  import JobStore.*

  private[job] val timers: ScheduledExecutorService = Executors.newScheduledThreadPool(
    1,
    ThreadUtil.newDaemonThreadFactory("wvlet-job-store")
  )

  @volatile
  private var closed = false

  /** How long [[close]] waits for a running cut or sweep; tests shorten it */
  @volatile
  private[job] var closeWaitMillis: Long = 60000

  /**
    * Whether the store can still write: no other server took over its log on an object store, and
    * the result of every write is known. Throws when the log can't be read
    */
  def isOwned(): Boolean = !store.hasFailed && ownsLog()

  /** Starts the mirror and retention timers */
  def start(): Unit =
    val m = config.mirrorInterval.toMillis.max(10L)
    timers.scheduleWithFixedDelay(() => quietly("mirror")(cut()), m, m, TimeUnit.MILLISECONDS)
    val s = config.sweepInterval.toMillis.max(10L)
    timers.scheduleWithFixedDelay(
      () =>
        quietly("retention sweep")(sweep(Instant.now()))
        if !closed then
          quietly("mirror expiry")(expireMirror())
      ,
      0,
      s,
      TimeUnit.MILLISECONDS
    )

  private def quietly(what: String)(body: => Unit): Unit =
    try
      body
    catch
      case NonFatal(e) =>
        warn(s"Job store ${what} failed: ${e.getMessage}")

  /**
    * Applies `writes` in one transaction, in order, and returns whether each one applied. A write
    * that the job's state or attempt rejects is skipped; the others still apply. While the store
    * refuses writes, such as on a full disk, this tries again until the store closes, since a lost
    * change would leave a job in a state it isn't in. Once the store has failed, this fails with an
    * internal error, after which a task's runner sends its report again
    */
  def write(writes: Seq[JobWrite]): Seq[Boolean] =
    var applied = Option.empty[Seq[Boolean]]
    while applied.isEmpty do
      try
        applied = Some(commit(writes))
      catch
        case e: WvletLangException if e.statusCode == StatusCode.RESOURCE_EXHAUSTED && !closed =>
          debug(s"Trying again to write ${writes.size} job changes: ${e.getMessage}")
    applied.get

  /**
    * [[write]] for a new request, which fails with RESOURCE_EXHAUSTED while the store refuses
    * writes, and once it has failed
    */
  def tryWrite(writes: Seq[JobWrite]): Seq[Boolean] =
    checkRecording()
    try
      commit(writes)
    catch
      case NonFatal(e) if store.hasFailed =>
        throw failed(e)

  /** Why the store records nothing more until the server restarts, if so */
  def failure: Option[String] = Option.when(store.hasFailed)(failedMessage(config))

  /** Fails with RESOURCE_EXHAUSTED once the store has failed: a job it lacks may still exist */
  def checkRecording(): Unit =
    if store.hasFailed then
      throw failed(null)

  private def failed(cause: Throwable): WvletLangException = StatusCode
    .RESOURCE_EXHAUSTED
    .newException(failedMessage(config), cause)

  private def commit(writes: Seq[JobWrite]): Seq[Boolean] = withTransaction { tx =>
    writes.map(applyWrite(tx, _))
  }

  private def applyWrite(tx: Transaction, w: JobWrite): Boolean =
    w match
      case JobWrite.Create(job) =>
        checkId(job.jobId)
        if tx.get(rowKey(job.jobId)).isDefined then
          false
        else
          tx.put(indexKey(job), Bytes.empty)
          job.spec.flowRunId.foreach(id => tx.put(runKey(id), Bytes(job.jobId)))
          for
            task         <- job.spec.task
            (key, value) <- task.name.map(TaskLabels.NameKey -> _) ++ task.labels
          do
            val label = JobLabel(job.jobId, key, value)
            tx.put(labelKey(job.jobId, key), Bytes(labelWeaver.toJson(label)))
          put(tx, job, None)
          true
      case JobWrite.Start(jobId, attemptId, at, target, querier) =>
        val applied =
          update(tx, jobId, attemptId) { j =>
            Option.when(j.state == JobState.QUEUED)(
              j.copy(
                state = JobState.RUNNING,
                startedAt = Some(at),
                target = target.getOrElse(j.target)
              )
            )
          }
        if applied && querier.isDefined then
          updateLaunch(tx, jobId, attemptId)(_.copy(querier = querier))
        applied
      case JobWrite.Launch(launch) =>
        val applies = readJob(tx, launch.jobId).exists(j =>
          j.attemptId == launch.attemptId && j.state == JobState.QUEUED
        )
        if applies then
          putLaunch(tx, launch)
        applies
      case JobWrite.Claim(jobId, attemptId, tokenHash) =>
        readLaunch(tx, jobId, attemptId).exists(_.tokenHash.isEmpty) &&
        updateLaunch(tx, jobId, attemptId)(_.copy(tokenHash = Some(tokenHash)))
      case JobWrite.Contest(jobId, attemptId) =>
        updateLaunch(tx, jobId, attemptId)(_.copy(isContested = true))
      case JobWrite.Launched(jobId, attemptId, container) =>
        updateLaunch(tx, jobId, attemptId)(_.copy(container = Some(container)))
      case JobWrite.Resume(jobId, attemptId, newAttemptId, at) =>
        update(tx, jobId, attemptId, Some(at -> "Resumed after the server restarted")) { j =>
          Option.when(!j.state.isFinished)(
            j.copy(
              attemptId = newAttemptId,
              state = JobState.RUNNING,
              startedAt = j.startedAt.orElse(Some(at))
            )
          )
        }
      case JobWrite.RequestCancel(jobId, attemptId, at) =>
        update(tx, jobId, attemptId, Some(at -> "Asked to stop")) { j =>
          Option.when(j.state == JobState.RUNNING && j.cancelRequestedAt.isEmpty)(
            j.copy(cancelRequestedAt = Some(at))
          )
        }
      case JobWrite.Finish(
            jobId,
            attemptId,
            state,
            at,
            code,
            error,
            rows,
            clusterQueries,
            exitCode,
            usage,
            earlierUsage
          ) =>
        require(state.isFinished, s"Not a final state: ${state}")
        val applied =
          update(tx, jobId, attemptId) { j =>
            Option.when(!j.state.isFinished)(
              j.copy(
                state = state,
                finishedAt = Some(at),
                statusCode = code,
                error = error,
                resultRows = rows,
                exitCode = exitCode
              )
            )
          }
        if applied then
          for
            (q, part) <- clusterQueries.zipWithIndex
            stage     <- q.stages
          do
            val s = JobStage(jobId, part, q.id, q.attempt, q.runMillis, stage)
            tx.put(stageKey(jobId, part, stage.id), Bytes(stageWeaver.toJson(s)))
          for
            // The runs that ended on another engine first, so that the job shows its last one
            u <- earlierUsage ++ usage
            t <- u.template
          do
            putRun(tx, t, TemplateRun.of(jobId, t, u, at))
          for
            u <- QueryUsage.total(earlierUsage ++ usage)
            j <- readJob(tx, jobId)
          do
            val row = JobUsage(jobId, j.ownerUser, j.ownerOrg, at, u)
            tx.put(usageKey(at, jobId), Bytes(usageWeaver.toJson(row)))
        applied
      case JobWrite.Requeue(jobId, attemptId, newAttemptId, queue, target) =>
        update(tx, jobId, attemptId) { j =>
          Option.when(j.state == JobState.QUEUED)(
            j.copy(attemptId = newAttemptId, queue = queue, target = target)
          )
        }

  // Adds a run to those of its template, and deletes the ones that are then too many
  private def putRun(tx: Transaction, t: QueryTemplate, run: TemplateRun): Unit =
    val before =
      tx.scanPrefix(templatePrefix(t)).map((k, v) => k -> runWeaver.fromJson(v.utf8)).toSeq
    val number = before.headOption.fold(0L)(_._2.number) + 1
    val key    = templateKey(t, number)
    tx.put(key, Bytes(runWeaver.toJson(run.copy(number = number))))
    tx.put(runOfJobKey(run.jobId), key)
    val dropped = before
      .groupBy(_._2.engines)
      .toSeq
      .flatMap { (engines, runs) =>
        runs.drop(
          if engines == run.engines then
            RunsPerEngine - 1
          else
            RunsPerEngine
        )
      }
    dropped.foreach((k, _) => tx.delete(k))
    // A job may have several runs, and names the last of them that is kept
    val kept = before.filterNot((k, _) => dropped.exists(_._1 == k))
    dropped
      .map(_._2.jobId)
      .distinct
      .filterNot(_ == run.jobId)
      .foreach { jobId =>
        kept.find(_._2.jobId == jobId) match
          case Some((k, _)) =>
            tx.put(runOfJobKey(jobId), k)
          case None =>
            tx.delete(runOfJobKey(jobId))
      }

  end putRun

  /**
    * The latest runs of a template on each engine, newest first. The template holds whose runs they
    * are, so a caller who finds it with their own [[JobStore.templateScope]] sees only their own
    */
  def runsOf(template: QueryTemplate): Seq[TemplateRun] = reading {
    _.scanPrefix(templatePrefix(template)).map((_, v) => runWeaver.fromJson(v.utf8)).toSeq
  }

  /** What the query of a job used, if it is among the kept runs of its template */
  def runOfJob(jobId: String): Option[TemplateRun] = reading { tx =>
    tx.get(runOfJobKey(jobId)).flatMap(tx.get).map(v => runWeaver.fromJson(v.utf8))
  }

  override def foreachUsage(from: Instant, until: Instant)(f: JobUsage => Unit): Unit =
    val end  = usageKey(until, "")
    var next = Option(usageKey(from, ""))
    while next.isDefined do
      val page = reading(_.scan(next.get, Some(end), UsageScanBatch))
      page.foreach((_, v) => f(usageWeaver.fromJson(v.utf8)))
      next = page.lastOption.filter(_ => page.size == UsageScanBatch).map(l => successor(l._1))

  private def putLaunch(tx: Transaction, l: TaskLaunch): Unit = tx.put(
    launchKey(l.jobId, l.attemptId),
    Bytes(launchWeaver.toJson(l))
  )

  private def readLaunch(tx: Transaction, jobId: String, attemptId: String): Option[TaskLaunch] = tx
    .get(launchKey(jobId, attemptId))
    .map(v => launchWeaver.fromJson(v.utf8))

  private def updateLaunch(tx: Transaction, jobId: String, attemptId: String)(
      f: TaskLaunch => TaskLaunch
  ): Boolean =
    val found = readLaunch(tx, jobId, attemptId)
    found.foreach(l => putLaunch(tx, f(l)))
    found.isDefined

  // `event` is the time and message of a change that isn't a change of the state
  private def update(
      tx: Transaction,
      jobId: String,
      attemptId: String,
      event: Option[(Instant, String)] = None
  )(f: JobInfo => Option[JobInfo]): Boolean =
    readJob(tx, jobId).filter(_.attemptId == attemptId).flatMap(f) match
      case Some(next) =>
        put(tx, next, event.map(_._2).orElse(next.error), event.map(_._1))
        true
      case None =>
        false

  // Writes the job's row, its active-job entry, and an event of its new state
  private def put(
      tx: Transaction,
      job: JobInfo,
      message: Option[String],
      eventAt: Option[Instant] = None
  ): Unit =
    tx.put(rowKey(job.jobId), Bytes(jobWeaver.toJson(job)))
    job
      .spec
      .task
      .foreach { t =>
        val machine = job.startedAt.map(_ => job.target)
        tx.put(
          taskKey(job.jobId),
          Bytes(taskWeaver.toJson(JobTask(job.jobId, machine, t, job.exitCode)))
        )
      }
    if job.state.isFinished then
      tx.delete(activeKey(job.jobId))
    else
      tx.put(activeKey(job.jobId), Bytes.empty)
    val seq = tx.scanPrefix(eventPrefix(job.jobId)).size.toLong
    val at  = eventAt.orElse(job.finishedAt).orElse(job.startedAt).getOrElse(job.createdAt)
    val e   = JobEvent(job.jobId, seq, at, job.state, job.attemptId, job.statusCode, message)
    tx.put(eventKey(job.jobId, seq), Bytes(eventWeaver.toJson(e)))

  /** The job `jobId`, if the store holds it */
  def get(jobId: String): Option[JobInfo] = reading(readJob(_, jobId))

  /** The launch of an attempt of a pool's task */
  def launchOf(jobId: String, attemptId: String): Option[TaskLaunch] = reading(
    readLaunch(_, jobId, attemptId)
  )

  /** The newest job of flow run `runId`, if the store holds it */
  def latestJobOfRun(runId: String): Option[JobInfo] = reading { tx =>
    tx.get(runKey(runId)).flatMap(id => readJob(tx, id.utf8))
  }

  /** The stored changes of queue settings */
  def queueLimits: Map[QueuePath, StoredLimits] = reading { tx =>
    tx.scanPrefix(QueuePrefix)
      .map((k, v) =>
        QueuePath.parse(k.slice(QueuePrefix.length, k.length).utf8) -> limitsWeaver.fromJson(v.utf8)
      )
      .toMap
  }

  /** Stores the changed settings of a queue, or forgets them */
  def setQueueLimits(queue: QueuePath, limits: Option[StoredLimits]): Unit = withTransaction { tx =>
    val key = QueuePrefix ++ Bytes(queue.toString)
    limits match
      case Some(l) =>
        tx.put(key, Bytes(limitsWeaver.toJson(l)))
      case None =>
        tx.delete(key)
  }

  /** What job `jobId` ran on the cluster, in order; empty until it finishes */
  def clusterQueries(jobId: String): Seq[ClusterQuery] =
    val stages = reading { tx =>
      tx.scanPrefix(stagePrefix(jobId)).map((_, v) => stageWeaver.fromJson(v.utf8))
    }
    stages
      .groupBy(_.part)
      .toSeq
      .sortBy(_._1)
      .map { (_, ss) =>
        val q = ss.head
        ClusterQuery(
          q.clusterQueryId,
          q.attempt,
          running = false,
          q.queryMillis,
          ss.map(_.stage).toSeq
        )
      }

  /** The state changes of job `jobId`, oldest first */
  def events(jobId: String): Seq[JobEvent] = reading { tx =>
    tx.scanPrefix(eventPrefix(jobId)).map((_, v) => eventWeaver.fromJson(v.utf8))
  }

  /**
    * The jobs matching `request` that `visible` accepts, newest first. The page token names the
    * last job of the page, so pages stay stable while jobs arrive. A page reads at most `maxScan`
    * jobs of the history
    */
  def list(
      request: JobListRequest,
      visible: JobInfo => Boolean,
      maxScan: Int = MaxListScan
  ): JobList =
    val limit = request.limit.max(1).min(JobListRequest.MaxLimit)
    val start = request
      .pageToken
      .map(t => successor(parseToken(t)))
      .orElse(request.createdBefore.map(olderThan))
      .getOrElse(IndexPrefix)
    val until = request
      .createdAfter
      .map(a => IndexPrefix ++ Bytes.ofLong(descending(a)))
      .orElse(Bytes.prefixEnd(IndexPrefix))
    def isInRange(k: Bytes) = k >= start && until.forall(k < _)
    if request.states.nonEmpty && request.states.forall(!_.isFinished) then
      // Clients poll for these, and they are few beside the history
      val found = active()
        .map(j => indexKey(j) -> j)
        .filter((k, j) => isInRange(k) && matches(request, j) && visible(j))
        .sortBy(_._1)
      val page = found.take(limit)
      JobList(
        page.map(_._2),
        page.lastOption.filter(_ => found.size > limit).map(l => tokenOf(l._1))
      )
    else
      listHistory(request, visible, start, until, limit, maxScan)

  end list

  private def listHistory(
      request: JobListRequest,
      visible: JobInfo => Boolean,
      start: Bytes,
      until: Option[Bytes],
      limit: Int,
      maxScan: Int
  ): JobList = reading { tx =>
    val out      = IndexedSeq.newBuilder[JobInfo]
    var n        = 0
    var scanned  = 0
    var from     = start
    var lastKey  = Option.empty[Bytes]
    var finished = false
    // A page reads at most maxScan jobs, so a filter that matches few jobs doesn't read the
    // whole history per call: the page then ends early with a token to continue from
    while !finished && n < limit && scanned < maxScan do
      val batch = ListScanBatch.min(maxScan - scanned)
      val page  = tx.scan(from, until, batch)
      page.foreach { (k, _) =>
        if n < limit then
          scanned += 1
          lastKey = Some(k)
          readJob(tx, jobIdOfIndex(k))
            .filter(j => matches(request, j) && visible(j))
            .foreach { j =>
              out += j
              n += 1
            }
      }
      if page.size < batch then
        finished = true
      else
        from = successor(page.last._1)
    val next = lastKey.filter(_ => !finished || n == limit).map(tokenOf)
    JobList(out.result(), next)
  }

  end listHistory

  private def matches(r: JobListRequest, j: JobInfo): Boolean =
    (r.kinds.isEmpty || r.kinds.contains(j.kind)) &&
      (r.states.isEmpty || r.states.contains(j.state)) && r.queue.forall(_ == j.queue) && (
        r.labels.isEmpty ||
          j.spec.task.exists(t => r.labels.forall((k, v) => t.labels.get(k).contains(v)))
      )

  /** Jobs that are not finished, such as those a stopped server left */
  def active(): Seq[JobInfo] = reading { tx =>
    tx.scanPrefix(ActivePrefix).flatMap((k, _) => readJob(tx, k.slice(2, k.length).utf8))
  }

  /**
    * Ends the jobs a previous server process left, except for queued flow runs, which can still
    * run, and tasks, whose runners go on without the server ([[MachineTasks]] takes them up).
    * Queries and statements depend on its in-memory sessions and results, so they are FAILED,
    * unless `keep` says that the cluster goes on with them, and a flow run that had started is
    * LOST: it can be resumed, but never goes on by itself. `why` adds to the error of a query that
    * the cluster could have gone on with. Returns how many were ended
    */
  def recover(
      at: Instant,
      keep: JobInfo => Boolean = _ => false,
      why: JobInfo => Option[String] = _ => None
  ): Int =
    val ends = active()
      .filterNot(keep)
      .flatMap { j =>
        val end =
          (j.kind, j.state) match
            case (JobKind.FLOW_RUN, JobState.QUEUED) | (JobKind.TASK, _) =>
              None
            case (JobKind.FLOW_RUN, _) =>
              Some(JobState.LOST -> "The server stopped while the run was in progress")
            case _ =>
              val reason = why(j).fold("")(r => s", and it can't go on: ${r}")
              Some(JobState.FAILED -> s"The server restarted before the job finished${reason}")
        end.map((state, message) =>
          JobWrite.Finish(
            j.jobId,
            j.attemptId,
            state,
            at,
            Some(StatusCode.SERVER_RESTARTED.name),
            Some(message)
          )
        )
      }
    if ends.nonEmpty then
      write(ends)
      info(s"Ended ${ends.size} jobs that the previous server process left")
    ends.size

  end recover

  /**
    * Deletes finished jobs created before `now` minus the retention, with their events and stages.
    * The mirror carries the deletes into `wvlet_server`. Returns how many were deleted
    */
  def sweep(now: Instant): Int =
    val cutoff  = now.minus(config.retention)
    var from    = olderThan(cutoff)
    var deleted = 0
    var more    = true
    while more && !closed do
      val (scanned, n) = withTransaction { tx =>
        val page = tx.scan(from, Bytes.prefixEnd(IndexPrefix), SweepBatch)
        var n    = 0
        page.foreach { (k, _) =>
          val jobId = jobIdOfIndex(k)
          // A job still active is kept until it ends
          val job = readJob(tx, jobId)
          if !job.exists(!_.state.isFinished) then
            job
              .flatMap(_.spec.flowRunId)
              .map(runKey)
              .filter(rk => tx.get(rk).exists(_.utf8 == jobId))
              .foreach(tx.delete)
            tx.delete(k)
            tx.delete(rowKey(jobId))
            tx.delete(activeKey(jobId))
            job
              .flatMap(_.finishedAt)
              .map(usageKey(_, jobId))
              .filter(tx.get(_).isDefined)
              .foreach(tx.delete)
            if job.exists(_.spec.task.isDefined) then
              tx.delete(taskKey(jobId))
              tx.scanPrefix(labelPrefix(jobId)).foreach((lk, _) => tx.delete(lk))
              tx.scanPrefix(launchPrefix(jobId)).foreach((lk, _) => tx.delete(lk))
            tx.get(runOfJobKey(jobId))
              .foreach { rk =>
                tx.get(rk)
                  .map(v => runWeaver.fromJson(v.utf8).template)
                  .foreach { t =>
                    tx.scanPrefix(templatePrefix(t))
                      .filter((_, v) => runWeaver.fromJson(v.utf8).jobId == jobId)
                      .toSeq
                      .foreach((k, _) => tx.delete(k))
                  }
                tx.delete(runOfJobKey(jobId))
              }
            tx.scanPrefix(eventPrefix(jobId)).foreach((ek, _) => tx.delete(ek))
            tx.scanPrefix(stagePrefix(jobId)).foreach((sk, _) => tx.delete(sk))
            n += 1
          end if
        }
        (page, n)
      }
      deleted += n
      more = scanned.size == SweepBatch
      scanned.lastOption.foreach(e => from = successor(e._1))
    end while
    if deleted > 0 then
      info(s"Deleted ${deleted} jobs older than ${config.retention}")
    deleted

  end sweep

  /** Deletes the files of `wvlet_server` that only its expired versions read */
  def expireMirror(now: Long = System.currentTimeMillis()): Unit = mirror.foreach { m =>
    val e = m.expire(now)
    if e.files > 0 then
      info(s"Deleted ${e.files} files (${e.bytes} bytes) of expired versions of the job history")
  }

  /** Mirrors the job changes not yet in `wvlet_server`; the version mirrored, if any */
  def cut(): Option[Long] = mirror.flatMap(_.cut())

  /** Waits until the mirror's running compactions finished */
  private[job] def awaitMirror(): Unit = mirror.foreach(_.awaitCompaction())

  /** The OLTP version of the newest change */
  def version: Long = store.currentVersion

  override def close(): Unit =
    if !closed then
      closed = true
      // Not shutdownNow: a running cut or sweep finishes, and close's own cut never overlaps it
      timers.shutdown()
      if !timers.awaitTermination(closeWaitMillis, TimeUnit.MILLISECONDS) then
        warn("A job store mirror cut or sweep is still running at close")
      try
        quietly("mirror")(cut())
        mirror.foreach(_.close())
      finally
        try store.close()
        finally lock.releaseWhen(store.hasStopped && timers.isTerminated)

  private def readJob(tx: Transaction, jobId: String): Option[JobInfo] = tx
    .get(rowKey(jobId))
    .map(v => jobWeaver.fromJson(v.utf8))

  private def reading[A](body: Transaction => A): A =
    val tx = store.begin()
    try body(tx)
    finally tx.rollback()

  private def withTransaction[A](body: Transaction => A): A =
    var attempt = 0
    while true do
      val tx = store.begin()
      try
        val result = body(tx)
        tx.commit()
        return result
      catch
        case e: WvletLangException
            if e.statusCode == StatusCode.COMMIT_CONFLICT && attempt < MaxRetries =>
          attempt += 1
          tx.rollback()
        case e: Throwable =>
          tx.rollback()
          throw e
    throw IllegalStateException("unreachable")

end JobStore

object JobStore extends LogSupport:
  /** The version of the store's layout and row encoding; another version moves the store aside */
  val FormatVersion: Int = 9

  private[job] def failedMessage(config: JobStoreConfig): String =
    val recovery =
      if config.log.isEmpty then
        "Look for a full or failing disk under jobsDir, then restart the server"
      else
        // A restart takes the log over
        "If another server uses the same jobLog, it has taken over: use that one, and stop this " +
          "server. If not, check the access to the object store, then restart the server"
    "The server can't write to its job store any more, so it can't start tasks and flow runs, or " +
      s"record queries. ${recovery}"

  // The versions before have the same mirrored columns, and lack only optional fields and the keys
  // of what they didn't hold: flow runs (2), tasks (2 and 3), the labels of tasks (2 to 4),
  // history marks (2 to 5), launches (2 to 6), the runs of templates (2 to 7), and the usage of
  // each query. The mirror adds their tables with its next cut
  private val ReadableVersions = Set(2, 3, 4, 5, 6, 7, 8, FormatVersion)

  private val FormatFile = "format.json"

  /** The folder name of the L-Store database the jobs are mirrored into */
  val MirrorDatabase: String = "wvlet_server"

  /**
    * The most runs of a template that are kept for each engine. [[DispatchOptions.window]] of them
    * count
    */
  val RunsPerEngine: Int = DispatchOptions().window

  /** Whose runs a query of `user` adds to: the ones of nobody else, even one of the same name */
  def templateScope(user: Principal, profile: Option[String]): TemplateScope = TemplateScope(
    // With the length, so that an organization and a user can't be read as two others
    s"${user.isAdmin}/${user.org.fold("")(o => s"${o.length}:${o}")}/${user.user}",
    profile.getOrElse("")
  )

  /** The folder under [[JobStoreConfig.log]] and its layout version */
  val LogFolder: String = s"v${ObjectCommitLog.LayoutVersion}"

  /** The folder in [[JobStoreConfig.dir]] with the mirrors of the logs on an object store */
  val LogMirrors: String = s"object-log-${LogFolder}"

  /** What `format.json` of a log on an object store names as its content */
  val LogContent: String = logContentOf(FormatVersion)

  private def logContentOf(version: Int): String = s"wvlet-jobs/${version}"

  // Logs on an object store came with version 3
  private val ReadableLogContents = Set(3, 4, 5, 6, 7, 8).map(logContentOf)

  /** The OLTP source id of the mirror */
  val SourceId: String = "wvlet_server.jobs"

  private val MaxRetries     = 8
  private val ListScanBatch  = 256
  private val MaxListScan    = 10000
  private val SweepBatch     = 500
  private val UsageScanBatch = 1000
  private val RowPrefix      = Bytes("j/")
  private val RunPrefix      = Bytes("r/")
  private val QueuePrefix    = Bytes("q/")
  private val EventPrefix    = Bytes("e/")
  private val StagePrefix    = Bytes("s/")
  private val TaskPrefix     = Bytes("t/")
  private val LabelPrefix    = Bytes("l/")
  private val LaunchPrefix   = Bytes("p/")
  private val TemplatePrefix = Bytes("u/")
  private val RunOfJobPrefix = Bytes("v/")
  private val UsagePrefix    = Bytes("w/")
  private val IndexPrefix    = Bytes("c/")
  private val ActivePrefix   = Bytes("a/")
  private val jobWeaver      = Weaver.of[JobInfo]
  private val eventWeaver    = Weaver.of[JobEvent]
  private val stageWeaver    = Weaver.of[JobStage]
  private val taskWeaver     = Weaver.of[JobTask]
  private val labelWeaver    = Weaver.of[JobLabel]
  private val launchWeaver   = Weaver.of[TaskLaunch]
  private val runWeaver      = Weaver.of[TemplateRun]
  private val usageWeaver    = Weaver.of[JobUsage]
  private val limitsWeaver   = Weaver.of[StoredLimits]
  private val formatWeaver   = Weaver.of[StoreFormat]
  private val asideTimestamp = DateTimeFormatter
    .ofPattern("yyyyMMdd_HHmmss_SSS")
    .withZone(ZoneOffset.UTC)

  private case class StoreFormat(version: Int)

  private def checkId(jobId: String): Unit =
    if jobId.isEmpty || jobId.contains('/') then
      throw StatusCode.INVALID_ARGUMENT.newException(s"Invalid job id: ${jobId}")

  private def rowKey(jobId: String): Bytes    = RowPrefix ++ Bytes(jobId)
  private def runKey(runId: String): Bytes    = RunPrefix ++ Bytes(runId)
  private def activeKey(jobId: String): Bytes = ActivePrefix ++ Bytes(jobId)

  private def taskKey(jobId: String): Bytes = TaskPrefix ++ Bytes(jobId)

  private def labelPrefix(jobId: String): Bytes = LabelPrefix ++ Bytes(jobId) ++ Bytes("/")

  private def labelKey(jobId: String, key: String): Bytes = labelPrefix(jobId) ++ Bytes(key)

  private def launchPrefix(jobId: String): Bytes = LaunchPrefix ++ Bytes(jobId) ++ Bytes("/")

  private def launchKey(jobId: String, attemptId: String): Bytes =
    launchPrefix(jobId) ++ Bytes(attemptId)

  // Newest first: the index key orders by the creation time, descending
  private def descending(at: Instant): Long =
    // A client's filter may be further away than milliseconds can count
    val latest = Instant.ofEpochMilli(Long.MaxValue)
    if at.isAfter(latest) then
      0L
    else if at.isBefore(Instant.EPOCH) then
      Long.MaxValue
    else
      Long.MaxValue - at.toEpochMilli

  private def indexKey(job: JobInfo): Bytes =
    IndexPrefix ++ Bytes.ofLong(descending(job.createdAt)) ++ Bytes(job.jobId)

  private def jobIdOfIndex(k: Bytes): String = k.slice(IndexPrefix.length + 8, k.length).utf8

  private def templatePrefix(t: QueryTemplate): Bytes =
    TemplatePrefix ++ Bytes(s"${t.version}/${t.hash}/")

  private def templateKey(t: QueryTemplate, number: Long): Bytes =
    templatePrefix(t) ++ Bytes.ofLong(Long.MaxValue - number)

  private def runOfJobKey(jobId: String): Bytes = RunOfJobPrefix ++ Bytes(jobId)

  // Oldest first, so that a day is one range
  private def usageKey(endedAt: Instant, jobId: String): Bytes =
    UsagePrefix ++ Bytes.ofLong(endedAt.toEpochMilli.max(0L)) ++ Bytes(jobId)

  private def eventPrefix(jobId: String): Bytes = EventPrefix ++ Bytes(jobId) ++ Bytes("/")

  private def eventKey(jobId: String, seq: Long): Bytes = eventPrefix(jobId) ++ Bytes.ofLong(seq)

  private def stagePrefix(jobId: String): Bytes = StagePrefix ++ Bytes(jobId) ++ Bytes("/")

  private def stageKey(jobId: String, part: Long, stage: Long): Bytes =
    stagePrefix(jobId) ++ Bytes.ofLong(part) ++ Bytes.ofLong(stage)

  // The first index key of the jobs created before `at`
  private def olderThan(at: Instant): Bytes =
    val k = IndexPrefix ++ Bytes.ofLong(descending(at))
    Bytes.prefixEnd(k).getOrElse(k)

  // The smallest key after `k`
  private def successor(k: Bytes): Bytes = k ++ Bytes(Array[Byte](0))

  private def tokenOf(indexKey: Bytes): String = java
    .util
    .HexFormat
    .of()
    .formatHex(indexKey.slice(IndexPrefix.length, indexKey.length).toArray)

  private def parseToken(token: String): Bytes =
    try
      IndexPrefix ++ Bytes(java.util.HexFormat.of().parseHex(token))
    catch
      case e: IllegalArgumentException =>
        throw StatusCode.INVALID_ARGUMENT.newException(s"Invalid page token: ${token}", e)

  private def micros(at: Instant): Long = at.toEpochMilli * 1000L

  /** The `jobs` table of `wvlet_server`: one row per job */
  val jobsSchema: Schema = Schema(
    IndexedSeq(
      Field("job_id", PType.Str),
      Field("kind", PType.Str),
      Field("state", PType.Str),
      Field("queue", PType.Str),
      Field("target", PType.Str),
      Field("attempt_id", PType.Str),
      Field("owner_user", PType.Str),
      Field("owner_org", PType.Str),
      Field("owner_admin", PType.Bool),
      Field("request_id", PType.Str),
      Field("session_id", PType.Str),
      Field("profile", PType.Str),
      Field("statement", PType.Str),
      Field("language", PType.Str),
      Field("project", PType.Str),
      Field("revision", PType.Int64),
      Field("flow", PType.Str),
      Field("created_at", PType.TimestampTz),
      Field("started_at", PType.TimestampTz),
      Field("finished_at", PType.TimestampTz),
      Field("status_code", PType.Str),
      Field("error", PType.Str),
      Field("result_rows", PType.Int64)
    )
  )

  /** The `job_events` table of `wvlet_server`: one row per state change */
  val jobEventsSchema: Schema = Schema(
    IndexedSeq(
      Field("event_id", PType.Str),
      Field("job_id", PType.Str),
      Field("seq", PType.Int64),
      Field("at", PType.TimestampTz),
      Field("state", PType.Str),
      Field("attempt_id", PType.Str),
      Field("status_code", PType.Str),
      Field("message", PType.Str)
    )
  )

  /** The `job_stages` table of `wvlet_server`: one row per cluster stage of a finished job */
  val jobStagesSchema: Schema = Schema(
    IndexedSeq(
      Field("stage_id", PType.Str),
      Field("job_id", PType.Str),
      Field("part", PType.Int64),
      Field("cluster_query_id", PType.Str),
      Field("attempt", PType.Int64),
      Field("query_millis", PType.Int64),
      Field("stage", PType.Int64),
      Field("label", PType.Str),
      Field("inputs", PType.Str),
      Field("status", PType.Str),
      Field("tasks", PType.Int64),
      Field("finished_tasks", PType.Int64),
      Field("retries", PType.Int64),
      Field("output_rows", PType.Int64),
      Field("output_bytes", PType.Int64),
      Field("median_task_millis", PType.Int64),
      Field("max_task_millis", PType.Int64),
      Field("median_input_bytes", PType.Int64),
      Field("max_input_bytes", PType.Int64)
    )
  )

  /** The `job_tasks` table of `wvlet_server`: one row per task */
  val jobTasksSchema: Schema = Schema(
    IndexedSeq(
      Field("job_id", PType.Str),
      Field("machine", PType.Str),
      Field("command", PType.Str),
      Field("folder", PType.Str),
      Field("cpus", PType.Int64),
      Field("memory_bytes", PType.Int64),
      Field("time_limit_seconds", PType.Int64),
      Field("exclusive", PType.Bool),
      Field("exit_code", PType.Int64)
    )
  )

  /** The `job_labels` table of `wvlet_server`: one row per label of a task, its name included */
  val jobLabelsSchema: Schema = Schema(
    IndexedSeq(
      Field("label_id", PType.Str),
      Field("job_id", PType.Str),
      Field("key", PType.Str),
      Field("value", PType.Str)
    )
  )

  /** The `query_runs` table of `wvlet_server`: the latest runs of each query template */
  val queryRunsSchema: Schema = Schema(
    IndexedSeq(
      Field("run_id", PType.Str),
      Field("job_id", PType.Str),
      Field("template", PType.Str),
      Field("number", PType.Int64),
      Field("engines", PType.Str),
      Field("outcome", PType.Str),
      Field("ended_at", PType.TimestampTz),
      Field("queued_millis", PType.Int64),
      Field("wall_millis", PType.Int64),
      Field("cpu_nanos", PType.Int64),
      Field("peak_memory_bytes", PType.Int64),
      Field("spilled_bytes", PType.Int64),
      Field("input_rows", PType.Int64),
      Field("input_bytes", PType.Int64),
      Field("exchanged_bytes", PType.Int64),
      Field("scans", PType.Int64),
      Field("joins", PType.Int64),
      Field("aggregates", PType.Int64),
      Field("sorts", PType.Int64),
      Field("windows", PType.Int64),
      Field("estimated_input_rows", PType.Int64),
      Field("estimated_input_bytes", PType.Int64),
      Field("project", PType.Str),
      Field("flow", PType.Str),
      Field("stage", PType.Str)
    )
  )

  /** The `query_usage` table of `wvlet_server`: one row per query that ended */
  val queryUsageSchema: Schema = Schema(
    IndexedSeq(
      Field("job_id", PType.Str),
      Field("ended_at", PType.TimestampTz),
      Field("user", PType.Str),
      Field("org", PType.Str),
      Field("engines", PType.Str),
      Field("outcome", PType.Str),
      Field("queued_millis", PType.Int64),
      Field("wall_millis", PType.Int64),
      Field("cpu_nanos", PType.Int64),
      Field("peak_memory_bytes", PType.Int64),
      Field("spilled_bytes", PType.Int64),
      Field("input_rows", PType.Int64),
      Field("input_bytes", PType.Int64),
      Field("exchanged_bytes", PType.Int64)
    )
  )

  private def orNull[A](o: Option[A]): Any = o.getOrElse(null)

  private val jobsTable = MirrorTable(
    "jobs",
    RowPrefix,
    jobsSchema,
    "job_id",
    pk => pk.utf8,
    (_, v) =>
      val j = jobWeaver.fromJson(v.utf8)
      IndexedSeq(
        j.jobId,
        j.kind.label,
        j.state.toString,
        j.queue,
        j.target,
        j.attemptId,
        j.ownerUser,
        orNull(j.ownerOrg),
        j.ownerAdmin,
        orNull(j.requestId),
        orNull(j.spec.sessionId),
        orNull(j.spec.profile),
        orNull(j.spec.statement),
        orNull(j.spec.language),
        orNull(j.spec.project),
        orNull(j.spec.revision.map(_.toLong)),
        orNull(j.spec.flow),
        micros(j.createdAt),
        orNull(j.startedAt.map(micros)),
        orNull(j.finishedAt.map(micros)),
        orNull(j.statusCode),
        orNull(j.error),
        orNull(j.resultRows)
      )
  )

  // An event's primary key is the job id, '/', and the 8-byte sequence number
  private def eventIdOf(pk: Bytes): String =
    s"${pk.slice(0, pk.length - 9).utf8}/${Bytes.readLong(pk, pk.length - 8)}"

  private val jobEventsTable = MirrorTable(
    "job_events",
    EventPrefix,
    jobEventsSchema,
    "event_id",
    eventIdOf,
    (pk, v) =>
      val e = eventWeaver.fromJson(v.utf8)
      IndexedSeq(
        eventIdOf(pk),
        e.jobId,
        e.seq,
        micros(e.at),
        e.state.toString,
        e.attemptId,
        orNull(e.statusCode),
        orNull(e.message)
      )
  )

  // A stage's primary key is the job id, '/', and the 8-byte part and stage numbers
  private def stageIdOf(pk: Bytes): String =
    val n = pk.length
    s"${pk.slice(0, n - 17).utf8}/${Bytes.readLong(pk, n - 16)}/${Bytes.readLong(pk, n - 8)}"

  private val jobStagesTable = MirrorTable(
    "job_stages",
    StagePrefix,
    jobStagesSchema,
    "stage_id",
    stageIdOf,
    (pk, v) =>
      val j = stageWeaver.fromJson(v.utf8)
      val s = j.stage
      IndexedSeq(
        stageIdOf(pk),
        j.jobId,
        j.part,
        j.clusterQueryId,
        j.attempt.toLong,
        j.queryMillis,
        s.id.toLong,
        s.label,
        s.inputs.mkString(","),
        s.status.toString,
        s.tasks.toLong,
        s.finishedTasks.toLong,
        s.retries.toLong,
        s.outputRows,
        s.outputBytes,
        s.medianTaskMillis,
        s.maxTaskMillis,
        s.medianInputBytes,
        s.maxInputBytes
      )
  )

  private val jobTasksTable = MirrorTable(
    "job_tasks",
    TaskPrefix,
    jobTasksSchema,
    "job_id",
    pk => pk.utf8,
    (_, v) =>
      val t = taskWeaver.fromJson(v.utf8)
      IndexedSeq(
        t.jobId,
        orNull(t.machine),
        t.task.command,
        orNull(t.task.folder),
        t.task.cpus.toLong,
        t.task.memoryBytes,
        t.task.timeLimitSeconds,
        t.task.exclusive,
        orNull(t.exitCode.map(_.toLong))
      )
  )

  private val jobLabelsTable = MirrorTable(
    "job_labels",
    LabelPrefix,
    jobLabelsSchema,
    "label_id",
    pk => pk.utf8,
    (pk, v) =>
      val l = labelWeaver.fromJson(v.utf8)
      IndexedSeq(pk.utf8, l.jobId, l.key, l.value)
  )

  // A run's primary key is the version and hash of its template, '/', and its number, descending
  private def runIdOf(pk: Bytes): String =
    s"${pk.slice(0, pk.length - 9).utf8}/${Long.MaxValue - Bytes.readLong(pk, pk.length - 8)}"

  private val queryRunsTable = MirrorTable(
    "query_runs",
    TemplatePrefix,
    queryRunsSchema,
    "run_id",
    runIdOf,
    (pk, v) =>
      val r = runWeaver.fromJson(v.utf8)
      IndexedSeq(
        runIdOf(pk),
        r.jobId,
        r.template.hash,
        r.number,
        r.engines.mkString(","),
        r.outcome.toString,
        micros(r.endedAt),
        orNull(r.queuedMillis),
        orNull(r.wallMillis),
        orNull(r.resources.cpuNanos),
        orNull(r.resources.peakMemoryBytes),
        orNull(r.resources.spilledBytes),
        orNull(r.resources.inputRows),
        orNull(r.resources.inputBytes),
        orNull(r.exchangedBytes),
        r.features.scans.toLong,
        r.features.joins.toLong,
        r.features.aggregates.toLong,
        r.features.sorts.toLong,
        r.features.windows.toLong,
        orNull(r.features.inputRows),
        orNull(r.features.inputBytes),
        orNull(r.project),
        orNull(r.flow),
        orNull(r.stage)
      )
  )

  private val queryUsageTable = MirrorTable(
    "query_usage",
    UsagePrefix,
    queryUsageSchema,
    "job_id",
    // The primary key is the 8-byte time of the end and the job id
    pk => pk.slice(8, pk.length).utf8,
    (_, v) =>
      val u = usageWeaver.fromJson(v.utf8)
      IndexedSeq(
        u.jobId,
        micros(u.endedAt),
        u.user,
        orNull(u.org),
        u.usage.engines.mkString(","),
        u.usage.outcome.toString,
        orNull(u.usage.queuedMillis),
        orNull(u.usage.wallMillis),
        orNull(u.usage.resources.cpuNanos),
        orNull(u.usage.resources.peakMemoryBytes),
        orNull(u.usage.resources.spilledBytes),
        orNull(u.usage.resources.inputRows),
        orNull(u.usage.resources.inputBytes),
        orNull(u.usage.exchangedBytes)
      )
  )

  /** The mirror of the store's tables into `wvlet_server` */
  val mirrorConfig: MirrorConfig = MirrorConfig(
    SourceId,
    Seq(
      jobsTable,
      jobEventsTable,
      jobStagesTable,
      jobTasksTable,
      jobLabelsTable,
      queryRunsTable,
      queryUsageTable
    )
  ).withAuthor("wvlet-server")

  /**
    * Opens the store in `config.dir`, or the one whose log is at `config.log`, creating it when
    * missing, and holds the folder's lock until [[JobStore.close]]. Call [[JobStore.start]] to run
    * the mirror and retention timers.
    *
    * @param onLocked
    *   called with a log on an object store, once this process has the folder's lock and before it
    *   takes the log over, so that a second server on the same host takes nothing from the first
    */
  def open(config: JobStoreConfig, onLocked: () => Unit = () => ()): JobStore =
    config.log match
      case Some(uri) =>
        openLog(config, uri, onLocked)
      case None =>
        openLocal(config, OltpStore.open(_))

  // Upgrades the label of a log that an older readable version wrote; otherwise moves or deletes
  // nothing, on the object store or in the folder's local store
  private def openLog(config: JobStoreConfig, uri: String, onLocked: () => Unit): JobStore =
    val ((log, store), lock) =
      StoreLock.openWith(config.dir) {
        onLocked()
        val log = ObjectCommitLog.open(
          LogDatabases.operatorStorage(s"${uri.stripSuffix("/")}/${LogFolder}"),
          LogContent,
          upgrades = ReadableLogContents,
          parallel = LogCatalog.parallelRequests
        )
        (log, OltpStore(OltpConfig(), log, LsmStore.inMemory()))
      }
    info(s"Jobs are recorded in ${uri} (log ${log.format.id}, version ${store.currentVersion})")
    val mirrorDir = s"${config.dir}/${LogMirrors}/${log.format.id}"
    JobStore(
      config,
      store,
      lock,
      openMirror(store, mirrorDir),
      s"${mirrorDir}/${MirrorDatabase}",
      None,
      () => log.isOwned()
    )

  /**
    * Moves the store aside and starts an empty one only when its files are unreadable to this build
    * ([[isUnreadable]]). Any other failure, such as an I/O error, leaves them and is thrown
    */
  private[job] def openLocal(config: JobStoreConfig, openStore: IOPath => OltpStore): JobStore =
    val dir = IOPath.parse(config.dir)
    FileSystem.createDirectoryIfNotExists(dir)
    val lock  = StoreLock.acquire(config.dir)
    var store = Option.empty[OltpStore]
    // The folder that this open moved files to
    var aside = Option.empty[String]
    try
      // One listing, which fails when the disk does. `exists` would take a store for a missing one
      val names  = FileSystem.list(dir).map(_.fileName).toSet
      val format =
        if names.contains("store") then
          readFormat(dir)
        else
          None
      if !names.contains("store") then
        // A move aside that a crash cut short: a mirror can't follow another store
        if names.contains(MirrorDatabase) then
          aside = Some(moveAside(dir, "its mirror was left without the store"))
      else if !format.exists(ReadableVersions.contains) then
        aside = Some(
          moveAside(
            dir,
            s"format version ${format.map(_.toString).getOrElse("unknown")}, " +
              s"this build reads ${ReadableVersions.toSeq.sorted.mkString(" and ")}"
          )
        )
      try
        store = Some(openStore(dir / "store"))
      catch
        case e: WvletLangException if isUnreadable(e) =>
          val moved = moveAside(dir, s"it failed to open: ${e.getMessage}")
          aside = aside.orElse(Some(moved))
          store = Some(openStore(dir / "store"))
      if aside.isDefined || !format.contains(FormatVersion) then
        writeFormat(dir)
      JobStore(
        config,
        store.get,
        lock,
        openMirror(store.get, config.dir),
        s"${config.dir}/${MirrorDatabase}",
        aside
      )
    catch
      case e: Throwable =>
        try
          store.foreach(_.close())
        catch
          case NonFatal(x) =>
            e.addSuppressed(x)
        lock.releaseWhen(store.forall(_.hasStopped))
        e match
          case NonFatal(_) =>
            throw StatusCode
              .INTERNAL_ERROR
              .newException(
                s"Can't open the job store in ${config.dir}: ${e}. " +
                  s"Its history is kept${aside.fold("")(a => s" in ${a}")}. " +
                  "Start the server again once the cause is fixed",
                e
              )
          case _ =>
            throw e
    end try

  end openLocal

  /** Whether the store found that its files are damaged, or of a format this build can't read */
  private def isUnreadable(e: WvletLangException): Boolean =
    e.statusCode == StatusCode.CORRUPTED_LOG_RECORD ||
      e.statusCode == StatusCode.CORRUPTED_DATA_FILE

  // The mirror of `store` in folder `dir`; None, with a warning, when it can't be opened
  private def openMirror(store: OltpStore, dir: String): Option[MirrorSubscriber] =
    try
      val root         = s"${dir}/${MirrorDatabase}"
      def subscriber() = MirrorSubscriber(
        store,
        new LogWarehouse(root, LogWarehouse.openOrCreate(root)),
        mirrorConfig
      )
      val found = subscriber()
      val m     =
        found.mismatch match
          case Some(reason) =>
            // The store was replaced by an older copy; the next cut seeds a new mirror from it
            found.close()
            moveAside(IOPath.parse(dir), reason, Seq(MirrorDatabase))
            subscriber()
          case None =>
            found
      m.resume()
      Some(m)
    catch
      case NonFatal(e) =>
        warn(s"Job history won't be mirrored into ${MirrorDatabase}: ${e.getMessage}")
        None

  // The version in format.json: None without the file, and -1 when it holds something else. An I/O
  // error is thrown
  private def readFormat(dir: IOPath): Option[Int] =
    try
      // Not readString, which reports bytes that aren't UTF-8 as an I/O error
      val json = String(FileSystem.readBytes(dir / FormatFile), StandardCharsets.UTF_8)
      try
        Some(formatWeaver.fromJson(json).version)
      catch
        case NonFatal(_) =>
          Some(-1)
    catch
      case _: NoSuchFileException =>
        None

  // Replaced as a whole: a file cut short by a full disk or a power loss would make the next open
  // move a good store aside
  private def writeFormat(dir: IOPath): Unit =
    val tmp = dir / s"${FormatFile}.tmp"
    FileSystem.writeString(
      tmp,
      formatWeaver.toJson(StoreFormat(FormatVersion)),
      WriteOptions.default.withSync(true)
    )
    FileSystem.atomicReplace(tmp, dir / FormatFile)
    FileSystem.syncDirectory(dir)

  // Moves `names`, by default the OLTP store and its mirror, to unreadable-<time>/, and returns that
  // folder
  private def moveAside(
      dir: IOPath,
      reason: String,
      names: Seq[String] = Seq("store", MirrorDatabase, FormatFile)
  ): String =
    val aside = dir / s"unreadable-${asideTimestamp.format(Instant.now())}"
    FileSystem.createDirectoryIfNotExists(aside)
    val moved = names.filter(name => FileSystem.exists(dir / name))
    moved.foreach(name => FileSystem.move(dir / name, aside / name))
    warn(s"Moved ${moved.mkString(", ")} of the job store aside to ${aside} (${reason})")
    aside.toString

end JobStore
