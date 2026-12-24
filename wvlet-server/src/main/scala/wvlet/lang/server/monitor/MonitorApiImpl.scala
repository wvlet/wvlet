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
package wvlet.lang.server.monitor

import wvlet.lang.api.v1.monitor.CiJob
import wvlet.lang.api.v1.monitor.CiRun
import wvlet.lang.api.v1.monitor.CiStep
import wvlet.lang.api.v1.monitor.LoadPoint
import wvlet.lang.api.v1.monitor.MachineContainer
import wvlet.lang.api.v1.monitor.MachineLoad
import wvlet.lang.api.v1.monitor.MachineTask
import wvlet.lang.api.v1.monitor.MonitorApi
import wvlet.lang.api.v1.monitor.MonitorLog
import wvlet.lang.api.v1.monitor.MonitorLogRequest
import wvlet.lang.api.v1.monitor.MonitorRequest
import wvlet.lang.api.v1.monitor.MonitorSource
import wvlet.lang.api.v1.monitor.MonitoredCi
import wvlet.lang.api.v1.monitor.MonitoredMachines
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.codegen.SqlGenerator
import wvlet.lang.runner.ThreadManager
import wvlet.lang.runner.WvletScriptRunnerConfig
import wvlet.lang.runner.activity.TaskQueue
import wvlet.lang.runner.connector.ConnectorProvider
import wvlet.lang.server.ScriptRunnerSessions
import wvlet.lang.server.auth.Authenticator.principalOf
import wvlet.uni.http.RequestAttributes
import wvlet.uni.http.ServiceStatus

import scala.annotation.tailrec
import scala.concurrent.duration.Duration
import scala.concurrent.duration.MILLISECONDS

/**
  * [[MonitorApi]] over the tables of scripts/monitor/schema.sql, read with Wvlet queries under the
  * caller's grants
  */
class MonitorApiImpl(sessions: ScriptRunnerSessions, profile: Profile)
    extends MonitorApi
    with AutoCloseable:
  import MonitorApiImpl.*

  override def close(): Unit = sessions.close()

  private def readerFor(attributes: RequestAttributes): MonitorReader = MonitorReader(
    sessions,
    profile,
    principalOf(attributes)
  )

  override def listSources(attributes: RequestAttributes): Seq[MonitorSource] = sourcesOf(
    readerFor(attributes)
  )

  private def sourcesOf(reader: MonitorReader): Seq[MonitorSource] = reader
    .rows("sources", "order by name")
    .map { r =>
      MonitorSource(
        name = r.textOrEmpty("name"),
        kind = r.textOrEmpty("kind"),
        reachable = r.boolean("reachable"),
        checkedAt = r.long("checked_at"),
        lastSeenAt = r.long("last_seen_at"),
        error = r.text("error"),
        syncedAt = r.long("synced_at"),
        cpus = r.int("cpus"),
        memoryBytes = r.long("memory_bytes")
      )
    }

  override def getMachines(
      request: MonitorRequest,
      attributes: RequestAttributes
  ): MonitoredMachines =
    val now    = System.currentTimeMillis()
    val since  = startOf(request, now)
    val point  = ((now - since) / MaxPoints + 1).max(SampleMillis)
    val reader = readerFor(attributes)
    // Live tasks first: one that ends between the reads is then in both, not in neither
    val live  = reader.rows("tasks", "where state in ('running', 'waiting') order by queued_at")
    val ended = reader.rows(
      "tasks",
      s"where state = 'ended' and ended_at >= ${since} order by ended_at desc",
      MaxEndedTasks + 1
    )
    MonitoredMachines(
      nowMillis = now,
      sinceMillis = since,
      pointMillis = point,
      sources = sourcesOf(reader).filter(_.kind == "machine"),
      points = pointsOf(reader, since, point),
      loads = loadsOf(reader, now),
      tasks = (ended.take(MaxEndedTasks) ++ live).map(taskOf).distinctBy(_.id),
      containers = containersOf(reader),
      missing = reader.missing,
      truncated = ended.size > MaxEndedTasks
    )

  end getMachines

  private def pointsOf(reader: MonitorReader, since: Long, point: Long): Seq[LoadPoint] = reader
    .rows(
      "host_samples",
      s"""where sampled_at >= ${since}
         |group by host, (sampled_at / ${point}).floor as n
         |agg
         |  cpu_percent.avg as cpu_percent,
         |  memory_used_bytes.max as memory_used_bytes,
         |  gpu_percent.avg as gpu_percent
         |order by host, n""".stripMargin
    )
    .map { r =>
      LoadPoint(
        host = r.textOrEmpty("host"),
        at = r.long("n").getOrElse(0L) * point,
        cpuPercent = r.double("cpu_percent"),
        memoryUsedBytes = r.long("memory_used_bytes"),
        gpuPercent = r.double("gpu_percent")
      )
    }

  private def loadsOf(reader: MonitorReader, now: Long): Seq[MachineLoad] = reader
    .rows("host_samples", s"where sampled_at >= ${now - LatestLoadMillis} order by sampled_at desc")
    .distinctBy(_.text("host"))
    .map { r =>
      MachineLoad(
        host = r.textOrEmpty("host"),
        sampledAt = r.long("sampled_at").getOrElse(0L),
        cpuPercent = r.double("cpu_percent"),
        load1 = r.double("load1"),
        memoryUsedBytes = r.long("memory_used_bytes"),
        swapUsedBytes = r.long("swap_used_bytes"),
        diskUsedBytes = r.long("disk_used_bytes"),
        diskTotalBytes = r.long("disk_total_bytes"),
        gpuPercent = r.double("gpu_percent")
      )
    }

  private def taskOf(r: MonitorRow): MachineTask = MachineTask(
    id = r.textOrEmpty("id"),
    host = r.textOrEmpty("host"),
    kind = r.textOrEmpty("kind"),
    state = r.textOrEmpty("state"),
    mode = r.textOrEmpty("mode"),
    waitsFor = r.text("waits_for"),
    command = r.textOrEmpty("command"),
    folder = r.text("folder"),
    step = r.text("step"),
    result = r.text("result"),
    queuedAt = r.long("queued_at"),
    startedAt = r.long("started_at"),
    endedAt = r.long("ended_at"),
    lastSeenAt = r.long("last_seen_at")
  )

  private def containersOf(reader: MonitorReader): Seq[MachineContainer] = reader
    .rows("containers", "where ended_at is null order by host, name")
    .map { r =>
      MachineContainer(
        host = r.textOrEmpty("host"),
        containerId = r.textOrEmpty("container_id"),
        name = r.textOrEmpty("name"),
        image = r.textOrEmpty("image"),
        createdAt = r.long("created_at"),
        cpuPercent = r.double("cpu_percent"),
        memoryBytes = r.long("memory_bytes")
      )
    }

  override def getCi(request: MonitorRequest, attributes: RequestAttributes): MonitoredCi =
    val now    = System.currentTimeMillis()
    val since  = startOf(request, now)
    val reader = readerFor(attributes)
    val runs   = reader.rows(
      "ci_runs",
      s"""where (state != 'ended' or updated_at >= ${since}) and coalesce(conclusion, '') != 'skipped'
         |order by run_id desc""".stripMargin,
      MaxCiRuns + 1
    )
    val jobs = reader.rows(
      "ci_jobs",
      s"""where (state != 'ended' or ended_at >= ${since}) and coalesce(conclusion, '') != 'skipped'
         |order by job_id desc""".stripMargin,
      MaxCiJobs + 1
    )
    val oldestJob = jobs.flatMap(_.long("job_id")).minOption.getOrElse(0L)
    val logStates =
      reader
        .rows("ci_logs", s"where job_id >= ${oldestJob} select job_id, state order by job_id desc")
        .flatMap(r => r.long("job_id").zip(r.text("state")))
        .toMap
    MonitoredCi(
      nowMillis = now,
      sinceMillis = since,
      sources = sourcesOf(reader).filter(_.kind == "ci"),
      runs = runs.take(MaxCiRuns).map(runOf),
      jobs = jobs.take(MaxCiJobs).map(jobOf(_, logStates)),
      missing = reader.missing,
      truncated = runs.size > MaxCiRuns || jobs.size > MaxCiJobs
    )

  end getCi

  private def runOf(r: MonitorRow): CiRun = CiRun(
    runId = r.long("run_id").getOrElse(0L),
    repository = r.textOrEmpty("repository"),
    workflow = r.textOrEmpty("workflow"),
    event = r.textOrEmpty("event"),
    branch = r.textOrEmpty("branch"),
    commitSha = r.textOrEmpty("commit_sha"),
    title = r.textOrEmpty("title"),
    pr = r.int("pr"),
    attempt = r.int("attempt").getOrElse(1),
    state = r.textOrEmpty("state"),
    conclusion = r.textOrEmpty("conclusion"),
    createdAt = r.long("created_at"),
    updatedAt = r.long("updated_at")
  )

  private def jobOf(r: MonitorRow, logStates: Map[Long, String]): CiJob =
    val jobId = r.long("job_id").getOrElse(0L)
    CiJob(
      jobId = jobId,
      runId = r.long("run_id").getOrElse(0L),
      workflow = r.textOrEmpty("workflow"),
      name = r.textOrEmpty("name"),
      attempt = r.int("attempt").getOrElse(1),
      runner = r.textOrEmpty("runner"),
      labels = r.textOrEmpty("labels"),
      state = r.textOrEmpty("state"),
      conclusion = r.textOrEmpty("conclusion"),
      queuedAt = r.long("queued_at"),
      startedAt = r.long("started_at"),
      endedAt = r.long("ended_at"),
      logState = logStates.get(jobId)
    )

  override def getLog(request: MonitorLogRequest, attributes: RequestAttributes): MonitorLog =
    val reader = readerFor(attributes)
    val log    =
      (request.taskId, request.jobId) match
        case (Some(taskId), None) =>
          logOf(
            reader,
            "task_logs",
            "task_log_parts",
            s"task_id = ${SqlGenerator.sqlStringLiteral(taskId)}"
          )
        case (None, Some(jobId)) =>
          logOf(reader, "ci_logs", "ci_log_parts", s"job_id = ${jobId}").copy(steps =
            stepsOf(reader, jobId)
          )
        case _ =>
          throw ServiceStatus.INVALID_ARGUMENT_U2.newException("Name either a task or a CI job")
    log.copy(missing = reader.missing)

  private def logOf(
      reader: MonitorReader,
      logs: String,
      logParts: String,
      isTheLog: String
  ): MonitorLog =
    @tailrec
    def read(retries: Int): MonitorLog =
      reader.rows(logs, s"where ${isTheLog}").headOption match
        case None =>
          MonitorLog(state = "none")
        case Some(log) =>
          // A log fetched again can have fewer parts, and the older ones stay
          val stored = log.int("parts").getOrElse(0)
          val parts  = reader.rows(
            logParts,
            s"where ${isTheLog} and part < ${stored} order by part desc",
            MaxLogParts
          )
          // The collector writes the parts before the log's row, so a newer part belongs to a
          // log that is being replaced
          val fetchedAt = log.long("fetched_at")
          if retries > 0 &&
            fetchedAt.exists(at => parts.exists(_.long("fetched_at").exists(_ > at)))
          then
            Thread.sleep(LogRetryMillis)
            read(retries - 1)
          else
            val text = parts.reverseIterator.flatMap(_.text("text")).mkString
            MonitorLog(
              state = log.textOrEmpty("state"),
              text = text.takeRight(MonitorApi.MaxLogChars),
              truncated =
                log.boolean("truncated") || stored > parts.size ||
                  text.length > MonitorApi.MaxLogChars,
              fetchedAt = fetchedAt,
              error = log.text("error")
            )
    read(LogRetries)

  end logOf

  private def stepsOf(reader: MonitorReader, jobId: Long): Seq[CiStep] = reader
    .rows("ci_steps", s"where job_id = ${jobId} order by number")
    .map { r =>
      CiStep(
        number = r.int("number").getOrElse(0),
        name = r.textOrEmpty("name"),
        state = r.textOrEmpty("state"),
        conclusion = r.textOrEmpty("conclusion"),
        startedAt = r.long("started_at"),
        endedAt = r.long("ended_at")
      )
    }

end MonitorApiImpl

object MonitorApiImpl:
  /** The points of a load curve, which bound what a page draws */
  private val MaxPoints = 720

  /** How often the sampler looks. A shorter point would leave gaps */
  private val SampleMillis = 10_000L

  private val LatestLoadMillis  = 60_000L
  private val MaxEndedTasks     = 2_000
  private val MaxCiRuns         = 2_000
  private val MaxCiJobs         = 10_000
  private val MaxLogParts       = 100
  private val LogRetries        = 3
  private val LogRetryMillis    = 200L
  private val AuditPeriodMillis = 60L * 60 * 1000

  private def startOf(request: MonitorRequest, now: Long): Long = request
    .sinceMillis
    .max(now - MonitorApi.MaxWindowMillis)
    .min(now)

  /** Reads the monitor of the server that `config` belongs to, with sessions of its own */
  def of(
      workEnv: WorkEnv,
      config: WvletScriptRunnerConfig,
      connectorProvider: ConnectorProvider,
      threadManager: ThreadManager,
      taskQueue: TaskQueue
  ): MonitorApiImpl = MonitorApiImpl(
    ScriptRunnerSessions(
      workEnv,
      config.withAccessAudit(PeriodicAudit(config.accessAudit, AuditPeriodMillis)),
      connectorProvider,
      threadManager,
      taskQueue,
      Duration(MonitorReader.SessionMillis, MILLISECONDS)
    ),
    config.profile
  )

end MonitorApiImpl
