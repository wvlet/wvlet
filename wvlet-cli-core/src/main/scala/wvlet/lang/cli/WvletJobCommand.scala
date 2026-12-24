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
package wvlet.lang.cli

import wvlet.lang.api.StatusCode
import wvlet.lang.api.v1.frontend.FrontendRPC
import wvlet.lang.api.v1.job.JobInfo
import wvlet.lang.api.v1.job.JobList
import wvlet.lang.api.v1.job.JobListRequest
import wvlet.lang.api.v1.job.JobRequest
import wvlet.lang.api.v1.job.JobRetryRequest
import wvlet.lang.api.v1.job.JobState
import wvlet.lang.api.v1.job.MachineInfo
import wvlet.lang.api.v1.job.TaskLogPage
import wvlet.lang.api.v1.job.TaskLogRequest
import wvlet.lang.api.v1.job.TaskSpec
import wvlet.lang.api.v1.job.TaskSubmitRequest
import wvlet.lang.runner.compat.Sleep
import wvlet.lang.runner.connector.WvletServerClient
import wvlet.uni.cli.launcher.argument
import wvlet.uni.cli.launcher.command
import wvlet.uni.cli.launcher.option
import wvlet.uni.http.HttpException

import scala.util.control.NonFatal

/**
  * The `wvlet job` group, shared by the JVM, npm, and Native CLIs: reads the job history of a wvlet
  * server, and cancels and retries its jobs
  */
class WvletJobCommand(opts: WvletCliGlobalOption):

  @command(description = "Show the usage of job commands", isDefault = true)
  def help: Unit = println(
    "Usage: wvlet job list [-q queue] [--state state] [--limit n] | show <id> | cancel <id>" +
      " | retry <id> | submit '<command>' | logs [-f] <id> | machines" +
      " (with --server <url> or -p <profile>)"
  )

  @command(description = "List jobs, newest first")
  def list(
      server: WvletProjectServerOption,
      @option(prefix = "-q,--queue", description = "Only jobs of this queue")
      queue: Option[String] = None,
      @option(
        prefix = "--state",
        description = "Only jobs in this state: queued, running, finished, failed, canceled, lost"
      )
      state: Option[String] = None,
      @option(prefix = "--limit", description = "Number of jobs to show (default: 20)")
      limit: Int = 20
  ): Unit =
    val states = state
      .toSeq
      .map(s =>
        JobState
          .fromName(s.toUpperCase)
          .getOrElse(throw StatusCode.INVALID_ARGUMENT.newException(s"Unknown job state: ${s}"))
      )
    WvletJobCommand.withClient(server) { client =>
      val jobs =
        WvletJobCommand.firstJobs(limit, JobListRequest(states = states, queue = queue))(
          client.JobApi.listJobs(_)
        )
      if jobs.isEmpty then
        println("No jobs found")
      jobs.foreach(j => println(WvletJobCommand.describe(j)))
    }

  @command(description = "Show one job with its statement and error")
  def show(
      server: WvletProjectServerOption,
      @argument(description = "Job id: the id of its query or flow run")
      id: String
  ): Unit =
    WvletJobCommand.withClient(server) { client =>
      println(WvletJobCommand.details(client.JobApi.getJob(JobRequest(id))))
    }

  @command(description = "Cancel a waiting or running job")
  def cancel(
      server: WvletProjectServerOption,
      @argument(description = "Job id")
      id: String
  ): Unit =
    WvletJobCommand.withClient(server) { client =>
      val r = client.JobApi.cancelJob(JobRequest(id))
      println(s"${r.jobId}\t${r.state}")
    }

  @command(description =
    "Run a failed or canceled statement again, or resume a flow run, as a new job"
  )
  def retry(
      server: WvletProjectServerOption,
      @argument(description = "Job id")
      id: String
  ): Unit =
    WvletJobCommand.withClient(server) { client =>
      val r = client.JobApi.retryJob(JobRetryRequest(id))
      println(s"${r.jobId}\t${r.state}")
    }

  @command(description = "Run a shell command on a machine of the server, once it has room")
  def submit(
      server: WvletProjectServerOption,
      @argument(description = "The command line, in quotes")
      commandLine: String,
      @option(
        prefix = "-m,--machine",
        description =
          "The machine to run on (default: any). <machine>-bench is its benchmark cores, beside other " +
            "commands: only for an A/B of at least 5 alternating rounds that looks for 5% or more"
      )
      machine: Option[String] = None,
      @option(prefix = "--cpus", description = "CPUs it needs (default: 1)")
      cpus: Int = 1,
      @option(prefix = "--memory", description = "Memory it needs, such as 8GB (default: 1GB)")
      memory: String = "1GB",
      @option(
        prefix = "--time-limit",
        description = "Stop it after this time, such as 90s, 30m, or 2h (default: 1h)"
      )
      timeLimit: String = "1h",
      @option(prefix = "--exclusive", description = "Run it with nothing else on the machine")
      exclusive: Boolean = false,
      @option(prefix = "-C,--folder", description = "The folder on the machine to run in")
      folder: Option[String] = None,
      @option(
        prefix = "-f,--follow",
        description = "Print its output until it ends, and fail if it fails"
      )
      follow: Boolean = false
  ): Unit =
    val task = TaskSpec(
      commandLine,
      folder = folder,
      machine = machine,
      cpus = cpus,
      memoryBytes = GitSyncTransport.parseSize(memory),
      timeLimitSeconds = WvletJobCommand.parseSeconds(timeLimit),
      exclusive = exclusive
    )
    WvletJobCommand.withClient(server) { client =>
      val r = client.JobApi.submitTask(TaskSubmitRequest(task))
      if follow then
        // Apart from the output of the command
        System.err.println(s"Job ${r.jobId}")
        WvletJobCommand.follow(client, r.jobId, isSubmitted = true)
      else
        println(s"${r.jobId}\t${r.state}")
    }

  end submit

  @command(description = "Print the output of a task")
  def logs(
      server: WvletProjectServerOption,
      @argument(description = "Job id")
      id: String,
      @option(
        prefix = "-f,--follow",
        description = "Print new output until the task ends, and fail if it fails"
      )
      follow: Boolean = false
  ): Unit =
    WvletJobCommand.withClient(server) { client =>
      if follow then
        WvletJobCommand.follow(client, id)
      else
        WvletJobCommand.printLog(client, id)
    }

  @command(description = "List the machines that run tasks, and what is in use on them")
  def machines(server: WvletProjectServerOption): Unit =
    WvletJobCommand.withClient(server) { client =>
      val all = client.MachineApi.listMachines().machines
      if all.isEmpty then
        println("No machines found")
      all.foreach(m => println(WvletJobCommand.describe(m)))
    }

end WvletJobCommand

object WvletJobCommand:
  private val FollowWaitMillis = 15000L

  // Prints what the log has now, and returns the last page
  private def printLog(client: FrontendRPC.RPCSyncClient, id: String): TaskLogPage =
    var page = client.JobApi.getTaskLog(TaskLogRequest(id, offset = Some(0L)))
    print(page.text)
    while page.nextOffset < page.size do
      page = client.JobApi.getTaskLog(TaskLogRequest(id, offset = Some(page.nextOffset)))
      print(page.text)
    page

  /**
    * Repeats a read while the server doesn't answer, such as during its restart, which a task
    * survives. A 4xx answer ends it at once, and other failures end it after `limitMillis`
    */
  private[cli] def untilAnswered[A](
      read: => A,
      limitMillis: Long = 10 * 60 * 1000L,
      clock: () => Long = () => System.currentTimeMillis(),
      sleep: Long => Unit = Sleep.sleepMillis
  ): A =
    val deadline = clock() + limitMillis
    var isFirst  = true
    var answer   = Option.empty[A]
    while answer.isEmpty do
      try
        answer = Some(read)
      catch
        case e: HttpException if e.statusCode.exists(c => c >= 400 && c < 500) =>
          throw e
        case NonFatal(e) if clock() < deadline =>
          if isFirst then
            System.err.println(s"No answer from the server (${e}). Trying again")
          isFirst = false
          sleep(RetryMillis)
    answer.get

  /** Prints a task's output, and why it waits, until it ends. Fails unless it FINISHED */
  private def follow(
      client: FrontendRPC.RPCSyncClient,
      id: String,
      isSubmitted: Boolean = false
  ): Unit =
    var reason      = Option.empty[String]
    def firstPage() = client.JobApi.getTaskLog(TaskLogRequest(id, offset = Some(0L)))
    // A server that never answered, for example at a wrong URL, isn't worth waiting for
    var page =
      if isSubmitted then
        untilAnswered(firstPage())
      else
        firstPage()
    print(page.text)
    while !page.state.exists(_.isFinished) || page.nextOffset < page.size do
      if page.state.contains(JobState.QUEUED) then
        val now = untilAnswered(client.JobApi.getJob(JobRequest(id))).waitingReason
        now.filter(_ => now != reason).foreach(r => System.err.println(s"Waiting: ${r}"))
        reason = now
      page = untilAnswered(
        client
          .JobApi
          .getTaskLog(
            TaskLogRequest(id, offset = Some(page.nextOffset), waitMillis = FollowWaitMillis)
          )
      )
      print(page.text)
    val job = untilAnswered(client.JobApi.getJob(JobRequest(id)))
    if job.state != JobState.FINISHED then
      throw StatusCode
        .TASK_FAILED
        .newException(s"Job ${id} is ${job.state}${job.error.map(e => s": ${e}").getOrElse("")}")

  end follow

  /** Seconds of a time such as `90s`, `30m`, `2h`, or `1d` */
  def parseSeconds(s: String): Long =
    val Pattern = "(\\d{1,9})([smhd])".r
    s.trim match
      case Pattern(n, unit) =>
        n.toLong * Map("s" -> 1L, "m" -> 60L, "h" -> 3600L, "d" -> 86400L)(unit)
      case _ =>
        throw StatusCode.INVALID_ARGUMENT.newException(s"Not a time (like 90s, 30m, or 2h): ${s}")

  private def gigabytes(bytes: Long): String = f"${bytes.toDouble / (1L << 30)}%.1f GB"

  /** One line of `wvlet job machines` */
  def describe(m: MachineInfo): String =
    val runner =
      if m.isConnected then
        "connected"
      else
        "no runner"
    Seq(
      m.name,
      runner,
      s"${m.tasks} tasks",
      s"${m.usedCpus} of ${m.cpus} CPUs",
      s"${gigabytes(m.usedMemoryBytes)} of ${gigabytes(m.memoryBytes)}"
    ).appendedAll(m.benchCores.map(c => s"cores ${c} as ${m.name}-bench")).mkString("\t")

  /**
    * The first `limit` jobs over the pages of `fetch`. A page may hold fewer jobs than asked for,
    * even none, and still have a next one: the server reads a bounded number of jobs per page
    */
  def firstJobs(limit: Int, request: JobListRequest)(
      fetch: JobListRequest => JobList
  ): Seq[JobInfo] =
    def ask(n: Int, token: Option[String]) = fetch(
      request.copy(limit = n.min(JobListRequest.MaxLimit), pageToken = token)
    )
    var page = ask(limit, None)
    var jobs = page.jobs
    while jobs.size < limit && page.nextPageToken.isDefined do
      page = ask(limit - jobs.size, page.nextPageToken)
      jobs ++= page.jobs
    jobs

  private val HeadLength = 80

  private val RetryMillis = 5000L

  /** Run `body` with an RPC client of the server the options name */
  def withClient[U](server: WvletProjectServerOption)(body: FrontendRPC.RPCSyncClient => U): U =
    val (url, token) = server.endpoint
    val client       = WvletServerClient.newRPCClient(url, token)
    try body(client)
    finally client.close()

  // The flow of a flow run, with the revision of its project
  private def flowOf(j: JobInfo): Option[String] = j
    .spec
    .flow
    .map { f =>
      val of = j.spec.project.map(p => s"${p}${j.spec.revision.map(r => s"@${r}").getOrElse("")}: ")
      s"${of.getOrElse("")}flow ${f}"
    }

  private def commandOf(j: JobInfo): Option[String] = j.spec.task.map(_.command)

  // Where a task runs, and what it asked for
  private def needsOf(j: JobInfo): Option[String] = j
    .spec
    .task
    .map { t =>
      // The CPUs and memory that it asked for say little then: it can use all of them
      val size =
        if t.exclusive then
          "the machine alone"
        else
          s"${t.cpus} CPUs, ${gigabytes(t.memoryBytes)}"
      // Its machine is another line
      val part = t.machine.filter(_ != j.target).map(m => s", on ${m}").getOrElse("")
      s"${size}, at most ${t.timeLimitSeconds} s${part}"
    }

  /** One line of `wvlet job list` */
  def describe(j: JobInfo): String =
    val statement = j
      .spec
      .statement
      .orElse(flowOf(j))
      .orElse(commandOf(j))
      .getOrElse("")
      .trim
      .replaceAll("\\s+", " ")
    val head =
      if statement.length > HeadLength then
        s"${statement.take(HeadLength)}..."
      else
        statement
    Seq(
      j.jobId,
      j.state.toString,
      j.queue,
      j.ownerUser,
      WvletProjectCommand.utcTime(j.createdAt.toEpochMilli),
      head
    ).appendedAll(
        Option.when(!j.state.isFinished && j.spec.task.exists(_.exclusive))(
          "needs the machine alone"
        )
      )
      .appendedAll(j.waitingReason.map(r => s"waiting: ${r}"))
      .mkString("\t")

  /** The text of `wvlet job show` */
  def details(j: JobInfo): String =
    def time(t: Option[java.time.Instant]) = t.map(x => WvletProjectCommand.utcTime(x.toEpochMilli))
    val error = j.error.map(e => j.statusCode.map(c => s"${c}: ${e}").getOrElse(e))
    Seq(
      "job"       -> Some(j.jobId),
      "kind"      -> Some(j.kind.label),
      "state"     -> Some(j.state.toString),
      "queue"     -> Some(j.queue),
      "owner"     -> Some(j.ownerUser),
      "org"       -> j.ownerOrg,
      "waiting"   -> j.waitingReason,
      "created"   -> time(Some(j.createdAt)),
      "started"   -> time(j.startedAt),
      "finished"  -> time(j.finishedAt),
      "rows"      -> j.resultRows.map(_.toString),
      "error"     -> error,
      "flow"      -> flowOf(j),
      "run"       -> j.spec.flowRunId,
      "machine"   -> j.spec.task.map(_ => j.target),
      "needs"     -> needsOf(j),
      "folder"    -> j.spec.task.flatMap(_.folder),
      "exit code" -> j.exitCode.map(_.toString),
      "command"   -> commandOf(j),
      "statement" -> j.spec.statement
    ).collect { case (k, Some(v)) =>
        s"${k}:".padTo(11, ' ') + v
      }
      .mkString("\n")

end WvletJobCommand
