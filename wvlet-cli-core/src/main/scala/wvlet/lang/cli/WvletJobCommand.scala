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
import wvlet.lang.runner.connector.WvletServerClient
import wvlet.uni.cli.launcher.argument
import wvlet.uni.cli.launcher.command
import wvlet.uni.cli.launcher.option

/**
  * The `wvlet job` group, shared by the JVM, npm, and Native CLIs: reads the job history of a wvlet
  * server, and cancels and retries its jobs
  */
class WvletJobCommand(opts: WvletCliGlobalOption):

  @command(description = "Show the usage of job commands", isDefault = true)
  def help: Unit = println(
    "Usage: wvlet job list [-q queue] [--state state] [--limit n] | show <id> | cancel <id>" +
      " | retry <id> (with --server <url> or -p <profile>)"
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

end WvletJobCommand

object WvletJobCommand:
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
      val memory = f"${t.memoryBytes.toDouble / (1L << 30)}%.1f GB"
      val alone  =
        if t.exclusive then
          ", the machine alone"
        else
          ""
      s"${t.cpus} CPUs, ${memory}, at most ${t.timeLimitSeconds} s${alone}"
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
    ).appendedAll(j.waitingReason.map(r => s"waiting: ${r}")).mkString("\t")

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
