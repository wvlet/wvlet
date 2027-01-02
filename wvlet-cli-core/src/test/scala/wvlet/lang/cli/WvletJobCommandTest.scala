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

import wvlet.lang.api.WvletLangException
import wvlet.lang.api.v1.job.JobInfo
import wvlet.lang.api.v1.job.JobKind
import wvlet.lang.api.v1.job.JobList
import wvlet.lang.api.v1.job.JobListRequest
import wvlet.lang.api.v1.job.JobSpec
import wvlet.lang.api.v1.job.JobState
import wvlet.lang.api.v1.job.MachineInfo
import wvlet.lang.api.v1.job.QueueInfo
import wvlet.lang.api.v1.job.TaskSpec
import wvlet.uni.cli.launcher.Launcher
import wvlet.uni.http.HttpException
import wvlet.uni.http.HttpStatus
import wvlet.uni.test.UniTest
import wvlet.uni.weaver.Weaver

import java.time.Instant

/**
  * The output of `wvlet server job` and `wvlet server queue`, and the queue options of `wvlet run`
  */
class WvletJobCommandTest extends UniTest:

  test("should show which flow a flow run job ran") {
    val run = job.copy(
      kind = JobKind.FLOW_RUN,
      spec = JobSpec(
        project = Some("sales"),
        revision = Some(3),
        flow = Some("daily"),
        flowRunId = Some("r1")
      )
    )
    WvletJobCommand.describe(run) shouldContain "sales@3: flow daily"
    WvletJobCommand.details(run) shouldContain "run:       r1"
  }

  private val job = JobInfo(
    jobId = "20261222_000000_00001_abcde",
    kind = JobKind.STATEMENT,
    state = JobState.FAILED,
    queue = "batch/acme",
    target = "local",
    attemptId = "a1",
    ownerUser = "alice",
    spec = JobSpec(statement = Some("from t\nselect a")),
    createdAt = Instant.ofEpochMilli(0),
    statusCode = Some("TABLE_NOT_FOUND"),
    error = Some("Table t not found")
  )

  test("should print a task with its command, needs, and exit code") {
    val task = job.copy(
      kind = JobKind.TASK,
      target = "bench-1",
      exitCode = Some(2),
      spec = JobSpec(task =
        Some(TaskSpec("make test").withCpus(4).withMemoryBytes(8L << 30).withExclusive(true))
      )
    )
    WvletJobCommand.describe(task) shouldContain "make test"
    WvletJobCommand.describe(task.copy(state = JobState.QUEUED)) shouldContain
      "needs the machine alone"
    val text = WvletJobCommand.details(task)
    text shouldContain "machine:   bench-1"
    text shouldContain "needs:     the machine alone, at most 3600 s"
    text shouldContain "exit code: 2"
    WvletJobCommand.describe(
      MachineInfo("bench-1", 20, 100L << 30, true, None, 4, 8L << 30, 1)
    ) shouldBe "bench-1\tconnected\t1 tasks\t4 of 20 CPUs\t8.0 GB of 100.0 GB"
    WvletJobCommand.describe(
      MachineInfo("m1", 20, 1L << 30, benchCores = Some("5-9"))
    ) shouldContain "\tcores 5-9 as m1-bench"
    WvletJobCommand.describe(MachineInfo("m2", 8, 1L << 30, onlyNamed = true)) shouldBe
      "m2\tno runner\t0 tasks\t0 of 8 CPUs\t0.0 GB of 1.0 GB\tonly named"
    WvletJobCommand.describe(
      MachineInfo("p", 8, 16L << 30, true, launcher = Some("local"), maxRunning = Some(4))
    ) shouldBe "p\tpool\t0 of 4 tasks\t0 of 8 CPUs\t0.0 GB of 16.0 GB"
    val rough = TaskSpec("bench").withMachine("bench-1-bench")
    WvletJobCommand.details(task.copy(spec = JobSpec(task = Some(rough)))) shouldContain
      "at most 3600 s, on bench-1-bench"
  }

  test("should print the name and labels of a task, and its command only in the details") {
    def task(t: TaskSpec) = job.copy(kind = JobKind.TASK, spec = JobSpec(task = Some(t)))
    val named             = task(
      TaskSpec("make test").withName("All tests").withLabels(Map("pr" -> "12", "branch" -> "x"))
    )
    WvletJobCommand.describe(named).split("\t").last shouldBe "All tests (branch=x, pr=12)"
    val text = WvletJobCommand.details(named)
    text shouldContain "name:      All tests"
    text shouldContain "labels:    branch=x, pr=12"
    text shouldContain "command:   make test"
    val stage = task(TaskSpec("set -eo pipefail\n__wv_1='a b'\nmake \"${__wv_1}\""))
    WvletJobCommand.describe(stage).split("\t").last shouldBe "make a b"
  }

  test("should read labels") {
    WvletJobCommand.parseLabels(Seq("pr=12", "query=a = b")) shouldBe
      Map("pr" -> "12", "query" -> "a = b")
    for bad <- Seq(Seq("pr"), Seq("=1"), Seq("pr="), Seq("pr=1", "pr=2")) do
      intercept[WvletLangException](WvletJobCommand.parseLabels(bad))
  }

  test("should filter by label also when the server is too old to") {
    val a = job.copy(spec = JobSpec(task = Some(TaskSpec("x").withLabels(Map("pr" -> "1")))))
    WvletJobCommand.firstJobs(5, JobListRequest(labels = Map("pr" -> "1")))(_ =>
      JobList(Seq(job, a), Some("the same again"))
    ) shouldBe Seq(a)
  }

  test("should read requests of clients from before names and labels, and the other way around") {
    val weaver = Weaver.of[TaskSpec]
    weaver.fromJson("""{"command":"x","cpus":2}""") shouldBe TaskSpec("x").withCpus(2)
    // As an older build does with fields it doesn't know
    weaver.fromJson("""{"command":"x","later":{"a":[1]},"cpus":2}""") shouldBe
      TaskSpec("x").withCpus(2)
  }

  test("should wait for a server that restarts, but not repeat a request that it refuses") {
    var calls                                        = 0
    var now                                          = 0L
    def read(failures: Int, e: => Throwable): String =
      calls = 0
      WvletJobCommand.untilAnswered(
        {
          calls += 1
          if calls <= failures then
            throw e
          "ok"
        },
        limitMillis = 10000,
        clock = () => now,
        sleep = now += _
      )
    read(2, NullPointerException("connection refused")) shouldBe "ok"
    calls shouldBe 3
    read(1, HttpException("starting", HttpStatus.ServiceUnavailable_503)) shouldBe "ok"
    intercept[IllegalStateException](read(9, IllegalStateException("reset")))
    calls shouldBe 3
    intercept[HttpException](read(1, HttpException("no job", HttpStatus.NotFound_404)))
    calls shouldBe 1
  }

  test("should read time limits") {
    Seq("90s", "30m", "2h", "1d").map(WvletJobCommand.parseSeconds) shouldBe
      Seq(90L, 1800L, 7200L, 86400L)
    for bad <- Seq("", "10", "1w", "-1s") do
      intercept[WvletLangException](WvletJobCommand.parseSeconds(bad))
  }

  test("should print a job on one line") {
    WvletJobCommand.describe(job) shouldBe
      "20261222_000000_00001_abcde\tFAILED\tbatch/acme\talice\t1970-01-01 00:00:00 UTC\tfrom t select a"
  }

  test("should read pages until it has enough jobs, past a page without any") {
    val pages = Map(
      None       -> JobList(Seq(job), Some("p2")),
      Some("p2") -> JobList(Nil, Some("p3")),
      Some("p3") -> JobList(Seq(job, job), Some("p4"))
    )
    var asked = List.empty[Int]
    WvletJobCommand
      .firstJobs(3, JobListRequest()) { r =>
        asked = asked :+ r.limit
        pages(r.pageToken)
      }
      .size shouldBe 3
    asked shouldBe List(3, 2, 2)
  }

  test("should show a job's statement as written, and leave out what it lacks") {
    val text = WvletJobCommand.details(job)
    text shouldContain "statement: from t\nselect a"
    text shouldContain "error:     TABLE_NOT_FOUND: Table t not found"
    text.contains("started:") shouldBe false
  }

  test("should print a queue's use against its limits") {
    WvletQueueCommand.describe(
      QueueInfo("batch", maxRunning = Some(4), weight = 2, running = 3, queued = 7)
    ) shouldBe "batch\t3/4 running\t7 queued\tweight 2\tpriority 0"
    WvletQueueCommand.describe(QueueInfo("")) shouldContain "(all)"
    WvletQueueCommand.describe(QueueInfo("flows", pool = Some("small"))) shouldContain
      "priority 0\tstages on pool small"
    val waiting = "queue 'batch' is at 4/4 running"
    val line    = WvletQueueCommand.describe(
      QueueInfo(
        "batch",
        maxRunning = Some(4),
        running = 4,
        queued = 1,
        runningStages = 2,
        waitingReason = Some(waiting),
        isChanged = true
      )
    )
    line shouldContain "stages 2/4 running, 0 queued\tchanged"
    line shouldContain s"waiting: ${waiting}"
    val queued = job.copy(state = JobState.QUEUED, waitingReason = Some(waiting))
    WvletJobCommand.describe(queued) shouldContain s"waiting: ${waiting}"
    WvletJobCommand.details(queued) shouldContain waiting
  }

  test("should refuse a queue for a query that no server runs") {
    val e = intercept[Exception](
      Launcher.of[WvletCli].execute(Array("run", "-q", "batch", "select 1"))
    )
    Iterator
      .iterate[Throwable](e)(_.getCause)
      .takeWhile(_ != null)
      .map(_.getMessage)
      .mkString(" ") shouldContain "need a wvlet server"
  }

  test("print colors on a terminal, or when they are asked for") {
    def uses(isTerminal: Boolean, env: (String, String)*) = WvletJobCommand.usesColors(
      isTerminal,
      env.toMap.get
    )
    uses(true) shouldBe true
    uses(false) shouldBe false
    uses(false, "CLICOLOR_FORCE" -> "1") shouldBe true
    uses(false, "CLICOLOR_FORCE" -> "0") shouldBe false
    uses(true, "NO_COLOR" -> "1") shouldBe false
    uses(true, "NO_COLOR" -> "") shouldBe true
    uses(false, "NO_COLOR" -> "1", "CLICOLOR_FORCE" -> "1") shouldBe false
  }

end WvletJobCommandTest
