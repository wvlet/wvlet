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
package wvlet.lang.ui.server

import wvlet.lang.api.AnsiColor
import wvlet.lang.api.AnsiSpan
import wvlet.lang.api.AnsiStyle
import wvlet.lang.api.v1.job.JobInfo
import wvlet.lang.api.v1.job.JobKind
import wvlet.lang.api.v1.job.JobSpec
import wvlet.lang.api.v1.job.JobState
import wvlet.lang.api.v1.job.MachineInfo
import wvlet.lang.api.v1.job.TaskSpec
import wvlet.lang.api.v1.monitor.CiJob
import wvlet.lang.api.v1.monitor.CiRun
import wvlet.lang.api.v1.monitor.LoadPoint
import wvlet.lang.api.v1.monitor.MachineLoad
import wvlet.lang.api.v1.monitor.MachineTask
import wvlet.lang.api.v1.monitor.MonitorLog
import wvlet.lang.api.v1.monitor.MonitorLogRequest
import wvlet.lang.api.v1.monitor.MonitorSource
import wvlet.lang.api.v1.monitor.MonitoredCi
import wvlet.lang.api.v1.monitor.MonitoredMachines
import wvlet.uni.test.UniTest

import java.time.Instant

class MonitorModelTest extends UniTest:
  private def task(
      command: String,
      kind: String = "lock",
      mode: String = "exclusive",
      state: String = "running"
  ): MachineTask = MachineTask(command, "m1", kind, state, mode, command = command)

  test("should never take a silent or unreachable source for a fresh one") {
    val now = 1_000_000L
    val m   = MonitorSource("m1", "machine", reachable = true, Some(now - 5000), Some(now - 5000))
    SourceHealth.of(m, now) shouldBe SourceHealth.Fresh
    SourceHealth.of(m, now + 60_000) shouldBe SourceHealth.Silent(Some(now - 5000))
    SourceHealth.of(m.copy(checkedAt = None, lastSeenAt = None), now) shouldBe
      SourceHealth.Silent(None)
    SourceHealth.of(m.copy(reachable = false, error = Some("no route")), now) shouldBe
      SourceHealth.Unreachable("no route")
    // The collector being off hides whether the machine answers
    SourceHealth.of(m.copy(reachable = false), now + 60_000) shouldBe
      SourceHealth.Silent(Some(now - 5000))
    SourceHealth.of(m.copy(kind = "ci"), now + 60_000) shouldBe SourceHealth.Fresh
  }

  test("should name a task by the command it is about") {
    Seq(
      "timeout 1750 bash upd2.sh"                                              -> "upd2.sh",
      "timeout --foreground --kill-after=30s 29m a/bin/cdp-bench sweep --sf 3" -> "cdp-bench sweep",
      "env A=1 B=2 /usr/bin/make --jobs 4"                                     -> "make 4",
      "bash -c 'x'"                                                            -> "bash 'x'",
      "java -Xmx8g -cp lib/* -Da=b x.y.CdpBench sweep --sf 3"                  -> "CdpBench sweep",
      "/usr/bin/java -jar a/b.jar"                                             -> "b.jar",
      "timeout -s KILL -k 5 60 bench.sh"                                       -> "bench.sh",
      "env -u FOO nice -n 10 make"                                             -> "make",
      "timeout 5"                                                              -> "timeout 5",
      "<img src=x>"                                                            -> "<img src=x>",
      ""                                                                       -> "Unknown command"
    ).foreach((command, name) => TaskText.name(task(command)) shouldBe name)
    Seq(
      "remote-test --full"                                -> "All tests",
      "remote-test 'runnerJVM/testOnly *FlowTest *ATest'" -> "Tests FlowTest ATest",
      "remote-test"                                       -> "Tests"
    ).foreach((command, name) => TaskText.name(task(command, "remote-test")) shouldBe name)
  }

  test("should tell why a task waits") {
    val holder = task("bench.sh")
    val shared = task("remote-test --full", "remote-test", "shared")
    TaskText.whyWaiting(shared, Seq(holder)) shouldBe
      "It can share the machine, and bench.sh holds it alone."
    TaskText.whyWaiting(holder, Seq(shared)) shouldBe
      "It needs the machine alone, and All tests runs."
    TaskText.whyWaiting(holder, Seq(shared, shared)) shouldBe
      "It needs the machine alone, and 2 tasks run."
    TaskText.whyWaiting(shared.copy(waitsFor = Some("a test slot")), Seq(shared)) shouldBe
      "It can share the machine, and waits for a test slot."
  }

  test("should average the load of the machine only while a task ran") {
    val points = Seq(
      LoadPoint("m1", 10, Some(100)),
      LoadPoint("m1", 20, Some(10)),
      LoadPoint("m1", 30, Some(30)),
      LoadPoint("m2", 30, Some(90)),
      LoadPoint("m1", 40, Some(100))
    )
    val t = task("a").copy(startedAt = Some(20), endedAt = Some(30))
    TaskText.coresUsed(t, points, 20) shouldBe Some(4.0)
    TaskText.coresUsed(t.copy(startedAt = Some(50), endedAt = None), points, 20) shouldBe None
    TaskText.coresUsed(t.copy(startedAt = None), points, 20) shouldBe None
  }

  test("should group CI jobs by change") {
    def run(id: Long, branch: String, title: String, sha: String = "a") = CiRun(
      id,
      "o/r",
      "CI",
      branch = branch,
      title = title,
      commitSha = sha,
      state = "ended"
    )
    def job(id: Long, runId: Long, state: String, conclusion: String, at: Long) = CiJob(
      id,
      runId,
      "CI",
      s"job${id}",
      state = state,
      conclusion = conclusion,
      queuedAt = Some(at),
      endedAt = Option.when(state == "ended")(at + 1)
    )
    val changes = CiChange.of(
      MonitoredCi(
        0,
        0,
        runs = Seq(
          run(1, "feature/x", "feature: Add x").copy(pr = Some(7)),
          // Started by hand
          run(2, "feature/x", "CI"),
          run(3, "develop", "fix: One", "a"),
          run(4, "develop", "fix: Two", "b"),
          run(5, "idle", "No jobs")
        ),
        jobs = Seq(
          job(10, 1, "ended", "success", 100),
          job(20, 2, "ended", "failure", 200),
          job(30, 3, "running", "", 50),
          job(40, 4, "ended", "timed_out", 300),
          job(90, 9, "ended", "success", 300)
        )
      )
    )
    changes.map(c => (c.title, c.pr, c.isLive, c.failed.map(_.jobId))) shouldBe
      Seq(
        ("One", None, true, Nil),
        ("Two", None, false, Seq(40L)),
        ("Add x", Some(7), false, Seq(20L))
      )
  }

  private def line(at: Option[String], text: String, isError: Boolean) = LogLine(
    at,
    List(AnsiSpan(text)),
    isError
  )

  test("should split a log into lines with their times and errors") {
    val lines = LogLine.parse(
      "\uFEFF2026-12-24T05:29:40.7239482Z Current runner\r\n" +
        "2026-12-24T05:29:41Z ##[group]Run it\n2026-12-24T05:29:41.1Z ##[error]Exit code 1.\n" +
        "2026-12-24T05:29:42.1Z \n[error] bad <b>\n[info] 0 errors\nx.y.FooException: no\n"
    )
    lines shouldBe
      Seq(
        line(Some("2026-12-24T05:29:40Z"), "Current runner", false),
        line(Some("2026-12-24T05:29:41Z"), "Run it", false),
        LogLine(
          Some("2026-12-24T05:29:41Z"),
          List(AnsiSpan("Error: "), AnsiSpan("Exit code 1.")),
          true
        ),
        line(None, "[error] bad <b>", true),
        line(None, "[info] 0 errors", false),
        line(None, "x.y.FooException: no", true)
      )
  }

  test("should find errors in the text of a log without its colors") {
    val e     = "\u001b"
    val red   = AnsiStyle.plain.withColor(AnsiColor.Named(1))
    val lines = LogLine.parse(
      s"[${e}[31merror${e}[0m] bad\n2026-12-24T05:29:41Z ${e}[31m##[error]Exit\n" +
        s"code 1${e}[0m\n2026-12-24T05:29:42Z 10%\r100%\r\n${e}[31m${e}[0m\nend"
    )
    lines shouldBe
      Seq(
        LogLine(None, List(AnsiSpan("["), AnsiSpan("error", red), AnsiSpan("] bad")), true),
        LogLine(
          Some("2026-12-24T05:29:41Z"),
          List(AnsiSpan("Error: "), AnsiSpan("Exit", red)),
          true
        ),
        LogLine(None, List(AnsiSpan("code 1", red)), false),
        line(Some("2026-12-24T05:29:42Z"), "100%", false),
        line(None, "end", false)
      )
    lines.head.text shouldBe "[error] bad"
    LogLine.styled(lines, 5) shouldBe Seq(false, true, true, true, true)
    LogLine.styled(lines, 8) shouldBe Seq(true, true, true, true, true)
  }

  test("should leave gaps where no load was recorded") {
    val s      = 1000L
    val points = Seq(100, 110, 120, 400, 410).map(at => LoadPoint("m1", at * s, Some(at.toDouble)))
    val c      = LoadCurve.of(points.reverse, TimeWindow(0, 600 * s), 10 * s)
    c.runs.map(_.map(_.at / s)) shouldBe Seq(Seq(100L, 110L, 120L), Seq(400L, 410L))
    c.gaps.map((f, t) => (f / s, t / s)) shouldBe Seq((0L, 100L), (120L, 400L), (410L, 600L))
    // Coarser points are further apart
    LoadCurve.of(points, TimeWindow(100 * s, 410 * s), 100 * s).gaps shouldBe Nil
    LoadCurve.of(Nil, TimeWindow(0, 600 * s), 10 * s).gaps shouldBe Seq((0L, 600 * s))
  }

  test("should say in the headline what is unknown before what waits") {
    val now                                    = 1_000_000L
    def source(name: String, seen: Long = now) = MonitorSource(
      name,
      "machine",
      reachable = true,
      Some(seen),
      Some(seen),
      cpus = Some(20)
    )
    val waiting = task("a", state = "waiting")
    val m       = MonitoredMachines(
      now,
      0,
      10_000,
      sources = Seq(source("m2"), source("m1")),
      points = Nil,
      loads = Seq(MachineLoad("m1", now, cpuPercent = Some(7))),
      tasks = Seq(waiting, waiting.copy(id = "b")),
      containers = Nil
    )
    def headline(x: MonitoredMachines) = MachineNow.headline(MachineNow.of(x, now))
    MachineNow.of(m, now).map(_.name) shouldBe Seq("m1", "m2")
    headline(m) shouldBe "2 tasks wait for m1, which uses 1.4 of its 20 cores."
    headline(m.copy(loads = Nil)) shouldBe "2 tasks wait for m1."
    headline(m.copy(tasks = m.tasks :+ waiting.copy(host = "m2"))) shouldBe
      "3 tasks wait for m1 and m2."
    headline(m.copy(tasks = Nil)) shouldBe "Nothing waits for a machine."
    headline(m.copy(tasks = Nil, missing = Seq("tasks"))) shouldBe
      "The tasks of the machines aren’t shown to you."
    headline(m.copy(sources = Seq(source("m1"), source("m2", now - 600_000)))) shouldBe
      "m2 can’t be seen now."
  }

  test("should link to what is open") {
    Seq(
      MonitorSelection.Task("m1/12-3 x"),
      MonitorSelection.Job(42),
      MonitorSelection.Change("develop@a1")
    ).foreach { s =>
      Page.parse(Page.Machines(Some(s)).hash) shouldBe Page.Machines(Some(s))
    }
    Page.parse("#/machines") shouldBe Page.Machines(None)
    Page.parse("#/machines/job/x") shouldBe Page.Machines(None)
  }

  test("should ask for a log with a statement that keeps an id as text") {
    LogRequest.statement(MonitorLogRequest(taskId = Some("m1/it's")), 5) shouldBe
      "append to monitor.task_logs on task_id " +
      "{ from [['m1/it''s', 'requested', 5]] as t(task_id, state, requested_at) }"
    LogRequest.statement(MonitorLogRequest(jobId = Some(7)), 5) shouldBe
      "append to monitor.ci_logs on job_id " +
      "{ from [[7, 'requested', 5]] as t(job_id, state, requested_at) }"
  }

  test("should take a log read before its task ended for a partial one") {
    val log = MonitorLog("stored", fetchedAt = Some(100))
    LogRequest.isPartial(log, Some(200)) shouldBe true
    LogRequest.isPartial(log, Some(50)) shouldBe false
    LogRequest.isPartial(log, None) shouldBe false
    LogRequest.isPartial(log.copy(state = "requested"), Some(200)) shouldBe false
  }

  private def job(
      id: String,
      state: JobState,
      command: String = "make",
      target: String = "m1"
  ): JobInfo = JobInfo(
    id,
    JobKind.TASK,
    state,
    "all",
    target,
    s"${id}-1",
    "alice",
    spec = JobSpec(task = Some(TaskSpec(command, folder = Some("work")))),
    createdAt = Instant.ofEpochMilli(500),
    startedAt = Option.when(state != JobState.QUEUED)(Instant.ofEpochMilli(600))
  )

  test("should show a task of the queue once beside those of the monitor") {
    val now        = 1000L
    val id         = "01makhg5gvv62tbek39dhb2cds"
    val other      = "01makhja3hfvx0pkah84z543g6"
    val supervisor = "python3 scripts/runner/runner.py --supervise"
    val overSsh    = "python3 -c import sys; m['supervise']()"
    val machine    = MonitorSource("m1", "machine", reachable = true, Some(now), Some(now))
    val monitored  = MonitoredMachines(
      now,
      0,
      1,
      sources = Seq(machine),
      tasks = Seq(
        task(s"${supervisor} ${id}"),
        task(s"${overSsh} ${id}"),
        // One of another user, whose job isn't in the list
        task(s"${overSsh} ${other}"),
        task("bench.sh")
      )
    )
    val queue = MachineQueue(Seq(MachineInfo("m1", 8, 1)), Seq(job(id, JobState.RUNNING)))
    val m1    = MachineNow.of(queue.addTo(monitored), now)
    m1.map(_.name) shouldBe Seq("m1")
    m1.head.running.map(TaskText.name).toSet shouldBe Set("A task of the queue", "bench.sh", "make")
    MachineQueue(knownAt = now).addTo(monitored) shouldBe monitored
  }

  test("should show machines and tasks that only the queue knows") {
    val now  = 100_000L
    val jobs = Seq(
      job("a", JobState.RUNNING),
      job("b", JobState.QUEUED, target = "any").copy(waitingReason = Some("no machine has room")),
      job("c", JobState.FAILED).copy(exitCode = Some(3)),
      job("d", JobState.LOST),
      job("e", JobState.FINISHED).copy(exitCode = Some(0))
    )
    val m1    = MachineInfo("m1", 8, 1, isConnected = true)
    val queue = MachineQueue(Seq(m1), jobs, knownAt = now)
    // What the server answers without a monitor
    val none = MonitoredMachines(now, 0, 1, missing = Seq("tasks", "sources"))
    val ms   = MachineNow.of(queue.addTo(none), now)
    ms.exists(_.tasksHidden) shouldBe false
    ms.map(m => (m.title, m.cpus, m.isFresh)) shouldBe
      Seq(("m1", 8, true), ("any machine", 0, true))
    MachineNow.headline(ms) shouldBe "1 task waits for any machine."
    TaskText.whyWaiting(ms.last.waiting.head, Nil) shouldBe "Waits because no machine has room."
    ms.head.ended.flatMap(_.result) shouldBe Seq("failed with exit code 3", "lost", "finished")

    // A machine without a runner, or a server that is gone, isn't idle
    val stopped = queue.copy(machines = Seq(m1.copy(isConnected = false)))
    MachineNow.of(stopped.addTo(none), now).head.health shouldBe
      SourceHealth.Unreachable("no runner is connected")
    val later = now + 600_000
    MachineNow.of(queue.addTo(none), later).head.isFresh shouldBe false
    (queue.knownUntil(now), queue.knownUntil(later)) shouldBe (now, now)

    // Without the monitor's collector, only the tasks of the queue are known
    val silent = MonitorSource("m1", "machine", reachable = true, Some(0), Some(0))
    val seen   = MonitoredMachines(now, 0, 1, sources = Seq(silent), tasks = Seq(task("bench.sh")))
    MachineNow.of(queue.addTo(seen), now).head.runningNow.map(_.id) shouldBe Seq("a")
  }

  test("should call a task what its submitter called it") {
    val spec = TaskSpec("bash compare.sh").withName("TPC-H A/B").withLabels(Map("pr" -> "12"))
    val t = MachineQueue.taskOf(job("a", JobState.RUNNING).copy(spec = JobSpec(task = Some(spec))))
    TaskText.name(t) shouldBe "TPC-H A/B"
    t.labels shouldBe Map("pr" -> "12")
    // Not by the lines that the server adds to the command of a stage
    val stage = TaskSpec("set -eo pipefail\n__wv_1='a b'\nmake \"${__wv_1}\"")
    val s = MachineQueue.taskOf(job("a", JobState.RUNNING).copy(spec = JobSpec(task = Some(stage))))
    TaskText.name(s) shouldBe "make a"
  }

  test("should find tasks by name or label") {
    def named(name: String, labels: (String, String)*) = task("x", "queue").copy(
      id = name,
      name = Some(name),
      labels = labels.toMap
    )
    val a                    = named("TPC-H A/B", "pr" -> "12", "branch" -> "feature/x")
    val b                    = named("All tests", "pr" -> "123")
    def found(f: TaskFilter) = Seq(a, b).filter(f.accepts).map(_.id)
    TaskFilter().isEmpty shouldBe true
    found(TaskFilter()) shouldBe Seq("TPC-H A/B", "All tests")
    found(TaskFilter(" tpc-h")) shouldBe Seq("TPC-H A/B")
    found(TaskFilter("#12")) shouldBe Seq("TPC-H A/B", "All tests")
    found(TaskFilter("branch=feature")) shouldBe Seq("TPC-H A/B")
    found(TaskFilter().withLabel("pr", "12")) shouldBe Seq("TPC-H A/B")
    found(TaskFilter("tests").withLabel("pr", "12")) shouldBe Nil
    val c = named("Bench", "pr" -> "o/r#45")
    Seq("#45", "o/r#45", "pr=45", "pr=o/r").foreach(text =>
      TaskFilter(text).accepts(c) shouldBe true
    )
    // With or without its repository, as CI may tell it later
    Seq("o/r#45" -> true, "45" -> true, "#45" -> true, "a/b#45" -> false, "4" -> false).foreach {
      (pr, isFound) =>
        TaskFilter().withLabel("pr", pr).accepts(c) shouldBe isFound
    }
    TaskFilter().withLabel("pr", "o/r#12").accepts(a) shouldBe true
    // One that is looked for isn't cut off
    TaskFilter("tests").first(1, Seq(a, b)) shouldBe Seq(b)
    TaskFilter().first(1, Seq(a, b)) shouldBe Seq(a)
  }

  test("should take the pull request of a task from the CI of its branch") {
    def run(id: Long, branch: String, pr: Int) = CiRun(
      id,
      "o/r",
      "CI",
      branch = branch,
      state = "ended"
    ).copy(pr = Some(pr))
    // The last one is of a fork
    val runs = Seq(run(1, "feature/x", 11), run(2, "feature/x", 12), run(3, "main", 13))
    def pr(labels: (String, String)*) = TaskLabel
      .withPullRequests(Seq(task("x").copy(labels = labels.toMap)), runs)
      .head
      .labels
      .get("pr")
    pr("branch" -> "feature/x") shouldBe Some("o/r#12")
    pr("branch" -> "feature/x", "pr" -> "#12") shouldBe Some("o/r#12")
    pr("branch" -> "feature/x", "pr" -> "a/b#12") shouldBe Some("a/b#12")
    pr("pr" -> "12") shouldBe Some("12")
    TaskLabel
      .withPullRequests(
        Seq(task("x").copy(labels = Map("branch" -> "feature/x"))),
        runs :+ run(4, "feature/x", 5).copy(repository = "a/b")
      )
      .head
      .labels
      .get("pr") shouldBe None
    pr("branch" -> "main") shouldBe None
    pr("branch" -> "feature/x", "pr" -> "#7") shouldBe Some("7")
    pr() shouldBe None
    TaskLabel.main(Map("flow" -> "f", "branch" -> "b", "commit" -> "c")) shouldBe
      Some("branch" -> "b")
    TaskLabel("pr", "#7") shouldBe "#7"
    TaskLabel("pr", "o/r#7") shouldBe "#7"
    TaskLabel("tool", "o/r#7") shouldBe "o/r#7"
  }

  test("should link only a pull request whose repository is known") {
    GitHubPage.ofPullRequest("wvlet/wvlet#3778") shouldBe
      Some("https://github.com/wvlet/wvlet/pull/3778")
    GitHubPage.ofPullRequest("my-org/a.b_c#1") shouldBe
      Some("https://github.com/my-org/a.b_c/pull/1")
    Seq(
      "12",
      "#12",
      "r#12",
      "o/r#",
      "o/r#12x",
      "o/r#12\n",
      "o/r/s#12",
      "../..#12",
      "o/..#12",
      "o/.#12",
      "//evil.example#1",
      "javascript:alert(1)//o/r#1",
      "o/r?x#1",
      "o/r#12345678901"
    ).foreach(label => GitHubPage.ofPullRequest(label) shouldBe None)
    GitHubPage.of("o/r", "actions/runs/1") shouldBe Some("https://github.com/o/r/actions/runs/1")
    GitHubPage.of("o/.github", "x") shouldBe Some("https://github.com/o/.github/x")
    GitHubPage.ofPullRequest("o/.github#5") shouldBe Some("https://github.com/o/.github/pull/5")
    Seq("@evil.example/", "o/..", "o").foreach(r => GitHubPage.of(r, "x") shouldBe None)
  }

  test("should name a task of the queue by what it runs") {
    val host = s"python3 'wvlet-test/bin/1e3d/host.py' ${"0a" * 20} refs/runs/17-28"
    Seq(
      s"${host} --full"                                             -> "All tests",
      s"${host} runnerJVM/testOnly\\ \\*FlowTest"                   -> "Tests FlowTest",
      "export A=1 PATH=$HOME/bin:$PATH; cd x && ./sbt bench/pack"   -> "sbt bench/pack",
      "cd wvlet"                                                    -> "cd wvlet",
      "PATH=\"$HOME/.local/bin:$PATH\" bench-commits A=0a0a B=1b1b" -> "bench-commits A=0a0a",
      "N=trial REC='1 2' bash scan.sh"                              -> "scan.sh",
      "grep -q ALLDONE a.log && N=4 bash scan.sh"                   -> "scan.sh",
      "A=1 B=\"x y\""                                               -> "B=\"x y\"",
      "test -f out.jar || ./sbt pack; echo done"                    -> "sbt pack",
      "grep foo a.log | python3 b.py; echo done"                    -> "grep foo",
      "grep -q \"a;b\" run.log && bash scan.sh"                     -> "scan.sh",
      "T=$(date +%s) H=$HOME bash scan.sh"                          -> "scan.sh",
      "echo it's; make"                                             -> "echo it's",
      "make --jobs 4"                                               -> "make 4"
    ).foreach((command, name) =>
      TaskText.name(MachineQueue.taskOf(job("a", JobState.RUNNING, command))) shouldBe name
    )
  }

  test("should title long commands quickly") {
    Seq(
      "\"" * 65535,
      "A=" * 30000,
      "A=$(" * 15000,
      "a & " * 16000,
      " " * 60000 + "x",
      "A=1 " * 16000
    ).foreach { c =>
      val start = System.nanoTime()
      TaskText.name(MachineQueue.taskOf(job("a", JobState.RUNNING, c)))
      (System.nanoTime() - start) / 1000000 < 2000 shouldBe true
    }
  }

end MonitorModelTest
