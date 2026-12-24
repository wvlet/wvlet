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

  test("should split a log into lines with their times and errors") {
    val lines = LogLine.parse(
      "\uFEFF2026-12-24T05:29:40.7239482Z Current runner\r\n" +
        "2026-12-24T05:29:41Z ##[group]Run it\n2026-12-24T05:29:41.1Z ##[error]Exit code 1.\n" +
        "2026-12-24T05:29:42.1Z \n[error] bad <b>\n[info] 0 errors\nx.y.FooException: no\n"
    )
    lines shouldBe
      Seq(
        LogLine(Some("2026-12-24T05:29:40Z"), "Current runner", false),
        LogLine(Some("2026-12-24T05:29:41Z"), "Run it", false),
        LogLine(Some("2026-12-24T05:29:41Z"), "Error: Exit code 1.", true),
        LogLine(None, "[error] bad <b>", true),
        LogLine(None, "[info] 0 errors", false),
        LogLine(None, "x.y.FooException: no", true)
      )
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

end MonitorModelTest
