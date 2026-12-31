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

import wvlet.lang.access.AccessAudit
import wvlet.lang.access.AccessPolicy
import wvlet.lang.access.Grant
import wvlet.lang.access.Grantee
import wvlet.lang.access.InMemoryAccessControl
import wvlet.lang.access.Principal
import wvlet.lang.access.Privilege
import wvlet.lang.access.SecurableObject
import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.api.v1.job.*
import wvlet.lang.server.auth.ApiKeyAuthenticator
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.test.UniTest
import wvlet.uni.util.ULID

import java.util.concurrent.atomic.AtomicLong

/** Pools of [[MachineTasks]], with a launcher that starts nothing */
class PoolTasksTest extends UniTest:
  private val base = IOPath.of("target", "pool-tasks-test")
  FileSystem.createDirectoryIfNotExists(base)

  private val alice  = Principal("alice", org = Some("a"))
  private val runner = Principal("runner", org = Some("a"))
  private val GB     = 1L << 30

  private class Env(val store: JobStore, leaseSeconds: Long):
    val clock    = AtomicLong(1000000L)
    val access   = InMemoryAccessControl(AccessPolicy())
    val launcher = FakeLauncher()
    val config   = MachineConfig(
      Map("box" -> MachineCapacity(4, 16 * GB), "pool" -> MachineCapacity(2, 4 * GB, queriers = 2)),
      pools = Map("pool" -> PoolConfig(LocalLauncherConfig(Seq("x"), "x"), 120)),
      leaseSeconds = leaseSeconds
    )

    for m <- config.names do
      access.grant(Grant(Privilege.run_task, SecurableObject.machine(m), Grantee.User("alice")))
      access.grant(Grant(Privilege.serve, SecurableObject.machine(m), Grantee.User("runner")))

    private def newTasks() = MachineTasks(
      store,
      config,
      access,
      AccessAudit.none,
      () => clock.get,
      Map("pool" -> launcher),
      Some(launcher.executor)
    )

    var tasks = newTasks()

    def restart(): Unit =
      tasks.close()
      tasks = newTasks()
      tasks.start()

    def submit(command: String = "x"): String =
      val id =
        tasks
          .submit(TaskSpec(command).withMachine("pool").withMemoryBytes(GB), alice, ULID.newULID)
          .jobId
      launcher.runAll()
      id

    def pass(seconds: Int): Unit = (1 to seconds).foreach { _ =>
      clock.addAndGet(1000)
      tasks.tick()
      launcher.runAll()
    }

    def by(a: TaskAttempt)     = LaunchedQuerier("pool", a)
    def codeOf(a: TaskAttempt) = launcher.requests.find(_.attempt == a).get.code

    // The token of the n-th process of an attempt
    def tokenOf(a: TaskAttempt, n: Int = 1) = s"wvq_${a.jobId}_${a.attemptId}_${n}"

    def claim(a: TaskAttempt, n: Int = 1): LaunchClaimResponse = tasks.claim(
      LaunchCode("pool", a),
      LaunchClaimRequest(ApiKeyAuthenticator.sha256Hex(tokenOf(a, n)))
    )

    def attempt(id: String)               = TaskAttempt(id, job(id).attemptId)
    def start(a: TaskAttempt, id: String) = tasks.started(by(a), "pool", a, Some(id))
    def fetch(a: TaskAttempt)             = tasks.fetch(by(a), TaskFetchRequest("pool", a)).task
    def beat(a: TaskAttempt)   = tasks.heartbeat(by(a), TaskHeartbeatRequest("pool", Seq(a)))
    def finish(a: TaskAttempt) =
      val done = tasks.finished(by(a), TaskFinishRequest("pool", a, TaskOutcome.EXITED, Some(0)))
      launcher.runAll()
      done

    def job(id: String): JobInfo = store.get(id).get

  end Env

  private def withEnv(body: Env => Unit): Unit = withEnv(MachineConfig.DefaultLeaseSeconds)(body)

  private def withEnv(leaseSeconds: Long)(body: Env => Unit): Unit =
    val store = JobStore.open(
      JobStoreConfig(FileSystem.createTempDirectory("jobs", Some(base)).toString)
    )
    try
      val env = Env(store, leaseSeconds)
      try body(env)
      finally env.tasks.close()
    finally
      store.close()

  private def errorOf(body: => Any): (StatusCode, String) =
    val e = intercept[WvletLangException](body)
    (e.statusCode, e.getMessage)

  test("should launch a querier per task, up to the maximum") {
    withEnv { e =>
      val Seq(a, b, c) = Seq.fill(3)(e.submit())
      e.launcher.launched.toSeq shouldBe Seq(e.attempt(a), e.attempt(b))
      e.tasks.waitingReasons(a) shouldBe "a querier of pool is starting"
      e.tasks.waitingReasons(c) shouldBe "pool runs 2 tasks, its maximum"
      val first = e.attempt(a)
      e.fetch(first).map(_.task.command) shouldBe Some("x")
      e.start(first, "q1.1") shouldBe true
      // Neither fetched nor started by another process. The same one may ask again
      e.fetch(first) shouldBe None
      e.start(first, "q1.2") shouldBe false
      e.start(first, "q1.1") shouldBe true
      e.finish(first) shouldBe true
      e.start(first, "q1.1") shouldBe false
      e.launcher.launched.last shouldBe e.attempt(c)
      e.launcher.stopped.toSeq shouldBe Seq(first -> true)
      val info = e.tasks.machines(alice).find(_.name == "pool").get
      (info.launcher, info.maxRunning, info.tasks, info.cpus, info.isConnected) shouldBe
        (Some("local"), Some(2), 2, 4, true)
    }
  }

  test("should tell of a second use of the code where it isn't a reason to end the task") {
    withEnv { e =>
      val a = e.attempt(e.submit())
      e.claim(a, 1).accepted shouldBe true
      e.claim(a, 2).accepted shouldBe false
      e.pass(121)
      e.tasks.waitingReasons(a.jobId) shouldContain "Another process also used its code"
      e.pass(2)
      val b = e.attempt(a.jobId)
      e.claim(b, 1).accepted shouldBe true
      e.start(b, "q.1") shouldBe true
      e.claim(b, 2).accepted shouldBe false
      e.job(a.jobId).state shouldBe JobState.RUNNING
      e.finish(b) shouldBe true
      e.job(a.jobId).state shouldBe JobState.FINISHED
    }
  }

  test("should sweep up queriers of launches that are over, and no others") {
    withEnv { e =>
      val Seq(done, running) = Seq.fill(2)(e.attempt(e.submit()))
      e.start(done, "q.1") shouldBe true
      e.start(running, "q.2") shouldBe true
      e.finish(done) shouldBe true
      val launching = e.attempt(e.submit())
      val launches  = e.launcher.requests.toSeq
      // Of another server, or another launch
      val strangers = Seq(
        launches.head.copy(id = "x"),
        QuerierLaunch(TaskAttempt("j", "a"), "y", "", 1)
      )
      e.launcher.leftovers = launches ++ strangers
      e.restart()
      e.tasks.checkQueriers()
      // The restart gave the launch up that hadn't started
      e.launcher.leftovers.map(_.id).toSet shouldBe
        (launches.filter(_.attempt == running) ++ strangers).map(_.id).toSet
      e.attempt(launching.jobId) == launching shouldBe false
    }
  }

  test("should launch again when a querier doesn't start in time, and refuse the late one") {
    withEnv { e =>
      val id    = e.submit()
      val first = e.attempt(id)
      // Longer than a lease
      e.pass(119)
      e.attempt(id) shouldBe first
      // A heartbeat before the start gives no more time
      e.beat(first)
      e.pass(2)
      e.start(first, "q1.1") shouldBe false
      e.launcher.stopped.toSeq shouldBe Seq(first -> false)
      e.tasks.waitingReasons(id) shouldContain "did not start the task within 120 s"
      e.pass(2)
      val second = e.attempt(id)
      e.launcher.launched.toSeq shouldBe Seq(first, second)
      e.tasks.waitingReasons(id) shouldContain "after one that failed: it did not start"
      e.start(second, "q2.1") shouldBe true
    }
  }

  test("should fail a task with the reason after three launches, and pause between them") {
    withEnv { e =>
      e.launcher.problem = Some("no space left")
      val id = e.submit()
      e.tasks.waitingReasons(id) shouldBe
        "the last launch on pool failed, and the next one comes soon: no space left"
      e.pass(10)
      val job = e.job(id)
      (job.state, job.statusCode) shouldBe (JobState.FAILED, Some("LAUNCH_FAILED"))
      job.error.get shouldBe
        "pool could not start a querier in 3 launches. The last one: no space left"
      e.launcher.problem = None
      e.pass(10)
      val started = e.attempt(e.submit())
      e.launcher.launched.toSeq shouldBe Seq(started)
      e.start(started, "q1.1") shouldBe true
      // After a start, the first failure pauses for one second again
      e.launcher.problem = Some("no space left")
      val next = e.submit()
      e.launcher.problem = None
      e.pass(2)
      e.launcher.launched.toSeq shouldBe Seq(started, e.attempt(next))
    }
  }

  test("should not keep a secret that a querier printed") {
    withEnv { e =>
      e.launcher.problem = Some("password=hunter2hunter2")
      val id = e.submit()
      e.pass(10)
      e.job(id).error.get.contains("hunter2") shouldBe false
    }
  }

  test("should launch again at once when the only querier ended before the start") {
    withEnv { e =>
      val id    = e.submit()
      val first = e.attempt(id)
      e.launcher.queriers(first) = LaunchedQueriers(1, Map("q1" -> "killed"))
      e.tasks.checkQueriers()
      // The other one may still start it
      e.attempt(id) shouldBe first
      e.launcher.queriers(first) = LaunchedQueriers(0, Map("q1" -> "killed"))
      e.tasks.checkQueriers()
      e.pass(1)
      e.launcher.launched.toSeq shouldBe Seq(first, e.attempt(id))
      (first == e.attempt(id)) shouldBe false
    }
  }

  test("should end a task as LOST once its querier ended, but not for a refused one") {
    withEnv { e =>
      val id = e.submit()
      val a  = e.attempt(id)
      e.start(a, "q1.1") shouldBe true
      e.launcher.queriers(a) = LaunchedQueriers(1, Map("q2" -> "it was refused"))
      e.tasks.checkQueriers()
      e.pass(20)
      e.beat(a)
      e.job(id).state shouldBe JobState.RUNNING
      e.launcher.queriers(a) = LaunchedQueriers(0, Map("q1" -> "exit code 137"))
      e.tasks.checkQueriers()
      // Its command has time to stop first
      e.pass(14)
      e.job(id).state shouldBe JobState.RUNNING
      e.pass(2)
      (e.job(id).state, e.job(id).statusCode) shouldBe (JobState.LOST, Some("RUNNER_LOST"))
      e.job(id).error.get shouldContain "exit code 137"
      e.pass(200)
      e.launcher.launched.size shouldBe 1
    }
  }

  test("should give the command of a killed querier time to stop, also after a short lease") {
    withEnv(6) { e =>
      val id = e.submit()
      val a  = e.attempt(id)
      e.start(a, "q1.1") shouldBe true
      e.launcher.queriers(a) = LaunchedQueriers(0, Map("q1" -> "exit code 137"))
      e.tasks.checkQueriers()
      e.pass(14)
      e.job(id).state shouldBe JobState.RUNNING
      e.pass(2)
      e.job(id).state shouldBe JobState.LOST
    }
  }

  test("should keep running tasks when the server itself stood still") {
    withEnv { e =>
      val id = e.submit()
      val a  = e.attempt(id)
      e.start(a, "q1.1") shouldBe true
      // As on a laptop that slept
      e.clock.addAndGet(3600000)
      e.tasks.tick()
      e.job(id).state shouldBe JobState.RUNNING
      e.beat(a)
      e.finish(a) shouldBe true
    }
  }

  test("should stop the querier of a canceled launch, also when it is still being requested") {
    withEnv { e =>
      val id = e.submit()
      val a  = e.attempt(id)
      e.tasks.cancel(e.job(id), alice)
      e.launcher.runAll()
      e.job(id).state shouldBe JobState.CANCELED
      e.launcher.stopped.toSeq shouldBe Seq(a -> false)
      e.start(a, "q1.1") shouldBe false
    }
  }

  test("should not stop a querier that runs its task when the answer to its launch is lost") {
    withEnv { e =>
      e.launcher.beforeLostAnswer = Some(l => e.start(l.attempt, "q1.1") shouldBe true)
      val a = e.attempt(e.submit())
      e.launcher.stopped.toSeq shouldBe Nil
      e.finish(a) shouldBe true
      e.job(a.jobId).state shouldBe JobState.FINISHED
      // One that hasn't started its task is stopped, since the task is launched again
      e.launcher.beforeLostAnswer = Some(_ => ())
      val b       = e.submit()
      val stopped = e.launcher.requests.last.attempt
      e.launcher.stopped.toSet shouldBe Set(a -> true, stopped -> false)
      e.start(stopped, "q2.1") shouldBe false
      e.pass(3)
      e.start(e.attempt(b), "q2.2") shouldBe true
    }
  }

  test("should give a querier whose token is refused the time to hear of it and stop") {
    withEnv(leaseSeconds = 300) { e =>
      e.launcher.showsCode = true
      val a = e.attempt(e.submit())
      e.claim(a, 1).accepted shouldBe true
      e.start(a, "q1.1") shouldBe true
      e.claim(a, 2).accepted shouldBe false
      // It hears of it with its next heartbeat, and its command may take 10 s to stop
      e.pass((e.tasks.heartbeatMillis / 1000).toInt + 10)
      e.job(a.jobId).state shouldBe JobState.RUNNING
      // Showing the code again doesn't give the task more time
      e.claim(a, 2).accepted shouldBe false
      e.pass(7)
      e.job(a.jobId).state shouldBe JobState.LOST
    }
  }

  test("should keep machines and pools apart") {
    withEnv { e =>
      val any = e.tasks.submit(TaskSpec("x").withMemoryBytes(GB), alice, ULID.newULID).jobId
      e.launcher.runAll()
      e.launcher.launched.size shouldBe 0
      e.tasks.waitingReasons(any) shouldBe "no runner is connected on box"
      def refused(t: TaskSpec) = errorOf(e.tasks.submit(t, alice, ULID.newULID))._2
      val task                 = TaskSpec("x").withMachine("pool").withMemoryBytes(GB)
      refused(task.withExclusive(true)) shouldContain "is a pool"
      refused(task.withCpus(3)) shouldContain "No machine is large enough"
      errorOf(e.tasks.lease(runner, TaskLeaseRequest("pool", "r1"))) shouldBe (
        StatusCode.INVALID_ARGUMENT,
        "pool is a pool: the server starts its queriers, one for each task"
      )
      val a = e.attempt(e.submit())
      errorOf(e.tasks.started(e.by(a), "pool", a))._1 shouldBe StatusCode.INVALID_ARGUMENT
      errorOf(e.tasks.fetch(alice, TaskFetchRequest("pool", a)))._1 shouldBe
        StatusCode.PERMISSION_DENIED
      errorOf(e.tasks.fetch(runner, TaskFetchRequest("box", a)))._1 shouldBe
        StatusCode.INVALID_ARGUMENT
    }
  }

  test("should not launch for an owner who may not run tasks any more") {
    withEnv { e =>
      val id = e.submit()
      val a  = e.attempt(id)
      e.access
        .revoke(Grant(Privilege.run_task, SecurableObject.machine("pool"), Grantee.User("alice")))
      e.start(a, "q1.1") shouldBe false
      e.pass(5)
      e.launcher.launched.size shouldBe 1
      e.tasks.waitingReasons(id) shouldBe "alice may not run tasks on pool any more"
    }
  }

  test("should exchange the code of a launch once, for the token of the process that shows it") {
    withEnv { e =>
      val Seq(a, b)     = Seq.fill(2)(e.attempt(e.submit()))
      def of(t: String) = e.tasks.launchedCaller(t)
      val code          = e.codeOf(a)
      of(code) shouldBe Some(LaunchCode("pool", a))
      // Another secret, another attempt with a's secret, and no code at all
      val flipped =
        if code.last == '0' then
          "1"
        else
          "0"
      of(code.dropRight(1) + flipped) shouldBe None
      of(code.replace(a.jobId, b.jobId).replace(a.attemptId, b.attemptId)) shouldBe None
      Seq("", "wvc_", "wvc_x_y_z", "wvq_x_y_z", "admin").foreach(t => of(t) shouldBe None)
      of(e.tokenOf(a)) shouldBe None
      e.claim(a) shouldBe LaunchClaimResponse(true)
      of(e.tokenOf(a)) shouldBe Some(e.by(a))
      // Its answer may have been lost
      e.claim(a).accepted shouldBe true
      e.claim(a, 2) shouldBe LaunchClaimResponse(false, Some(MachineTasks.CodeTaken))
      of(e.tokenOf(a, 2)) shouldBe None
      errorOf(e.tasks.claim(LaunchCode("pool", b), LaunchClaimRequest("x")))._1 shouldBe
        StatusCode.INVALID_ARGUMENT
      // Nobody else could read the code, so the task goes on
      e.start(a, "q1.1") shouldBe true
      e.finish(a) shouldBe true
      e.job(a.jobId).state shouldBe JobState.FINISHED
      // Neither the store nor what a log would show has the code
      val kept   = e.store.launchOf(a.jobId, a.attemptId).get
      val secret = code.split("_").last
      (kept.pool, kept.container) shouldBe ("pool", Some(s"container-${kept.launchId}"))
      kept.toString.contains(secret) shouldBe false
      e.launcher.requests.head.toString.contains(secret) shouldBe false
    }
  }

  test("should refuse the code of a launch after its deadline") {
    withEnv { e =>
      val a = e.attempt(e.submit())
      // Before the server looks for late launches, and after
      e.pass(119)
      e.clock.addAndGet(1500)
      e.claim(a).accepted shouldBe false
      e.pass(1)
      e.tasks.launchedCaller(e.codeOf(a)) shouldBe None
      e.claim(a).accepted shouldBe false
      e.pass(2)
      val next = e.attempt(a.jobId)
      e.tasks.launchedCaller(e.codeOf(next)) shouldBe Some(LaunchCode("pool", next))
      e.claim(next).accepted shouldBe true
    }
  }

  test("should launch again when someone else took the code before the querier did") {
    withEnv { e =>
      e.launcher.showsCode = true
      val a = e.attempt(e.submit())
      e.claim(a, 2).accepted shouldBe true
      // The querier comes second
      e.claim(a, 1) shouldBe LaunchClaimResponse(false, Some(MachineTasks.CodeTaken))
      e.launcher.runAll()
      e.tasks.launchedCaller(e.tokenOf(a, 2)) shouldBe None
      e.start(a, "stranger.1") shouldBe false
      e.launcher.stopped.toSeq shouldBe Seq(a -> false)
      e.tasks.waitingReasons(a.jobId) shouldContain "Someone else may have read it"
      // Each time
      for _ <- 1 to 2 do
        e.pass(3)
        val next = e.attempt(a.jobId)
        e.claim(next, 2)
        e.claim(next, 1)
      val job = e.job(a.jobId)
      (job.state, job.statusCode) shouldBe (JobState.FAILED, Some("LAUNCH_FAILED"))
      job.error.get shouldContain "Someone else may have read it"
    }
  }

  test("should end a task that someone else started with the code, whatever they report") {
    withEnv { e =>
      e.launcher.showsCode = true
      val ids = Seq.fill(2)(e.submit())
      for id <- ids do
        val a = e.attempt(id)
        e.claim(a, 2).accepted shouldBe true
        e.start(a, "stranger.1") shouldBe true
        e.claim(a, 1).accepted shouldBe false
        e.tasks.launchedCaller(e.tokenOf(a, 2)) shouldBe None
        // Calls that were on their way
        e.finish(a) shouldBe false
        e.beat(a)
      // A querier that ran it after all has time to stop the command
      e.pass(10)
      ids.map(e.job(_).state).toSet shouldBe Set(JobState.RUNNING)
      e.restart()
      e.pass(22)
      for id <- ids do
        val job = e.job(id)
        (job.state, job.statusCode) shouldBe (JobState.LOST, Some("RUNNER_LOST"))
        job.error.get shouldContain "Someone else may have read it, so its result can't be trusted"
      e.launcher.launched.size shouldBe 2
    }
  }

  test("should refuse the token of a finished task") {
    withEnv { e =>
      val a = e.attempt(e.submit())
      e.claim(a)
      e.start(a, "q1.1") shouldBe true
      e.tasks.launchedCaller(e.tokenOf(a)) shouldBe Some(e.by(a))
      e.finish(a) shouldBe true
      e.tasks.launchedCaller(e.tokenOf(a)) shouldBe None
    }
  }

  test("should let a querier speak for its own attempt only, and no user for a pool") {
    withEnv { e =>
      val Seq(a, b)          = Seq.fill(2)(e.attempt(e.submit()))
      val q                  = e.by(a)
      def code(body: => Any) = errorOf(body)._1
      code(e.tasks.fetch(q, TaskFetchRequest("pool", b))) shouldBe StatusCode.PERMISSION_DENIED
      code(e.tasks.started(q, "pool", b, Some("x"))) shouldBe StatusCode.PERMISSION_DENIED
      code(e.tasks.heartbeat(q, TaskHeartbeatRequest("pool", Seq(a, b)))) shouldBe
        StatusCode.PERMISSION_DENIED
      code(e.tasks.appendLog(q, TaskLogAppend("pool", b, 0, "x"))) shouldBe
        StatusCode.PERMISSION_DENIED
      code(e.tasks.appendOutput(q, TaskLogAppend("pool", b, 0, "x"))) shouldBe
        StatusCode.PERMISSION_DENIED
      code(e.tasks.finished(q, TaskFinishRequest("pool", b, TaskOutcome.EXITED, Some(0)))) shouldBe
        StatusCode.PERMISSION_DENIED
      code(e.tasks.fetch(q, TaskFetchRequest("box", a))) shouldBe StatusCode.PERMISSION_DENIED
      // Also one with `serve`
      code(e.tasks.started(runner, "pool", a, Some("x"))) shouldBe StatusCode.INVALID_ARGUMENT
      e.start(a, "q1.1") shouldBe true
    }
  }

  test("should know which querier has a task after a restart") {
    withEnv { e =>
      val Seq(a, b) = Seq.fill(2)(e.attempt(e.submit()))
      e.claim(a)
      e.claim(b)
      e.start(a, "q1.1") shouldBe true
      e.restart()
      e.launcher.runAll()
      // The answer to its first start may have been lost
      e.start(a, "q1.2") shouldBe false
      e.start(a, "q1.1") shouldBe true
      e.tasks.launchedCaller(e.tokenOf(a)) shouldBe Some(e.by(a))
      // The other one hadn't started
      e.tasks.launchedCaller(e.tokenOf(b)) shouldBe None
      e.start(b, "q2.1") shouldBe false
      e.launcher.queriers(a) = LaunchedQueriers(0, Map("q1" -> "killed"))
      e.tasks.checkQueriers()
      e.pass(16)
      e.job(a.jobId).state shouldBe JobState.LOST
    }
  }

  test("should read pools from the machines file") {
    def pool(more: String) =
      s"""{"pools": {"p": {"launcher": "local", "cpus": 2, "memory": "4GB", "maxRunning": 3,
         |  "command": ["sudo", "runner.py"], "account": "task"${more}}}}""".stripMargin
    val c = MachineConfig.parse(pool(""", "launchTimeoutSeconds": 60, "folder": "/w""""))
    c.machines("p") shouldBe MachineCapacity(2, 4 * GB, queriers = 3)
    c.pools("p") shouldBe
      PoolConfig(LocalLauncherConfig(Seq("sudo", "runner.py"), "task", "/w"), 60)
    (c.names, c.anyMachine) shouldBe (Seq("p"), Nil)
    def problem(text: String) = errorOf(MachineConfig.parse(text))._2
    problem(pool(""", "size": 1""")) shouldContain "unknown key 'size' in pool 'p'"
    problem(pool("").replace("local", "remote")) shouldContain "launcher of pool 'p' must be"
    problem(pool("").replace("\"maxRunning\": 3", "\"maxRunning\": 0")) shouldContain
      "maxRunning of pool 'p'"
    problem(pool("").replace(", \"account\": \"task\"", "")) shouldContain "pool 'p' has no account"
    problem(
      pool("").replaceFirst("\\{", """{"machines": {"p": {"cpus": 1, "memory": "1GB"}}, """)
    ) shouldContain "both a machine and a pool"
    problem("""{"logs": {}}""") shouldContain "no machines and no pools"
    // Commands could read the server's keys
    errorOf(QuerierLaunchers.of(c, "http://localhost", "target", ownAccount = "task"))
      ._2 shouldContain "the server's own account"
  }

end PoolTasksTest
