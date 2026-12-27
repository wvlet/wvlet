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

  private class Env(val store: JobStore):
    val clock    = AtomicLong(1000000L)
    val access   = InMemoryAccessControl(AccessPolicy())
    val launcher = FakeLauncher()
    val config   = MachineConfig(
      Map("box" -> MachineCapacity(4, 16 * GB), "pool" -> MachineCapacity(2, 4 * GB, queriers = 2)),
      pools = Map("pool" -> PoolConfig(LocalLauncherConfig(Seq("x"), "x", "x"), 120))
    )

    for m <- config.names do
      access.grant(Grant(Privilege.run_task, SecurableObject.machine(m), Grantee.User("alice")))
      access.grant(Grant(Privilege.serve, SecurableObject.machine(m), Grantee.User("runner")))

    val tasks = MachineTasks(
      store,
      config,
      access,
      AccessAudit.none,
      () => clock.get,
      Map("pool" -> launcher),
      Some(launcher.executor)
    )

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

    def attempt(id: String)               = TaskAttempt(id, job(id).attemptId)
    def start(a: TaskAttempt, by: String) = tasks.started(runner, "pool", a, Some(by))
    def fetch(a: TaskAttempt)             = tasks.fetch(runner, TaskFetchRequest("pool", a)).task
    def beat(a: TaskAttempt)   = tasks.heartbeat(runner, TaskHeartbeatRequest("pool", Seq(a)))
    def finish(a: TaskAttempt) =
      val done = tasks.finished(runner, TaskFinishRequest("pool", a, TaskOutcome.EXITED, Some(0)))
      launcher.runAll()
      done

    def job(id: String): JobInfo = store.get(id).get

  end Env

  private def withEnv(body: Env => Unit): Unit =
    val store = JobStore.open(
      JobStoreConfig(FileSystem.createTempDirectory("jobs", Some(base)).toString)
    )
    try
      val env = Env(store)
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
      // A start after a success isn't delayed by those failures
      e.launcher.problem = None
      e.pass(10)
      e.submit()
      e.launcher.launched.size shouldBe 1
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
      errorOf(e.tasks.started(runner, "pool", a))._1 shouldBe StatusCode.INVALID_ARGUMENT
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

  test("should read pools from the machines file") {
    def pool(more: String) =
      s"""{"pools": {"p": {"launcher": "local", "cpus": 2, "memory": "4GB", "maxRunning": 3,
         |  "command": ["sudo", "runner.py"], "account": "task", "tokenFile": "/t"${more}}}}"""
        .stripMargin
    val c = MachineConfig.parse(pool(""", "launchTimeoutSeconds": 60, "folder": "/w""""))
    c.machines("p") shouldBe MachineCapacity(2, 4 * GB, queriers = 3)
    c.pools("p") shouldBe
      PoolConfig(LocalLauncherConfig(Seq("sudo", "runner.py"), "task", "/t", "/w"), 60)
    (c.names, c.anyMachine) shouldBe (Seq("p"), Nil)
    def problem(text: String) = errorOf(MachineConfig.parse(text))._2
    problem(pool(""", "size": 1""")) shouldContain "unknown key 'size' in pool 'p'"
    problem(pool("").replace("local", "remote")) shouldContain "launcher of pool 'p' must be"
    problem(pool("").replace("\"maxRunning\": 3", "\"maxRunning\": 0")) shouldContain
      "maxRunning of pool 'p'"
    problem(pool("").replace("\"account\": \"task\",", "")) shouldContain "pool 'p' has no account"
    problem(
      pool("").replaceFirst("\\{", """{"machines": {"p": {"cpus": 1, "memory": "1GB"}}, """)
    ) shouldContain "both a machine and a pool"
    problem("""{"logs": {}}""") shouldContain "no machines and no pools"
    // Commands could read the server's keys
    errorOf(QuerierLaunchers.of(c, "http://localhost", "target", ownAccount = "task"))
      ._2 shouldContain "the server's own account"
  }

end PoolTasksTest
