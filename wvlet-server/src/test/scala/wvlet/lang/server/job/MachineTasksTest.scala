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

class MachineTasksTest extends UniTest:
  private val base = IOPath.of("target", "machine-tasks-test")
  FileSystem.createDirectoryIfNotExists(base)

  private val alice  = Principal("alice", org = Some("a"))
  private val runner = Principal("runner", org = Some("a"))
  private val GB     = 1L << 30

  private def grant(p: Privilege, machine: String, to: Principal): Grant = Grant(
    p,
    SecurableObject.machine(machine),
    Grantee.User(to.user)
  )

  private class Env(val store: JobStore):
    val clock  = AtomicLong(1000000L)
    val access = InMemoryAccessControl(AccessPolicy(orgAdmins = Map("a" -> Set("carol"))))
    var config = MachineConfig(
      Map("big" -> MachineCapacity(20, 100 * GB, 10), "small" -> MachineCapacity(4, 16 * GB)),
      benchCores = Map("big" -> "5-9,15-19")
    )

    for m <- config.names do
      access.grant(grant(Privilege.run_task, m, alice))
      access.grant(grant(Privilege.serve, m, runner))

    var tasks: MachineTasks = newTasks()

    private def newTasks(): MachineTasks =
      val t = MachineTasks(store, config, access, AccessAudit.none, clock = () => clock.get)
      t.start()
      t

    def restart(): Unit =
      tasks.close()
      tasks = newTasks()

    def submit(task: TaskSpec): String = tasks.submit(task, alice, ULID.newULID).jobId
    def lease(machine: String, runnerId: String = "r1"): Option[LeasedTask] =
      tasks.lease(runner, TaskLeaseRequest(machine, runnerId)).task

    def start(l: LeasedTask, machine: String): Boolean = tasks.started(runner, machine, l.attempt)
    def run(machine: String): LeasedTask               =
      val l = lease(machine).get
      start(l, machine) shouldBe true
      l

    def finish(l: LeasedTask, machine: String, outcome: TaskOutcome, code: Option[Int] = None) =
      tasks.finished(runner, TaskFinishRequest(machine, l.attempt, outcome, code))

    def beat(machine: String, ls: LeasedTask*): TaskHeartbeatResponse = tasks.heartbeat(
      runner,
      TaskHeartbeatRequest(machine, ls.map(_.attempt))
    )

    /** A heartbeat of a runner that can't get the machine's lock for the tasks */
    def beatWaiting(machine: String, ls: LeasedTask*): Seq[TaskAttempt] =
      tasks
        .heartbeat(
          runner,
          TaskHeartbeatRequest(machine, ls.map(_.attempt), ls.map(_.attempt.jobId))
        )
        .unknown

    def pass(seconds: Int): Unit = (1 to seconds).foreach { _ =>
      clock.addAndGet(1000)
      tasks.tick()
    }

    def job(id: String): JobInfo    = store.get(id).get
    def state(id: String): JobState = job(id).state
    def reason(id: String): String  = tasks.waitingReasons(id)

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

  private def codeOf(body: => Any): StatusCode = intercept[WvletLangException](body).statusCode

  test("should give a machine that is only named no task that names none, also one that waited") {
    withEnv { e =>
      val any = e.submit(TaskSpec("make"))
      e.config = e.config.copy(onlyNamed = Set("small"))
      e.restart()
      e.lease("small") shouldBe None
      val named = e.submit(TaskSpec("test").withMachine("small"))
      e.run("small").attempt.jobId shouldBe named
      e.run("big").attempt.jobId shouldBe any
      e.tasks.machines(alice).map(m => m.name -> m.onlyNamed) shouldBe
        Seq("big" -> false, "small" -> true)
    }
  }

  test("should let its owner cancel a task that names no machine when all are only named") {
    withEnv { e =>
      val any = e.submit(TaskSpec("make"))
      e.config = e.config.copy(onlyNamed = Set("big", "small"))
      e.restart()
      e.lease("small") shouldBe None
      e.reason(any) shouldBe "it names no machine, and the server has none for such tasks now"
      codeOf(e.submit(TaskSpec("test"))) shouldBe StatusCode.INVALID_ARGUMENT
      e.tasks.readLog(e.job(any), alice, TaskLogRequest(any)).text shouldBe ""
      e.tasks.cancel(e.job(any), alice)
      e.state(any) shouldBe JobState.CANCELED
    }
  }

  test("should run a task from submission to its exit code") {
    withEnv { e =>
      val id = e.submit(TaskSpec("make").withMachine("big").withCpus(8))
      e.job(id).target shouldBe "big"
      e.reason(id) shouldBe "no runner is connected on big"
      val l = e.lease("big").get
      l.task.command shouldBe "make"
      e.reason(id) shouldBe "it is starting on big"
      e.lease("big") shouldBe None
      e.state(id) shouldBe JobState.QUEUED
      e.start(l, "big") shouldBe true
      // The runner may ask again when the answer was lost
      e.start(l, "big") shouldBe true
      e.state(id) shouldBe JobState.RUNNING
      e.finish(l, "big", TaskOutcome.EXITED, Some(3)) shouldBe true
      e.finish(l, "big", TaskOutcome.EXITED, Some(0)) shouldBe false
      val done = e.job(id)
      (done.state, done.exitCode, done.statusCode) shouldBe
        (JobState.FAILED, Some(3), Some("TASK_FAILED"))
      val ok = e.submit(TaskSpec("true"))
      e.finish(e.run("big"), "big", TaskOutcome.EXITED, Some(0)) shouldBe true
      (e.state(ok), e.job(ok).target) shouldBe (JobState.FINISHED, "big")
    }
  }

  test("should say why tasks wait") {
    withEnv { e =>
      e.lease("big")
      val test  = e.submit(TaskSpec("test").withMachine("big").withCpus(12))
      val run   = e.run("big")
      val bench = e.submit(TaskSpec("bench").withMachine("big").withExclusive(true))
      e.reason(bench) shouldBe "it needs big alone, and another task runs there"
      e.finish(run, "big", TaskOutcome.EXITED, Some(0))
      e.state(test) shouldBe JobState.FINISHED
      val b = e.run("big")
      b.attempt.jobId shouldBe bench
      val later = e.submit(TaskSpec("later"))
      e.reason(later) shouldBe "a task that needs big alone has it"
      e.finish(b, "big", TaskOutcome.EXITED, Some(0))
      e.run("big").attempt.jobId shouldBe later
      val wide = e.submit(TaskSpec("wide").withMachine("big").withCpus(20))
      e.reason(wide) shouldBe "it needs 20 CPUs, and big has 19 free"
      e.tasks.cancel(e.job(wide), alice)
      e.state(wide) shouldBe JobState.CANCELED
      val heavy = e.submit(TaskSpec("heavy").withMachine("big").withMemoryBytes(100 * GB))
      e.reason(heavy) shouldBe "it needs 100 GB of memory, and big has 99 GB free"
    }
  }

  test("should let tasks that share a machine pass a waiting benchmark for ten minutes") {
    withEnv { e =>
      e.lease("big")
      def shared(name: String) = e.submit(TaskSpec(name).withMachine("big"))
      def bench(name: String)  = e.submit(TaskSpec(name).withMachine("big").withExclusive(true))
      def ends(l: LeasedTask)  = e.finish(l, "big", TaskOutcome.EXITED, Some(0))
      def pass(s: Int, ls: LeasedTask*) =
        for _ <- 0 until s by 30 do
          e.pass(30)
          e.beat("big", ls*)
      val b0    = bench("b0")
      val first = e.run("big")
      val b1    = bench("b1")
      val b2    = bench("b2")
      val a     = shared("a")
      val b     = shared("b")
      pass(1200, first)
      ends(first)
      // Those that waited run together before the next benchmark
      val sa = e.run("big")
      val sb = e.run("big")
      (sa.attempt.jobId, sb.attempt.jobId) shouldBe (a, b)
      e.lease("big") shouldBe None
      e.reason(b1) shouldBe "it needs big alone, and 2 other tasks run there"
      pass(570, sa, sb)
      val c  = shared("c")
      val sc = e.run("big")
      sc.attempt.jobId shouldBe c
      ends(sc)
      pass(60, sa, sb)
      // The time is over, for both benchmarks
      val d = shared("d")
      e.lease("big") shouldBe None
      e.reason(d) shouldBe "an older task waits for big"
      ends(sa)
      ends(sb)
      for id <- Seq(b1, b2, d) do
        val l = e.run("big")
        l.attempt.jobId shouldBe id
        ends(l)
    }
  }

  test("should let a task for any machine pass a benchmark once each machine has one") {
    Seq(true, false).foreach { benchOnSmall =>
      withEnv { e =>
        e.lease("big")
        e.lease("small")
        def bench(machine: String) = e.submit(
          TaskSpec("bench").withMachine(machine).withExclusive(true)
        )
        bench("big")
        val first = e.run("big")
        if benchOnSmall then
          bench("small")
        else
          e.submit(TaskSpec("full").withMachine("small").withCpus(4))
        e.run("small")
        val next = bench("big")
        val any  = e.submit(TaskSpec("any"))
        e.finish(first, "big", TaskOutcome.EXITED, Some(0))
        // Where others share a machine, it waits there
        e.run("big").attempt.jobId shouldBe {
          if benchOnSmall then
            any
          else
            next
        }
      }
    }
  }

  test("should let others share a machine while a benchmark waits for a lock held outside") {
    withEnv { e =>
      e.lease("big")
      val bench = e.submit(TaskSpec("bench").withMachine("big").withExclusive(true))
      val b     = e.lease("big").get
      e.beatWaiting("big", b) shouldBe Nil
      e.beatWaiting("big", b) shouldBe Nil
      // Nobody could use the machine meanwhile
      e.beatWaiting("big", b) shouldBe Nil
      e.reason(bench) shouldBe "big is locked by a command that isn't in this queue"
      val test = e.submit(TaskSpec("test").withMachine("big"))
      e.beatWaiting("big", b) shouldBe Seq(b.attempt)
      e.start(b, "big") shouldBe false
      val t = e.run("big")
      t.attempt.jobId shouldBe test
      e.reason(bench) shouldBe "it needs big alone, and another task runs there"
      e.finish(t, "big", TaskOutcome.EXITED, Some(0))
      e.run("big").attempt.jobId shouldBe bench
    }
  }

  test("should move a benchmark for any machine to a free one, though others could pass it") {
    withEnv { e =>
      e.lease("big")
      val bench = e.submit(TaskSpec("bench").withExclusive(true))
      val b     = e.lease("big").get
      e.lease("small")
      val busy =
        e.submit(TaskSpec("busy").withMachine("small"))
        e.run("small")

      e.beatWaiting("big", b) shouldBe Nil
      e.beatWaiting("big", b) shouldBe Nil
      e.finish(busy, "small", TaskOutcome.EXITED, Some(0))
      val test = e.submit(TaskSpec("test").withMachine("big"))
      e.beatWaiting("big", b) shouldBe Seq(b.attempt)
      e.run("small").attempt.jobId shouldBe bench
      e.run("big").attempt.jobId shouldBe test
    }
    withEnv { e =>
      e.lease("big")
      val bench = e.submit(TaskSpec("bench").withExclusive(true))
      val b     = e.lease("big").get
      e.lease("small")
      val busy =
        e.submit(TaskSpec("busy").withMachine("small"))
        e.run("small")

      val test = e.submit(TaskSpec("test").withMachine("big"))
      e.beatWaiting("big", b) shouldBe Nil
      // The other machine is busy, and this one can be shared meanwhile
      e.beatWaiting("big", b) shouldBe Seq(b.attempt)
      e.run("big").attempt.jobId shouldBe test
      e.finish(busy, "small", TaskOutcome.EXITED, Some(0))
      e.run("small").attempt.jobId shouldBe bench
    }
  }

  test("should run one benchmark on its own cores beside others") {
    withEnv { e =>
      e.lease("big")
      e.lease("small")
      val tests = Seq.fill(3)(e.submit(TaskSpec("test").withMachine("big").withCpus(6)))
      val runs  = tests.map(_ => e.run("big"))
      runs.map(r => (r.benchCores, r.onBenchCores)).distinct shouldBe
        Seq((Some("5-9,15-19"), false))
      // It takes ten CPUs, though it asks for one
      val rough = e.submit(TaskSpec("rough").withMachine("big-bench"))
      e.reason(rough) shouldBe "it needs 10 CPUs, and big has 2 free"
      val later = e.submit(TaskSpec("later").withMachine("big"))
      e.reason(later) shouldBe "an older task waits for big"
      e.finish(runs(0), "big", TaskOutcome.EXITED, Some(0))
      e.finish(runs(1), "big", TaskOutcome.EXITED, Some(0))
      val r = e.run("big")
      (r.attempt.jobId, r.onBenchCores) shouldBe (rough, true)
      e.job(rough).target shouldBe "big"
      e.run("big").attempt.jobId shouldBe later
      e.tasks.machines(alice).map(_.usedCpus) shouldBe Seq(17, 0)
      // It keeps its cores after a restart
      e.restart()
      e.lease("big")
      val second = e.submit(TaskSpec("rough").withMachine("big-bench"))
      e.reason(second) shouldBe "another task has the benchmark cores of big"
      e.tasks.cancel(e.job(second), alice)
      val alone = e.submit(TaskSpec("bench").withMachine("big").withExclusive(true))
      e.reason(alone) shouldBe "it needs big alone, and 3 other tasks run there"
      // The part has no grants of its own
      e.access.revoke(grant(Privilege.run_task, "big", alice))
      codeOf(e.submit(TaskSpec("rough").withMachine("big-bench"))) shouldBe
        StatusCode.PERMISSION_DENIED
    }
    withEnv { e =>
      def refused(t: TaskSpec) = codeOf(e.submit(t))
      refused(TaskSpec("x").withMachine("small-bench")) shouldBe StatusCode.PERMISSION_DENIED
      refused(TaskSpec("x").withMachine("big-bench").withCpus(11)) shouldBe
        StatusCode.INVALID_ARGUMENT
      refused(TaskSpec("x").withMachine("big-bench").withExclusive(true)) shouldBe
        StatusCode.INVALID_ARGUMENT
    }
  }

  test("should move a task for any machine off one that something outside has locked") {
    withEnv { e =>
      e.lease("big")
      val pinned = e.submit(TaskSpec("bench").withMachine("big"))
      val p      = e.lease("big").get
      val free   = e.submit(TaskSpec("test"))
      val large  = e.submit(TaskSpec("large").withCpus(10))
      val f      = e.lease("big").get
      val l      = e.lease("big").get
      (f.attempt.jobId, l.attempt.jobId) shouldBe (free, large)
      // There is no other machine yet
      e.beatWaiting("big", p, f, l) shouldBe Nil
      e.beatWaiting("big", p, f, l) shouldBe Nil
      e.reason(free) shouldBe "big is locked by a command that isn't in this queue"
      e.lease("small") shouldBe None
      // Neither the pinned task nor the one too large for the other machine moves
      e.beatWaiting("big", p, f, l) shouldBe Seq(f.attempt)
      e.start(f, "big") shouldBe false
      e.run("small").attempt.jobId shouldBe free
      (e.job(free).target, e.state(pinned), e.state(large)) shouldBe
        ("small", JobState.QUEUED, JobState.QUEUED)

      // The next one goes past the locked machine, until a task got the lock
      e.submit(TaskSpec("next"))
      e.run("small").task.command shouldBe "next"
      e.start(p, "big") shouldBe true
      e.start(l, "big") shouldBe true
      e.submit(TaskSpec("a").withCpus(3))
      e.run("big").task.command shouldBe "a"
    }
    withEnv { e =>
      e.lease("big")
      e.lease("small")
      e.submit(TaskSpec("s").withMachine("small"))
      val s = e.run("small")
      e.submit(TaskSpec("x").withMachine("small").withCpus(4))
      val ls = Seq(1, 2, 2).map { n =>
        e.submit(TaskSpec("test").withCpus(n))
        e.lease("big").get
      }
      // At first the runner may just be taking the lock. Then the older task holds the other
      // machine, though there is room
      e.beatWaiting("big", ls*) shouldBe Nil
      e.beatWaiting("big", ls*) shouldBe Nil
      e.finish(s, "small", TaskOutcome.EXITED, Some(0))
      e.finish(e.run("small"), "small", TaskOutcome.EXITED, Some(0))
      // Only as many as start there
      e.beatWaiting("big", ls*) shouldBe ls.take(2).map(_.attempt)
      Seq.fill(2)(e.run("small").attempt.jobId) shouldBe ls.take(2).map(_.attempt.jobId)
      e.start(ls.head, "big") shouldBe false
      e.start(ls.last, "big") shouldBe true
    }
  }

  test("should end a running task of a lost runner as LOST, and never run it again") {
    withEnv { e =>
      val id = e.submit(TaskSpec("make").withMachine("big"))
      val l  = e.run("big")
      e.pass(50)
      e.beat("big", l) shouldBe TaskHeartbeatResponse()
      e.pass(50)
      e.state(id) shouldBe JobState.RUNNING
      // The server itself stood still, so the runner couldn't reach it
      e.clock.addAndGet(3600 * 1000)
      e.tasks.tick()
      e.state(id) shouldBe JobState.RUNNING
      e.pass(15)
      (e.state(id), e.job(id).statusCode) shouldBe (JobState.LOST, Some("RUNNER_LOST"))
      // The runner comes back: it must stop the command, and its report comes too late
      e.beat("big", l).unknown shouldBe Seq(l.attempt)
      e.finish(l, "big", TaskOutcome.EXITED, Some(0)) shouldBe false
      e.state(id) shouldBe JobState.LOST
      e.lease("big") shouldBe None
    }
  }

  test("should give a task to a runner again when the first one was lost before the start") {
    withEnv { e =>
      val id    = e.submit(TaskSpec("make").withMachine("big"))
      val first = e.lease("big").get
      e.pass(61)
      e.state(id) shouldBe JobState.QUEUED
      e.start(first, "big") shouldBe false
      val second = e.lease("big").get
      second.attempt.jobId shouldBe id
      (second.attempt.attemptId == first.attempt.attemptId) shouldBe false
      e.start(first, "big") shouldBe false
      e.start(second, "big") shouldBe true
    }
  }

  test("should let a new runner take a machine over, and leave running tasks to the old one") {
    withEnv { e =>
      val runs =
        e.submit(TaskSpec("runs").withMachine("big"))
        e.run("big")
      val waits  = e.submit(TaskSpec("waits").withMachine("big"))
      val leased = e.lease("big").get
      // The old one hadn't started it, so the new one gets it
      val again = e.lease("big", "r2").get
      again.attempt.jobId shouldBe waits
      e.start(leased, "big") shouldBe false
      e.start(again, "big") shouldBe true
      e.submit(TaskSpec("more").withMachine("big"))
      val old = e.tasks.lease(runner, TaskLeaseRequest("big", "r1", 60000))
      (old.task, old.isReplaced) shouldBe (None, true)
      e.finish(runs, "big", TaskOutcome.EXITED, Some(0)) shouldBe true
      e.lease("big", "r2").isDefined shouldBe true
    }
  }

  test("should keep a log that a runner may resend, and that only those who may run tasks read") {
    withEnv { e =>
      val id                          = e.submit(TaskSpec("make").withMachine("big"))
      val l                           = e.lease("big").get
      def add(at: Long, text: String) = e
        .tasks
        .appendLog(runner, TaskLogAppend("big", l.attempt, at, text))
      add(0, "x").accepted shouldBe false // not started
      e.start(l, "big")
      add(0, "héllo") shouldBe TaskLogAppended(true, 6)
      add(0, "héllo") shouldBe TaskLogAppended(true, 6)
      add(0, "héllo wor") shouldBe TaskLogAppended(true, 10)
      add(20, "gap") shouldBe TaskLogAppended(true, 10)
      def read(p: Principal, at: Option[Long]) = e
        .tasks
        .readLog(e.job(id), p, TaskLogRequest(id, at))
      read(alice, Some(0)) shouldBe TaskLogPage("héllo wor", 0, 10, 10, Some(JobState.RUNNING))
      read(alice, Some(6)).text shouldBe " wor"
      read(alice, None).text shouldBe "héllo wor"
      codeOf(read(Principal("bob", org = Some("a")), None)) shouldBe StatusCode.PERMISSION_DENIED
      e.finish(l, "big", TaskOutcome.EXITED, Some(0))
      add(10, "late").accepted shouldBe false
      read(alice, Some(10)) shouldBe TaskLogPage("", 10, 10, 10, Some(JobState.FINISHED))
    }
  }

  test("should read a log in parts without cutting characters, and delete old logs") {
    val dir  = FileSystem.createTempDirectory("logs", Some(base)).toString
    val logs = TaskLogs(dir, TaskLogLimits(perTask = 100, total = 60))
    val text = "aé漢😀" * 5
    logs.append("j1", 0, text) shouldBe 50
    logs.append("j1", 50, text + "x") shouldBe 50
    val sb = StringBuilder()
    var at = 0L
    while at < 50 do
      val page = logs.read("j1", Some(at), 7)
      (page.offset, page.nextOffset > at) shouldBe (at, true)
      sb ++= page.text
      at = page.nextOffset
    sb.toString shouldBe text
    text.endsWith(logs.read("j1", None, 6).text) shouldBe true
    logs.append("j2", 0, text)
    logs.append("gone", 0, text)
    logs.sweep {
      case "gone" =>
        None
      case id =>
        Some(id == "j1")
    }
    Seq("j1", "j2", "gone").map(logs.sizeOf) shouldBe Seq(50L, 0L, 0L)
  }

  test("should go on with running tasks over a restart, and fence the leased ones") {
    withEnv { e =>
      val runs    = e.submit(TaskSpec("runs").withMachine("big").withCpus(15))
      val running = e.run("big")
      val waits   = e.submit(TaskSpec("leased").withMachine("big").withCpus(5))
      val leased  = e.lease("big").get
      e.restart()
      e.state(runs) shouldBe JobState.RUNNING
      e.beat("big", running, leased) shouldBe TaskHeartbeatResponse(unknown = Seq(leased.attempt))
      e.start(leased, "big") shouldBe false
      e.run("big").attempt.jobId shouldBe waits
      e.finish(running, "big", TaskOutcome.EXITED, Some(0)) shouldBe true
      e.state(runs) shouldBe JobState.FINISHED
    }
  }

  test("should stop a running task through its runner") {
    withEnv { e =>
      val id = e.submit(TaskSpec("make").withMachine("big"))
      val l  = e.run("big")
      e.tasks.cancel(e.job(id), alice)
      e.state(id) shouldBe JobState.RUNNING
      e.job(id).cancelRequestedAt.isDefined shouldBe true
      // A restarted server still knows
      e.restart()
      e.beat("big", l).cancel shouldBe Seq(l.attempt)
      e.finish(l, "big", TaskOutcome.CANCELED) shouldBe true
      e.state(id) shouldBe JobState.CANCELED
    }
  }

  test("should need run_task to submit and cancel, and serve on the runner's own machine") {
    withEnv { e =>
      val bob   = Principal("bob", org = Some("a"))
      val admin = Principal("carol", org = Some("a"))
      for p <- Seq(bob, admin, runner) do
        codeOf(e.tasks.submit(TaskSpec("id"), p, ULID.newULID)) shouldBe
          StatusCode.PERMISSION_DENIED
      e.tasks.machines(bob) shouldBe Nil
      e.tasks.machines(alice).map(_.name) shouldBe Seq("big", "small")
      codeOf(e.submit(TaskSpec("id").withMachine("unknown"))) shouldBe StatusCode.PERMISSION_DENIED
      val id = e.submit(TaskSpec("id").withMachine("big"))
      codeOf(e.tasks.cancel(e.job(id), admin)) shouldBe StatusCode.PERMISSION_DENIED
      codeOf(e.tasks.lease(alice, TaskLeaseRequest("big", "r"))) shouldBe
        StatusCode.PERMISSION_DENIED
      val l = e.lease("big").get
      codeOf(e.tasks.started(alice, "big", l.attempt)) shouldBe StatusCode.PERMISSION_DENIED
      // The runner of another machine can't touch it
      e.start(l, "small") shouldBe false
      e.beat("small", l).unknown shouldBe Seq(l.attempt)
      e.start(l, "big") shouldBe true
      e.finish(l, "small", TaskOutcome.EXITED, Some(0)) shouldBe false
      e.state(id) shouldBe JobState.RUNNING
    }
  }

  test("should not start a task whose owner lost the grant while it waited") {
    withEnv { e =>
      val id = e.submit(TaskSpec("id").withMachine("big"))
      val l  = e.lease("big").get
      e.access.revoke(grant(Privilege.run_task, "big", alice))
      e.start(l, "big") shouldBe false
      e.lease("big") shouldBe None
      e.reason(id) shouldBe "alice may not run tasks on big any more"
      e.state(id) shouldBe JobState.QUEUED
    }
  }

  test("should refuse tasks that can never run or that show a secret") {
    withEnv { e =>
      codeOf(e.submit(TaskSpec("x").withMachine("small").withCpus(8))) shouldBe
        StatusCode.INVALID_ARGUMENT
      codeOf(e.submit(TaskSpec("x").withCpus(21))) shouldBe StatusCode.INVALID_ARGUMENT
      for t <- Seq(
          TaskSpec(" "),
          TaskSpec("x").withCpus(0),
          TaskSpec("x").withTimeLimitSeconds(0),
          TaskSpec("x").withFolder("https://me:hunter2@host/x"),
          TaskSpec("x").withName(" "),
          TaskSpec("x").withName("a\nb"),
          TaskSpec("x").withName("a\u202eb"),
          TaskSpec("x").withName("x" * 101),
          TaskSpec("x").withLabels(Map("PR" -> "1")),
          TaskSpec("x").withLabels(Map("a/b" -> "1")),
          TaskSpec("x").withLabels(Map("name" -> "1")),
          TaskSpec("x").withLabels(Map("pr" -> "")),
          TaskSpec("x").withLabels(Map("pr" -> "1" * 201)),
          TaskSpec("x").withLabels((1 to 17).map(i => s"k${i}" -> "v").toMap)
        )
      do
        codeOf(e.submit(t)) shouldBe StatusCode.INVALID_ARGUMENT
      val err = intercept[WvletLangException](e.submit(TaskSpec("DB_PASSWORD=hunter2 make")))
      err.getMessage.contains("hunter2") shouldBe false
      for t <- Seq(
          TaskSpec("x").withName("DB_PASSWORD=hunter2"),
          TaskSpec("x").withLabels(Map("url" -> "https://me:hunter2@host/x")),
          TaskSpec("x").withLabels(Map("api_key" -> "hunter2"))
        )
      do
        val e2 = intercept[WvletLangException](e.submit(t))
        e2.getMessage shouldContain "The name or a label seems to hold a secret"
        e2.getMessage.contains("hunter2") shouldBe false
      e.store.active() shouldBe Nil
    }
  }

  test("should place tasks without reading their names and labels") {
    withEnv { e =>
      val claims = Map("machine" -> "small", "exclusive" -> "true", "cpus" -> "20")
      val id     = e.submit(TaskSpec("x").withMachine("big").withName("small").withLabels(claims))
      val same   = e.submit(TaskSpec("x").withMachine("big"))
      e.lease("small") shouldBe None
      Set(e.lease("big"), e.lease("big")).flatten.map(_.attempt.jobId) shouldBe Set(id, same)
    }
  }

  test("should start one task per request id") {
    withEnv { e =>
      val request = ULID.newULID
      val task    = TaskSpec("make")
      e.tasks.submit(task, alice, request).jobId shouldBe request.toString
      e.restart()
      e.tasks.submit(task, alice, request).jobId shouldBe request.toString
      e.store.active().size shouldBe 1
      codeOf(e.tasks.submit(TaskSpec("other"), alice, request)) shouldBe StatusCode.INVALID_ARGUMENT
    }
  }

  test("should let an admin end a task whose machine is no longer configured") {
    withEnv { e =>
      val id = e.submit(TaskSpec("id").withMachine("big"))
      e.tasks.close()
      val off = MachineTasks(e.store, MachineConfig.none, e.access, AccessAudit.none)
      off.start()
      try
        off.waitingReasons(id) shouldBe "the server runs no tasks on machines now"
        codeOf(off.cancel(e.job(id), alice)) shouldBe StatusCode.PERMISSION_DENIED
        off.cancel(e.job(id), Principal.admin)
        e.state(id) shouldBe JobState.CANCELED
      finally
        off.close()
    }
  }

  test("should refuse tasks without machines") {
    withEnv { e =>
      val off = MachineTasks(e.store, MachineConfig.none, e.access, AccessAudit.none)
      codeOf(off.submit(TaskSpec("id"), Principal.admin, ULID.newULID)) shouldBe
        StatusCode.NOT_IMPLEMENTED
      codeOf(off.lease(Principal.admin, TaskLeaseRequest("big", "r"))) shouldBe
        StatusCode.NOT_IMPLEMENTED
      off.close()
    }
  }

  test("should recognize secrets in commands, and let others pass") {
    Seq(
      "curl -H 'Authorization: Bearer abc' https://x",
      "curl -u me:hunter2 https://x",
      "export API_KEY=abc123",
      "tool --token abc",
      "tool --token=abc",
      "mysql -u root -phunter2 db",
      "PGPASSWORD='x1' psql",
      "git clone https://me:hunter2@host/r.git",
      "SECRET_KEY=hunter2 ./manage.py test",
      "DB_PASS=hunter2 make",
      "DB_PWD=hunter2 make",
      "echo ghp_abcdefghijklmnopqrstuvwxyz0123456789",
      """curl -d '{"password": "x"}' https://x"""
    ).filterNot(CommandSecrets.isIn) shouldBe Nil
    Seq(
      """./sbt "runnerJVM/testOnly *FlowTest -- spec:basic:hello.wv"""",
      "tool --token-file ~/.token",
      "tool --token \"$TOKEN\"",
      "API_KEY=$(cat ~/.key) make",
      "git log --author=alice",
      "git checkout 3bfc7edf51b0e95ae3f813e469033efaf5bd394d",
      "scripts/remote-test --full",
      "JAVA_TOOL_OPTIONS=-Xmx8g ./sbt server/test",
      "mkdir -p target && ls",
      "docker run -v $PWD:/work img make",
      "docker run -v \"$PWD\":/work -u 1000:1000 img make",
      "PWD=/tmp PYTHONPATH=$OLDPWD:/x make",
      "npm login\nmkdir -p out",
      "BYPASS=1 make",
      "bench/run.py --sf 10 --out /data/results/2026-12-23T00:00:00Z_SF10_run_number_12.json"
    ).filter(CommandSecrets.isIn) shouldBe Nil
  }

  test("should read a machines file strictly") {
    MachineConfig
      .parse("""{
        |  // two machines
        |  "machines": {
        |    "spark": {"cpus": 20, "memory": "110GB"},
        |    "box-2": {"cpus": 4, "memory": "16GB"}
        |  }
        |}""".stripMargin)
      .machines shouldBe
      Map(
        "spark" -> MachineCapacity(20, QueryManagerBytes("110GB")),
        "box-2" -> MachineCapacity(4, QueryManagerBytes("16GB"))
      )
    val c = MachineConfig.parse(
      """{"machines": {"a": {"cpus": 20, "memory": "1GB", "benchCores": "5-9,15-19"}, "b": {"cpus": 1, "memory": "1GB"}}}"""
    )
    (c.machines("a").benchCores, c.machines("b").benchCores) shouldBe (10, 0)
    Seq("a", "a-bench", "b-bench", "c").map(c.resolve) shouldBe
      Seq(Some(("a", false)), Some(("a", true)), None, None)
    c.anyMachine shouldBe Seq("a", "b")
    val named = MachineConfig.parse(
      """{"machines": {"a": {"cpus": 1, "memory": "1GB", "onlyNamed": true}, "b": {"cpus": 1, "memory": "1GB", "onlyNamed": false}}}"""
    )
    (named.names, named.anyMachine) shouldBe (Seq("a", "b"), Seq("b"))
    for text <- Seq(
        "",
        "{}",
        """{"machines": {}}""",
        """{"machines": {"a": {"cpus": 1}}}""",
        """{"machines": {"a": {"cpus": 0, "memory": "1GB"}}}""",
        """{"machines": {"a": {"cpus": 1, "memory": "1GB", "gpus": 1}}}""",
        """{"machines": {"local": {"cpus": 1, "memory": "1GB"}}}""",
        """{"machines": {"A b": {"cpus": 1, "memory": "1GB"}}}""",
        """{"machine": {}}""",
        """{"machines": {"a": {"cpus": 1, "memory": "1GB"}}, "logs": {"perTask": "1KB"}}""",
        """{"machines": {"a": {"cpus": 1, "memory": "1GB"}}, "leaseSeconds": 1}""",
        """{"machines": {"a": {"cpus": 4, "memory": "1GB", "onlyNamed": "yes"}}}""",
        """{"machines": {"a": {"cpus": 4, "memory": "1GB", "benchCores": 2}}}""",
        """{"machines": {"a": {"cpus": 4, "memory": "1GB", "benchCores": ""}}}""",
        """{"machines": {"a": {"cpus": 4, "memory": "1GB", "benchCores": "3-2"}}}""",
        """{"machines": {"a": {"cpus": 4, "memory": "1GB", "benchCores": "0-3"}}}""",
        """{"machines": {"a": {"cpus": 4, "memory": "1GB", "benchCores": "3"}, "a-bench": {"cpus": 1, "memory": "1GB"}}}"""
      )
    do
      (text, codeOf(MachineConfig.parse(text))) shouldBe (text, StatusCode.INVALID_ARGUMENT)
  }

  private def QueryManagerBytes(s: String): Long = wvlet
    .lang
    .server
    .QueryManagerConfig
    .parseBytes(s)

end MachineTasksTest
