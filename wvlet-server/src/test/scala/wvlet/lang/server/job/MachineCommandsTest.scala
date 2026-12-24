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
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.runner.FlowRunRecord
import wvlet.lang.runner.FlowRunStore
import wvlet.lang.runner.ThreadManager
import wvlet.lang.runner.activity.CommandOrigin
import wvlet.lang.runner.activity.ItemStores
import wvlet.lang.runner.activity.TaskQueue
import wvlet.lang.server.WorkFolderFlowRuns
import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.time.Instant

/** Flow runs whose `sh"..."` stages run on the machines of a server */
class MachineCommandsTest extends UniTest:
  private val alice  = Principal("alice", isAdmin = true)
  private val runner = Principal("runner", isAdmin = true)

  /** A server, which can stop and start again, with a machine that this test plays */
  private class Env(flow: String):
    private val work = Files.createTempDirectory("wvlet-machine-commands")
    Files.writeString(work.resolve("flow.wv"), flow)
    private val workEnv = WorkEnv(work.toString)
    private val config  = MachineConfig(
      Map("m1" -> MachineCapacity(8, 1L << 34), "m2" -> MachineCapacity(8, 1L << 34))
    )

    val access = InMemoryAccessControl(AccessPolicy())
    val runs   = FlowRunStore.forWorkEnv(workEnv)

    class Server:
      val store = JobStore.open(JobStoreConfig(work.resolve("jobs").toString))
      store.recover(Instant.now())
      val tasks = MachineTasks(store, config, access, AccessAudit.none)
      tasks.start()
      private val queue   = TaskQueue(ItemStores.ofType(ItemStores.STORE_TYPE_SQLITE, workEnv))
      private val threads = ThreadManager()
      private val jobs    = FlowJobs(
        store,
        JobAdmission(QueueLimits(Some(4), Some(100)), QueueConfig.default),
        access,
        threads,
        commands = tasks.commandsOf(_, outlivesRun = true)
      )

      val flows = WorkFolderFlowRuns(workEnv, Profile.defaultDuckDBProfile, queue, jobs)

      def stop(): Unit =
        jobs.close()
        threads.close()
        tasks.close()
        queue.close()
        queue.store.close()
        store.close()

    var server = Server()

    def restart(): Unit =
      server.stop()
      server = Server()

    def close(): Unit =
      server.stop()
      runs.close()

    def start(): String = FlowJobs.runIdOf(server.flows.startRun("f", alice).spec)

    /** The next command of m1, which starts there */
    def next(): LeasedTask =
      val leased = Iterator
        .continually(server.tasks.lease(runner, TaskLeaseRequest("m1", "r1", 1000)).task)
        .take(20)
        .flatten
        .nextOption()
        .getOrElse(fail("no command came"))
      server.tasks.started(runner, "m1", leased.attempt) shouldBe true
      leased

    def end(l: LeasedTask, code: Int): Unit =
      server
        .tasks
        .finished(
          runner,
          TaskFinishRequest("m1", l.attempt, TaskOutcome.EXITED, Some(code))
        ) shouldBe true

    def await(what: String)(cond: => Boolean): Unit =
      val until = System.nanoTime() + 30000000000L
      while !cond do
        if System.nanoTime() > until then
          fail(s"waited too long for ${what}")
        Thread.sleep(20)

    def awaitRun(runId: String): FlowRunRecord =
      await("the end of the run")(server.store.latestJobOfRun(runId).exists(_.state.isFinished))
      runs.get(runId).get

  end Env

  private def withEnv(flow: String)(body: Env => Unit): Unit =
    val e = Env(flow)
    try body(e)
    finally e.close()

  private def lastLine(l: LeasedTask): String = l.task.command.linesIterator.toList.last

  test("run commands as tasks of the user who started the flow") {
    withEnv("""flow f = {
        |  stage a with { machine: 'm1', cpus: 2, memory: '2GB', timeout: 90s, folder: '~/x' } = sh"make"
        |  stage b = sh"check" depends on a
        |}""".stripMargin) { e =>
      val runId = e.start()
      val a     = e.next()
      a.task.copy(command = lastLine(a)) shouldBe
        TaskSpec("make", Some("~/x"), Some("m1"), 2, 2L << 30, 90)
          .withName("f.a")
          .withLabels(Map("flow" -> "f", "stage" -> "a"))
      e.server.store.get(a.attempt.jobId).map(_.ownerUser) shouldBe Some("alice")
      e.end(a, 0)
      // Any machine, and this one has a runner
      val b = e.next()
      b.task.copy(command = lastLine(b), name = None, labels = Map.empty) shouldBe TaskSpec("check")
      e.end(b, 4)
      val record = e.awaitRun(runId)
      record.stages.map(_.state) shouldBe List("success", "failed")
      record.stages(1).error.get shouldContain "ended with exit code 4"
    }
  }

  test("find the commands again after a restart of the server") {
    withEnv("""flow f = {
        |  stage a with { concurrency: 2 } =
        |    from [['a'], ['b'], ['c']] as t(k) | for each _.k sh"run ${_.k}"
        |}""".stripMargin) { e =>
      val runId = e.start()
      val first = List(e.next(), e.next())
      e.restart()
      first.map(l => e.server.store.get(l.attempt.jobId).map(_.state)).distinct shouldBe
        List(Some(JobState.RUNNING))
      e.server.store.latestJobOfRun(runId).map(_.state) shouldBe Some(JobState.LOST)
      // One ends while no run waits for it
      e.end(first(0), 0)
      // The lease of the stopped run ends
      e.runs.refreshLease(runId, e.runs.get(runId).get.owner, System.currentTimeMillis() - 1)
      e.server.flows.resumeRun(e.runs.get(runId).get, alice)
      val third = e.next()
      first.map(_.attempt.jobId).contains(third.attempt.jobId) shouldBe false
      e.end(first(1), 0)
      e.end(third, 0)
      e.awaitRun(runId).state shouldBe FlowRunRecord.STATE_SUCCESS
      e.server.store.active().size shouldBe 0
    }
  }

  test("stop the commands of a canceled run") {
    withEnv("""flow f = {
        |  stage a with { machine: 'm1' } =
        |    from [[1], [2]] as t(k) | for each _.k sh"run ${_.k}"
        |}""".stripMargin) { e =>
      val runId = e.start()
      val a     = e.next()
      val b     = e.next()
      e.runs.requestCancel(runId)
      def beat = e
        .server
        .tasks
        .heartbeat(runner, TaskHeartbeatRequest("m1", Seq(a.attempt, b.attempt)))
      e.await("the cancellation")(beat.cancel.size == 2)
      for l <- Seq(a, b) do
        e.server
          .tasks
          .finished(runner, TaskFinishRequest("m1", l.attempt, TaskOutcome.CANCELED)) shouldBe true
      e.awaitRun(runId).state shouldBe FlowRunRecord.STATE_CANCELLED
    }
  }

  test("stop the commands of a run that a stopped server left") {
    withEnv("""flow f = { stage a with { machine: 'm1' } = sh"make" }""") { e =>
      val runId = e.start()
      val a     = e.next()
      e.restart()
      e.server.flows.stopCommands(e.runs.get(runId).get, alice)
      e.server
        .tasks
        .heartbeat(runner, TaskHeartbeatRequest("m1", Seq(a.attempt)))
        .cancel
        .size shouldBe 1
    }
  }

  test("give what commands write to $WVLET_OUTPUT to the next stage") {
    withEnv("""flow f = {
        |  stage a with { machine: 'm1' } =
        |    from [['x'], ['y']] as t(k) | for each _.k sh"bench ${_.k} > $WVLET_OUTPUT"
        |  stage b = from a | where output like '%"q": 1%' | test _.size should be 1
        |}""".stripMargin) { e =>
      val runId              = e.start()
      val Seq(x, y)          = Seq(e.next(), e.next()): @unchecked
      def send(text: String) = e
        .server
        .tasks
        .appendOutput(runner, TaskLogAppend("m1", x.attempt, 0, text))
      val text = """{"q": 1, "note": "it's"}"""
      send(text) shouldBe TaskLogAppended(true, text.length)
      e.server
        .tasks
        .finished(
          runner,
          TaskFinishRequest("m1", x.attempt, TaskOutcome.EXITED, Some(0), outputBytes = text.length)
        ) shouldBe true
      send(text).accepted shouldBe false
      e.end(y, 0)
      val record = e.awaitRun(runId)
      record.stages.map(s => (s.name, s.state, s.error)) shouldBe
        List(("a", "success", None), ("b", "success", None))
    }
  }

  test("fail a command whose output the server doesn't have") {
    withEnv("""flow f = { stage a with { machine: 'm1' } = sh"make" }""") { e =>
      val runId = e.start()
      val a     = e.next()
      e.server
        .tasks
        .finished(
          runner,
          TaskFinishRequest("m1", a.attempt, TaskOutcome.EXITED, Some(0), outputBytes = 5)
        ) shouldBe true
      e.awaitRun(runId).stages.head.error.get shouldContain "could not keep"
    }
  }

  test("refuse a secret in a value") {
    withEnv(
      """flow f = { stage a = from [['hunter22']] as t(p) | for each _.p sh"login --password ${_.p}" }"""
    ) { e =>
      val error = e.awaitRun(e.start()).stages.head.error.get
      error shouldContain "seems to hold a secret"
    }
  }

  test("show a command as its author wrote it") {
    withEnv("""flow f = {
        |  stage a = from [["it's"]] as t(k) | for each _.k sh"echo ${_.k} x-${_.k}; ls"
        |}""".stripMargin) { e =>
      e.start()
      val a = e.next()
      a.task.command shouldContain "__wv_1="
      a.task.shownCommand shouldBe """echo it's x-it's; ls"""
      a.task.name shouldBe Some("f.a: it's")
      e.end(a, 0)
    }
    TaskSpec("set -eo pipefail\nmake").shownCommand shouldBe "make"
    TaskSpec("set -e\n__wv_1='a'\nmake").shownCommand shouldBe "set -e\n__wv_1='a'\nmake"
  }

  test("name commands after their stage and item, whatever the item holds") {
    def names(item: String) = MachineCommands.namesOf(CommandOrigin("nightly", "shard", Some(item)))
    names("langJVM/test") shouldBe (
      Some("nightly.shard: langJVM/test"),
      Map("flow" -> "nightly", "stage" -> "shard", "item" -> "langJVM/test")
    )
    MachineCommands.namesOf(CommandOrigin("nightly", "full"))._1 shouldBe Some("nightly.full")
    for item <- Seq(
        "a\nb\u202ec",
        "x" * 1000,
        " ",
        "password=hunter2",
        "\ud83d\ude00" * 150,
        "\u3000",
        s"${"word " * 9}  IncrementalAggregate2MergeConformanceTest.scala"
      )
    do
      val (name, labels) = names(item)
      TaskLabels.problem(name, labels) shouldBe None
      CommandSecrets.isInLabels(name, labels) shouldBe false
      name.get.startsWith("nightly.shard") shouldBe true
    names("password=hunter2")._2.contains("item") shouldBe false
  }

  test("find the machines of the commands in a file") {
    def machines(source: String) = MachineCommands.machinesOf(source)
    machines("from [[1]] as t(a)") shouldBe Set.empty
    machines("""flow f = {
        |  stage a with { machine: 'm1' } = sh"x"
        |  stage b = from a | for each _.item_key sh"y"
        |  stage c with { machine: 'm2' } = from a
        |}""".stripMargin) shouldBe Set(Some("m1"), None)
    machines("""flow f = { stage a = sh"x" } }""") shouldBe Set(None)
  }

  test("let only those deploy commands who may run them") {
    withEnv("flow f = { stage a = from [[1]] as t(a) }") { e =>
      val bob                                                   = Principal("bob")
      def deploy(p: Principal, machines: Option[String]*): Unit = e
        .server
        .tasks
        .requireDeploy(p, machines.toSet)
      def refused(machines: Option[String]*): Unit =
        intercept[WvletLangException](deploy(bob, machines*)).statusCode shouldBe
          StatusCode.PERMISSION_DENIED
      deploy(bob)
      refused(Some("m1"))
      e.access.grant(Grant(Privilege.run_task, SecurableObject.machine("m1"), Grantee.User("bob")))
      deploy(bob, Some("m1"))
      refused(None)
      refused(Some("m1"), Some("m2"))
      refused(Some("unknown"))
      e.access.grant(Grant(Privilege.run_task, SecurableObject.machine("m2"), Grantee.User("bob")))
      deploy(bob, None)
      deploy(alice, Some("unknown"))
    }
  }

end MachineCommandsTest
