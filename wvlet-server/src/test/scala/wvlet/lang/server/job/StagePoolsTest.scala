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
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.remote.RemoteAccess
import wvlet.lang.compiler.remote.RemoteAccessPolicy
import wvlet.lang.engine.catalog.lstore.LogDatabases
import wvlet.lang.runner.FlowRunRecord
import wvlet.lang.runner.FlowRunStore
import wvlet.lang.runner.FlowStageFile
import wvlet.lang.runner.FlowStageTask
import wvlet.lang.runner.ThreadManager
import wvlet.lang.runner.activity.ItemStores
import wvlet.lang.runner.activity.TaskQueue
import wvlet.lang.server.GrantProjectAuthorizer
import wvlet.lang.server.ProjectFlowRuns
import wvlet.lang.server.ProjectStore
import wvlet.lang.server.ProjectTestDeploy
import wvlet.lang.server.WorkFolderFlowRuns
import wvlet.lang.lstore.MemoryObjectStore
import wvlet.uni.test.UniTest
import wvlet.uni.util.ULID

import java.nio.file.Files
import java.time.Instant
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.AtomicInteger
import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*

/** Flow runs of a queue that targets a pool, whose queriers are threads of this test */
class StagePoolsTest extends UniTest:
  LogDatabases.setStore("s3://stage-pools", MemoryObjectStore())

  private val alice = Principal("alice", isAdmin = true)
  private val bob   = Principal("bob", org = Some("acme"))

  // None of them on the pool
  private val bobsGrants = Seq(
    Grant(Privilege.create, SecurableObject.org("acme"), Grantee.User("bob")),
    Grant(Privilege.run_job, SecurableObject.org("acme"), Grantee.User("bob"))
  )

  /** What becomes of the querier of a stage */
  private enum Fate:
    case Runs
    // It is killed once it told the server that it starts
    case Dies
    // It starts, and goes on when the test says so
    case Waits
    // It takes 6 seconds until it starts
    case StartsLate

  private object Env:
    // More than the stages that a run executes at once on the server
    val Queriers = 6

  /** A server, which can stop and start again. Queriers outlive it, as real ones do */
  private class Env(
      flow: String,
      target: String,
      lstore: Option[String],
      launcher: LauncherConfig,
      queueText: Option[String],
      maxStatementTime: Option[FiniteDuration]
  ):
    private val work    = Files.createTempDirectory("wvlet-stage-pools")
    private val root    = lstore.getOrElse(s"s3://stage-pools/${System.nanoTime()}")
    private val workEnv = WorkEnv(work.toString)
    private val config  = MachineConfig(
      Map("small" -> MachineCapacity(1, 1L << 30, queriers = Env.Queriers)),
      pools = Map("small" -> PoolConfig(launcher, 60))
    )

    private def queuesOf(text: String) = QueueConfig.parse(text).checkedPools(config)

    private var queues = queuesOf(
      queueText.getOrElse(s"""{"queues": {"default": {"target": "small"${target}}}}""")
    )

    private val profile = Profile(
      "test",
      Seq(ConnectorConfig("db", "wvlet", default = true, properties = Map("lstore" -> root)))
    )

    Files.writeString(work.resolve("flow.wv"), flow)

    // The fates of the queriers of each stage, in order. Later ones run
    val fates    = ConcurrentHashMap[String, List[Fate]]()
    val launched = ConcurrentLinkedQueue[String]()
    // The tasks of the stages, as their queriers got them
    val received = ConcurrentLinkedQueue[FlowStageTask]()
    val goOn     = java.util.concurrent.CountDownLatch(1)
    val most     = AtomicInteger()
    val running  = AtomicInteger()
    val runs     = FlowRunStore.forWorkEnv(workEnv)

    private val access = InMemoryAccessControl(AccessPolicy(grants = bobsGrants))

    @volatile
    var server = Server()

    private class Launcher extends QuerierLauncher:
      private val dead = ConcurrentHashMap[TaskAttempt, String]()

      override def showsCode: Boolean = false

      override def launch(launch: QuerierLaunch): Option[String] =
        Thread(() => serve(launch, dead)).start()
        None

      override def check(attempts: Seq[TaskAttempt]): Map[TaskAttempt, LaunchedQueriers] =
        attempts
          .map(a =>
            a ->
              Option(dead.get(a)).fold(LaunchedQueriers(1))(id =>
                LaunchedQueriers(0, Map(id -> "it was killed"))
              )
          )
          .toMap

      override def stop(attempt: TaskAttempt, hasReported: Boolean): Unit = ()

    private def stageOf(leased: LeasedTask): FlowStageTask =
      val json = leased.task.command.stripPrefix("wvlet flow stage '").stripSuffix("'")
      FlowStageFile.fromJson(json).read()

    private def fateOf(task: FlowStageTask): Fate = Option(fates.get(task.stage))
      .flatMap(_.headOption)
      .getOrElse(Fate.Runs)

    // As `runner.py` does
    private def serve(launch: QuerierLaunch, dead: ConcurrentHashMap[TaskAttempt, String]): Unit =
      val a       = launch.attempt
      val querier = LaunchedQuerier("small", a)
      server
        .tasks
        .fetch(querier, TaskFetchRequest("small", a))
        .task
        .tapEach { leased =>
          if fateOf(stageOf(leased)) == Fate.StartsLate then
            Thread.sleep(6000)
        }
        .filter(_ => server.tasks.started(querier, "small", a, Some(s"${launch.id}.1")))
        .foreach { leased =>
          val task = stageOf(leased)
          launched.add(task.stage)
          received.add(task)
          most.accumulateAndGet(running.incrementAndGet(), _ max _)
          val fate = fateOf(task)
          fates.computeIfPresent(task.stage, (_, f) => f.drop(1))
          if fate == Fate.Dies then
            running.decrementAndGet()
            dead.put(a, launch.id)
          else
            if fate == Fate.Waits then
              goOn.await()
            val (output, code) =
              try
                val folder = Files.createTempDirectory("wvlet-querier").toString
                (FlowStageTask.run(task, folder).toJson, 0)
              catch
                case e: Throwable =>
                  (FlowStageTask.errorLine(e), 1)
            running.decrementAndGet()
            report(a, output, code)
        }

    end serve

    private def report(a: TaskAttempt, output: String, code: Int): Unit =
      val part = TaskLogAppend("small", a, 0, output)
      if code == 0 then
        server.tasks.appendOutput(LaunchedQuerier("small", a), part)
      else
        server.tasks.appendLog(LaunchedQuerier("small", a), part)
      val size =
        if code == 0 then
          output.getBytes("UTF-8").length
        else
          0
      server
        .tasks
        .finished(
          LaunchedQuerier("small", a),
          TaskFinishRequest("small", a, TaskOutcome.EXITED, Some(code), outputBytes = size)
        )

    class Server:
      val store = JobStore.open(JobStoreConfig(work.resolve("jobs").toString))
      store.recover(Instant.now())
      val tasks = MachineTasks(
        store,
        config,
        access,
        AccessAudit.none,
        launchers = Map("small" -> Launcher())
      )

      tasks.start()
      private val queue   = TaskQueue(ItemStores.ofType(ItemStores.STORE_TYPE_SQLITE, workEnv))
      private val threads = ThreadManager()
      private val jobs    = FlowJobs(
        store,
        // Stages on queriers take no slot of the server
        JobAdmission(QueueLimits(Some(1), Some(100)), queues),
        access,
        threads,
        commands = tasks.commandsOf(_, outlivesRun = true),
        pools = MachineStagePools(tasks),
        maxStatementTime = maxStatementTime
      )

      val flows = WorkFolderFlowRuns(workEnv, profile, queue, jobs)

      private val authorizer = GrantProjectAuthorizer(access)
      val projects           = ProjectStore(work.resolve("projects").toString, authorizer)
      // Flows of the work folder run as an admin, those of a project as its deployer
      val projectRuns = ProjectFlowRuns(projects, authorizer, workEnv, profile, queue, access, jobs)

      jobs.recover(j => projectRuns.bodyOf(j.spec))

      def requestCancel(runId: String): Unit = jobs.requestCancel(runId)

      def stop(): Unit =
        projectRuns.close()
        jobs.close()
        threads.close()
        tasks.close()
        queue.close()
        queue.store.close()
        store.close()

    end Server

    def restart(newQueues: Option[String] = None): Unit =
      server.stop()
      newQueues.foreach(q => queues = queuesOf(q))
      server = Server()

    def close(): Unit =
      goOn.countDown()
      server.stop()
      runs.close()

    def start(): String = FlowJobs.runIdOf(server.flows.startRun("f", alice).spec)

    /** Starts the flow in a project of bob */
    def startOfBob(queue: Option[String] = None, by: Principal = bob): String =
      if server.projects.listProjects(alice).isEmpty then
        ProjectTestDeploy.deploy(
          server.projects,
          """{"name": "bobs"}""",
          Map("flow.wv" -> flow),
          principal = bob
        )
      FlowJobs.runIdOf(server.projectRuns.startRun("bobs", "f", by, queue)._2.spec)

    def record(runId: String): FlowRunRecord =
      runs.get(runId).orElse(server.projectRuns.store.get(runId)).get

    def await(what: String)(cond: => Boolean): Unit =
      val until = System.nanoTime() + 60000000000L
      while !cond do
        if System.nanoTime() > until then
          fail(s"waited too long for ${what}")
        Thread.sleep(20)

    def awaitRun(runId: String): FlowRunRecord =
      await("the end of the run")(server.store.latestJobOfRun(runId).exists(_.state.isFinished))
      record(runId)

    def tasksOf(runId: String): Seq[JobInfo] = record(runId)
      .stages
      .flatMap(_.request)
      .flatMap(r =>
        Iterator
          .from(0)
          .map(n => server.tasks.find(MachineStagePools.taskId(r, n)))
          .takeWhile(_.isDefined)
          .flatten
      )

    /** The task files that are left */
    def files: Seq[String] = LogDatabases.operatorStorage(s"${root}.stages").list("")

  end Env

  private def withEnv(
      flow: String,
      target: String = "",
      lstore: Option[String] = None,
      launcher: LauncherConfig = LocalLauncherConfig(Seq("x"), "x", "x"),
      queues: Option[String] = None,
      maxStatementTime: Option[FiniteDuration] = None
  )(body: Env => Unit): Unit =
    // Servers of other tests leave theirs
    val policy = RemoteAccess.policy
    RemoteAccess.setProcessPolicy(RemoteAccessPolicy.allowPrefixes(Seq("s3://stage-pools/")))
    try
      val e = Env(flow, target, lstore, launcher, queues, maxStatementTime)
      try body(e)
      finally e.close()
    finally
      RemoteAccess.setProcessPolicy(policy)

  private def states(r: FlowRunRecord): Seq[String] = r.stages.map(s => s"${s.name} ${s.state}")

  private val one = "flow f = {\n  stage a = from [[1], [2]] as t(id)\n}"

  test("should run independent stages at the same time, and again after their querier was lost") {
    val stages = (1 to 8).map(i => s"  stage s${i} = from [[${i}]] as t(id)")
    val all    = (2 to 8).map(i => s"  | concat { from s${i} }").mkString("\n")
    withEnv(s"flow f = {\n${stages.mkString("\n")}\n  stage total = from s1\n${all}\n}") { e =>
      (1 to 8).foreach(i => e.fates.put(s"s${i}", List(Fate.Waits)))
      e.fates.put("s3", List(Fate.Dies, Fate.Waits))
      val id = e.start()
      e.await("as many queriers as the pool may have")(e.running.get == Env.Queriers)
      e.goOn.countDown()
      val r = e.awaitRun(id)
      r.stages.flatMap(_.error) shouldBe Nil
      r.state shouldBe FlowRunRecord.STATE_SUCCESS
      r.stages.find(_.name == "total").get.rows shouldBe Some(8L)
      r.stages.map(_.attempts).distinct shouldBe Seq(1)
      r.stages.forall(_.version.isDefined) shouldBe true
      e.launched.asScala.toSeq.count(_ == "s3") shouldBe 2
      e.launched.size shouldBe 10
      e.most.get shouldBe Env.Queriers
      e.tasksOf(id).map(_.spec.task.get.timeLimitSeconds).distinct shouldBe Seq(7 * 86400L)
      e.tasksOf(r.runId).map(_.ownerUser).distinct shouldBe Seq("alice")
      e.server.store.latestJobOfRun(r.runId).get.target shouldBe "small"
      e.files shouldBe Nil
    }
  }

  test("should ask for no longer time limit than the pool allows") {
    withEnv(one, launcher = LambdaLauncherConfig("us-east-1", "f", 900, "https://x")) { e =>
      val r = e.awaitRun(e.start())
      r.stages.flatMap(_.error) shouldBe Nil
      e.tasksOf(r.runId).map(_.spec.task.get.timeLimitSeconds) shouldBe Seq(840L)
    }
  }

  test("should fail with the reason that the querier gave") {
    withEnv(
      "flow f = {\n  stage a = from [['x']] as t(v) | add v.to_int as n\n  stage b = from no_such_table\n}"
    ) { e =>
      val r = e.awaitRun(e.start())
      r.stages(1).state shouldBe "failed"
      r.stages(1).error.get shouldContain "on pool small"
      r.stages(1).error.get shouldContain "no_such_table"
    }
  }

  test("should wait for the task of the run before after a restart of the server") {
    withEnv(one) { e =>
      e.fates.put("a", List(Fate.Waits))
      val id = e.start()
      e.await("the querier")(e.launched.size == 1)
      e.restart()
      // The lease of the stopped run ends
      val stopped = e.runs.get(id).get.owner
      e.runs.refreshLease(id, stopped, System.currentTimeMillis() - 1)
      e.server.flows.resumeRun(e.runs.get(id).get, alice)
      e.await("the resumed run to take over")(e.runs.get(id).exists(_.owner != stopped))
      // Its stage finds the task, which the record doesn't show
      Thread.sleep(300)
      e.goOn.countDown()
      val r = e.awaitRun(id)
      states(r) shouldBe Seq("a success")
      r.stages.head.rows shouldBe Some(2L)
      e.tasksOf(id).map(j => (j.state, j.error)) shouldBe Seq((JobState.FINISHED, None))
      e.launched.size shouldBe 1
      e.files shouldBe Nil
    }
  }

  test("should stop the task of a stage that is canceled or out of time") {
    withEnv(one) { e =>
      e.fates.put("a", List(Fate.Waits))
      val id = e.start()
      e.await("the querier")(e.launched.size == 1)
      e.server.requestCancel(id)
      e.awaitRun(id).state shouldBe FlowRunRecord.STATE_CANCELLED
      e.await("the cancel")(e.tasksOf(id).forall(_.cancelRequestedAt.isDefined))
    }
    withEnv("flow f = {\n  stage a with { timeout: 1s } = from [[1]] as t(id)\n}") { e =>
      e.fates.put("a", List(Fate.Waits))
      val id = e.start()
      e.awaitRun(id).stages.head.error.get shouldContain "timed out"
      e.await("the cancel")(e.tasksOf(id).forall(_.cancelRequestedAt.isDefined))
    }
  }

  test("should stop the task of a stage whose statement runs too long, without its wait to start") {
    withEnv(one, maxStatementTime = Some(1.second)) { e =>
      e.fates.put("a", List(Fate.Waits))
      val id = e.start()
      e.awaitRun(id).stages.head.error.get shouldContain "longer than the limit of 1 second"
      e.await("the cancel")(e.tasksOf(id).forall(_.cancelRequestedAt.isDefined))
    }
    withEnv(one, maxStatementTime = Some(5.seconds)) { e =>
      e.fates.put("a", List(Fate.StartsLate))
      states(e.awaitRun(e.start())) shouldBe Seq("a success")
    }
  }

  test("should stop the task that a stopped server left when its run is canceled") {
    withEnv(one) { e =>
      e.fates.put("a", List(Fate.Waits))
      val id = e.start()
      e.await("the querier")(e.launched.size == 1)
      e.restart()
      e.tasksOf(id).map(_.cancelRequestedAt.isDefined) shouldBe Seq(false)
      e.server.flows.stopCommands(e.runs.get(id).get, alice)
      e.tasksOf(id).map(_.cancelRequestedAt.isDefined) shouldBe Seq(true)
      e.files shouldBe Nil
    }
  }

  test("should delete the file of a stage that waited when the server stopped") {
    val stages = (1 to 7).map(i => s"  stage s${i} = from [[${i}]] as t(id)")
    withEnv(s"flow f = {\n${stages.mkString("\n")}\n}") { e =>
      (1 to 7).foreach(i => e.fates.put(s"s${i}", List(Fate.Waits)))
      val id = e.start()
      e.await("the queriers")(e.running.get == Env.Queriers)
      e.await("the stage that waits")(e.files.size == 7)
      e.restart()
      e.server.flows.stopCommands(e.record(id), alice)
      e.files shouldBe Nil
    }
  }

  test("should run stages on the server only if the queue allows it") {
    val local = Some(Files.createTempDirectory("lstore").toString)
    withEnv(one, lstore = local) { e =>
      val job = e.server.flows.startRun("f", alice)
      e.await("the end of the run")(e.server.store.get(job.jobId).exists(_.state.isFinished))
      e.server.store.get(job.jobId).get.error.get shouldContain "Stage a can't run on pool small"
      e.server.store.get(job.jobId).get.error.get shouldContain "set its lstore property"
    }
    withEnv(one, """, "serverFallback": true""", local) { e =>
      states(e.awaitRun(e.start())) shouldBe Seq("a success")
      e.launched.size shouldBe 0
    }
  }

  private def denied(body: => Any): Unit =
    val e = intercept[WvletLangException](body)
    e.statusCode shouldBe StatusCode.PERMISSION_DENIED
    e.getMessage shouldContain "run_task"

  test("should run the stages of users without run_task, but no command of theirs") {
    withEnv(one) { e =>
      val r = e.awaitRun(e.startOfBob())
      (states(r), r.stages.flatMap(_.error)) shouldBe (Seq("a success"), Nil)
      val stage = e.tasksOf(r.runId).head
      (stage.ownerUser, stage.state) shouldBe ("bob", JobState.FINISHED)
      denied(e.server.tasks.readLog(stage, bob, TaskLogRequest(stage.jobId)))

      def submit(t: TaskSpec) = e.server.tasks.submit(t, bob, ULID.newULID)
      denied(submit(TaskSpec("echo hi", machine = Some("small"))))
      // The text of a command isn't a permission
      denied(submit(stage.spec.task.get))
      denied(e.server.tasks.submit(stage.spec.task.get, bob, ULID.fromString(stage.jobId)))
      e.launched.size shouldBe 1
    }
  }

  test("should not let sh stages use the permission of the queue") {
    withEnv("flow f = {\n  stage a with { machine: 'small' } = sh\"echo hi\"\n}") { e =>
      val r = e.awaitRun(e.startOfBob())
      states(r) shouldBe Seq("a failed")
      r.stages.flatMap(_.error).mkString shouldContain "run_task"
      e.launched.size shouldBe 0
    }
  }

  test("should not let users reach a pool that none of their queues targets") {
    val queues = """{
      "queues": {"etl": {"target": "small"}},
      "selectors": [{"user": "alice", "queue": "etl"}]
    }"""
    withEnv(one, queues = Some(queues)) { e =>
      states(e.awaitRun(e.startOfBob())) shouldBe Seq("a success")
      e.launched.size shouldBe 0
      intercept[WvletLangException](e.startOfBob(queue = Some("etl"))).statusCode shouldBe
        StatusCode.PERMISSION_DENIED
      e.awaitRun(e.start())
      e.launched.size shouldBe 1
    }
  }

  test("should not let another user's queue take a project's stages to the pool") {
    val queues = """{
      "queues": {"etl": {"target": "small"}},
      "selectors": [{"user": "alice", "queue": "etl"}]
    }"""
    withEnv(one, queues = Some(queues)) { e =>
      val id = e.startOfBob(by = alice)
      val r  = e.awaitRun(id)
      e.server.store.latestJobOfRun(id).get.queue shouldBe "etl"
      states(r) shouldBe Seq("a failed")
      r.stages.flatMap(_.error).mkString shouldContain "run_task"
      e.launched.size shouldBe 0
    }
  }

  test("should check the queue again when a run that waited starts after a restart") {
    def queues(user: String) =
      s"""{
      "queues": {"etl": {"target": "small", "maxRunning": 1}},
      "selectors": [{"user": "${user}", "queue": "etl"}]
    }"""
    withEnv(one, queues = Some(queues("bob"))) { e =>
      e.fates.put("a", List(Fate.Waits))
      e.startOfBob()
      e.await("the first run")(e.launched.size == 1)
      val id = e.startOfBob()
      e.server.store.latestJobOfRun(id).get.state shouldBe JobState.QUEUED
      e.restart(Some(queues("carol")))
      val r = e.awaitRun(id)
      e.server.store.latestJobOfRun(id).get.queue shouldBe "etl"
      r.stages.flatMap(_.error).mkString shouldContain "run_task"
      e.launched.size shouldBe 1
    }
  }

  test("should start a stage again that waited when the server stopped") {
    val stages = (1 to 8).map(i => s"  stage s${i} = from [[${i}]] as t(id)")
    withEnv(s"flow f = {\n${stages.mkString("\n")}\n}") { e =>
      (1 to 8).foreach(i => e.fates.put(s"s${i}", List(Fate.Waits)))
      val id = e.startOfBob()
      e.await("the queriers")(e.running.get == Env.Queriers)
      def waiting = e
        .server
        .store
        .active()
        .filter(j => j.kind == JobKind.TASK && j.state == JobState.QUEUED)
      e.await("the stages that wait")(waiting.size == 2)
      val left = waiting.map(_.jobId)
      e.restart()
      left.map(e.server.tasks.find(_).get.state).distinct shouldBe Seq(JobState.CANCELED)
      val store = e.server.projectRuns.store
      store.refreshLease(id, e.record(id).owner, System.currentTimeMillis() - 1)
      val job = e.server.projectRuns.resumeRun(e.record(id), bob)._2
      // Their queriers start when others end, so these wait for the ones left
      e.await("the stages again")(waiting.size == 2)
      e.goOn.countDown()
      e.await("the resumed run")(e.server.store.get(job.jobId).exists(_.state.isFinished))
      val r = e.record(id)
      (r.state, r.stages.flatMap(_.error)) shouldBe (FlowRunRecord.STATE_SUCCESS, Nil)
      e.launched.size shouldBe 8
      e.files shouldBe Nil
    }
  }

end StagePoolsTest
