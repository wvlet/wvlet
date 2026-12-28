package wvlet.lang.runner

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.embedded.WvletEmbed
import wvlet.lang.engine.catalog.lstore.LogWarehouse
import wvlet.lang.runner.engine.WvletEngineSession
import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.nio.file.Path
import java.util.concurrent.CountDownLatch
import java.util.concurrent.atomic.AtomicReference

/** A cancel request during a build, on the flow executor and on [[ModelBuilder]] */
class CancelledBuildTest extends UniTest:

  private val fast = "model fast with { materialized: 'table' } = { from [[1], [2]] as t(id) }\n"

  /** A model that joins `rows` x `rows` pairs. The timeout only ends a test whose cancel fails */
  private def slow(rows: Int): String =
    s"""model slow with { materialized: 'table', timeout: 60s } = {
       |  from range(0, ${rows}) as a(x)
       |  join range(0, ${rows}) as b(y) on (x * y) % 7 = 3 and x + y > 5
       |  join fast on (x + y) % 2 = id % 2
       |  agg _.count as n
       |}
       |""".stripMargin

  private val reader = "model after with { materialized: 'table' } = { from slow }\n"

  private class Project(models: String):
    val dir: Path        = Files.createTempDirectory("wv-cancelled-build")
    val workEnv: WorkEnv = WorkEnv(dir.toString)
    val profile: Profile = Profile(
      "local",
      connectors = Seq(
        ConnectorConfig(
          "wvlet",
          `type` = "wvlet",
          properties = Map("lstore" -> dir.resolve("db").toString)
        )
      )
    )

    Files.writeString(dir.resolve("models.wv"), models)
    val plan: ModelBuildPlan = ModelBuildPlan.planOn(profile, dir.toString, workEnv, Nil)

    def rowCount(table: String): Option[Long] = WvletEngineSession(
      profile.defaultEngine,
      dir.toString
    ).rowCount(table)

    def checkCancelled(result: FlowExecutionResult, record: FlowRunRecord, states: String*): Unit =
      result.stageResults.map(_.state.stateName) shouldBe states.toList
      result
        .getAllErrors
        .map { case e: WvletLangException =>
          e.statusCode
        }
        .distinct shouldBe List(StatusCode.QUERY_CANCELLED)
      record.state shouldBe FlowRunRecord.STATE_CANCELLED
      plan.selected.flatMap(m => rowCount(m.targetName)) shouldBe Nil
      val report = ModelBuildReport(plan, result, profile, elapsedMillis = 10).toText
      report shouldContain "cancelled: slow"
      report shouldContain s"Build cancelled: 1 of ${states.size} models built"
      report shouldContain "Nothing was published"

  end Project

  /** Requests the cancel right when the store learns that `model` was built */
  private class CancelAfter(model: String)
      extends FlowRunRegistry(Files.createTempDirectory("runs")):
    override def save(record: FlowRunRecord): Boolean =
      if !record.isTerminal && record.stages.exists(s => s.name == model && s.state == "success")
      then
        requestCancel(record.runId)
      super.save(record)

  test("publish nothing when a build on the flow executor is cancelled during a model") {
    val p      = Project(fast + slow(200000) + reader)
    val store  = CancelAfter("fast")
    val result = ModelBuildLauncher.execute(p.plan, p.profile, p.workEnv, store)
    p.checkCancelled(result, store.get(result.runId).get, "success", "cancelled", "cancelled")
  }

  test("publish nothing when the cancel comes as the last model ends") {
    val p      = Project(fast + slow(10))
    val store  = CancelAfter("slow")
    val result = ModelBuildLauncher.execute(p.plan, p.profile, p.workEnv, store)
    p.checkCancelled(result, store.get(result.runId).get, "success", "cancelled")
    store.cancelRequested(result.runId) shouldBe false
  }

  test("record a build as failed when its models can't be published") {
    val p = Project(fast)
    // Another process creates the table once every model was built, before the build commits
    val store =
      new FlowRunRegistry(Files.createTempDirectory("runs")):
        private var isTaken                               = false
        override def save(record: FlowRunRecord): Boolean =
          if !isTaken && record.stages.forall(_.state == "success") then
            isTaken = true
            val e = WvletEmbed.open(p.dir.toString, p.profile)
            try e.query("from [[9]] as t(id)\nsave to fast")
            finally e.close()
          super.save(record)
    intercept[WvletLangException] {
      ModelBuildLauncher.execute(p.plan, p.profile, p.workEnv, store)
    }
    store.list().map(_.state) shouldBe List(FlowRunRecord.STATE_FAILED)
    p.rowCount("fast") shouldBe Some(1L)
  }

  test("publish nothing when the run is deleted before the build commits") {
    val p     = Project(fast)
    val store =
      new FlowRunRegistry(Files.createTempDirectory("runs")):
        override def save(record: FlowRunRecord): Boolean =
          val isSaved = super.save(record)
          // A cleanup that takes the run for a dead one, as after its process stood still
          if record.stages.forall(_.state == "success") then
            delete(record.runId)
          isSaved
    intercept[WvletLangException] {
      ModelBuildLauncher.execute(p.plan, p.profile, p.workEnv, store)
    }
    p.rowCount("fast") shouldBe None
  }

  test("report a published build as built when its run can't be recorded") {
    val p     = Project(fast)
    val store =
      new FlowRunRegistry(Files.createTempDirectory("runs")):
        override def save(record: FlowRunRecord): Boolean =
          if record.isTerminal then
            throw java.io.IOException("No space left on device")
          super.save(record)
    ModelBuildLauncher.execute(p.plan, p.profile, p.workEnv, store).isSuccess shouldBe true
    p.rowCount("fast") shouldBe Some(2L)
  }

  /** Build one model at a time, and request the cancel while `slow` runs */
  private def cancelBuilder(p: Project): (FlowExecutionResult, FlowRunRecord) =
    val runs      = FlowRunRegistry.forWorkEnv(p.workEnv)
    val canceller = Thread { () =>
      def running = runs.list().find(_.stages.exists(s => s.name == "slow" && s.state == "running"))
      val deadline = System.currentTimeMillis() + 60000
      while running.isEmpty && System.currentTimeMillis() < deadline do
        Thread.sleep(2)
      running.foreach(r => runs.requestCancel(r.runId))
    }
    canceller.setDaemon(true)
    canceller.start()
    val builder = ModelBuilder(p.profile, p.workEnv, recordsRun = true)
    val result  =
      try builder.build(p.plan)
      finally builder.close()
    (result, runs.get(result.runId).get)

  test("publish nothing when a build of one model at a time is cancelled during a model") {
    val p                = Project(fast + slow(6000) + reader)
    val (result, record) = cancelBuilder(p)
    p.checkCancelled(result, record, "success", "cancelled", "skipped")
  }

  test("publish nothing when a build of one model at a time is cancelled during its last model") {
    val p                = Project(fast + slow(6000))
    val (result, record) = cancelBuilder(p)
    p.checkCancelled(result, record, "success", "cancelled")
  }

  test("publish a build that nobody cancels") {
    val p      = Project(fast + slow(10) + reader)
    val store  = FlowRunRegistry(Files.createTempDirectory("runs"))
    val result = ModelBuildLauncher.execute(p.plan, p.profile, p.workEnv, store)
    result.hasError shouldBe false
    p.plan.selected.map(m => p.rowCount(m.targetName)) shouldBe List(Some(2L), Some(1L), Some(1L))
  }

  /**
    * Holds the first attempt of a model before its write until the build has ended. It swallows the
    * interrupt that stops the attempt, as if that came after the write's last check for one
    */
  private class HeldAttempt:
    val started         = CountDownLatch(1)
    private val release = CountDownLatch(1)
    private val worker  = AtomicReference[Thread]()

    val typeStage: StageTyping =
      (_, _) =>
        if worker.compareAndSet(null, Thread.currentThread()) then
          started.countDown()
          var held = true
          while held do
            try
              release.await()
              held = false
            catch
              case _: InterruptedException =>
        None

    /** Lets the attempt go on, and waits until its worker ended */
    def finish(): Unit =
      release.countDown()
      Option(worker.get()).foreach { w =>
        w.join(60000)
        w.isAlive shouldBe false
      }

  end HeldAttempt

  private def held(config: String): String =
    s"model held with { materialized: 'table'${config} } = { from [[1], [2]] as t(id) }\n"

  private def runHeld(p: Project, store: FlowRunStore, attempt: HeldAttempt): FlowExecutionResult =
    FlowRunLauncher
      .runFlowDef(
        p.plan.flow,
        p.plan.unit,
        p.plan.compileResult,
        p.profile,
        p.workEnv,
        store,
        oneTransaction = true,
        incremental = p.plan.incrementalBuild(fullRefresh = false),
        typeStage = attempt.typeStage
      )
      ._1

  private def versionOf(p: Project): Long = LogWarehouse.open(p.dir.resolve("db").toString).head

  test("publish nothing from a worker that outlives a cancelled build") {
    val p         = Project(held(""))
    val store     = FlowRunRegistry(Files.createTempDirectory("runs"))
    val attempt   = HeldAttempt()
    val canceller = Thread { () =>
      attempt.started.await()
      store.list().foreach(r => store.requestCancel(r.runId))
    }
    canceller.setDaemon(true)
    canceller.start()
    val result =
      try runHeld(p, store, attempt)
      finally attempt.finish()
    result.stageResults.map(_.state.stateName) shouldBe List("cancelled")
    p.rowCount("held") shouldBe None
  }

  test("publish nothing from a worker that outlives a timed-out build") {
    val p       = Project(held(", timeout: 1s"))
    val store   = FlowRunRegistry(Files.createTempDirectory("runs"))
    val attempt = HeldAttempt()
    val result  =
      try runHeld(p, store, attempt)
      finally attempt.finish()
    result.stageResults.map(_.state.stateName) shouldBe List("failed")
    p.rowCount("held") shouldBe None
  }

  test("commit nothing from a timed-out attempt after its retry was published") {
    val p       = Project(held(", timeout: 5s, retries: 1"))
    val store   = FlowRunRegistry(Files.createTempDirectory("runs"))
    val attempt = HeldAttempt()
    var version = -1L
    try
      runHeld(p, store, attempt).hasError shouldBe false
      version = versionOf(p)
    finally
      attempt.finish()
    versionOf(p) shouldBe version
    p.rowCount("held") shouldBe Some(2L)
  }

end CancelledBuildTest
