package wvlet.lang.runner

import wvlet.lang.api.Span
import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.api.v1.flow.StageState
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.Context
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.Symbol
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.engine.catalog.MemTable
import wvlet.lang.engine.vector.Schema
import wvlet.lang.model.expr.DoubleQuotedIdentifier
import wvlet.lang.model.plan.FlowDef
import wvlet.lang.model.plan.StageDef
import wvlet.lang.model.plan.TableRef
import wvlet.lang.runner.activity.ActivityExecutor
import wvlet.lang.runner.activity.ActivityRequest
import wvlet.lang.runner.activity.ActivityResult
import wvlet.lang.runner.activity.CancelAck
import wvlet.lang.runner.connector.ConnectorProvider
import wvlet.lang.runner.engine.WvletEngineConnector
import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.util.concurrent.CountDownLatch
import java.util.concurrent.ScheduledThreadPoolExecutor
import scala.collection.mutable.ListBuffer
import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*

/**
  * Flows and `wvlet build` on the in-process wvlet engine: stages run as Wvlet plans, with no SQL
  * connector
  */
class EngineFlowExecutorTest extends UniTest:
  private val workEnv  = WorkEnv(".")
  private val provider = ConnectorProvider(workEnv)
  private val engine   = provider.getConnector(Profile.defaultWvletProfile.defaultEngine)

  override def afterAll: Unit = provider.close()

  private def compileFlow(wv: String): (FlowDef, Context) =
    val compiler              = Compiler(CompilerOptions(workEnv = workEnv))
    val unit                  = CompilationUnit.fromWvletString(wv)
    val result                = compiler.compileSingleUnit(unit)
    val ctx                   = result.context.withCompilationUnit(unit).newContext(Symbol.NoSymbol)
    var flow: Option[FlowDef] = None
    unit
      .resolvedPlan
      .traverse { case f: FlowDef =>
        if flow.isEmpty then
          flow = Some(f)
      }
    (flow.getOrElse(fail("No FlowDef found in the compiled plan")), ctx)

  private def rowsOf(connector: Any, table: String)(using Context): Seq[Map[String, Any]] =
    connector
      .asInstanceOf[WvletEngineConnector]
      .session
      .execute(TableRef(DoubleQuotedIdentifier(table, Span.NoSpan), Span.NoSpan), Int.MaxValue)
      .rows
      .map(_.toMap)

  private def stageRows(result: FlowExecutionResult, stage: String)(using
      Context
  ): Seq[Map[String, Any]] = rowsOf(
    engine,
    result.stageResult(stage).flatMap(_.table).getOrElse(fail(s"Stage ${stage} has no table"))
  )

  test("run query stages, routes, and merges on the engine") {
    val (flow, ctx) = compileFlow("""flow EngineFlow = {
        |  stage src = from [[1, 25], [2, 15], [3, 40]] as t(id, age)
        |  stage gate = from src | route {
        |    case _.age >= 18 -> adult
        |    else -> minor
        |  }
        |  stage adult = from gate | select id
        |  stage minor = from gate | select id
        |  stage all = merge adult, minor
        |}""".stripMargin)
    given Context = ctx
    val result    = FlowExecutor(engine, workEnv).execute(flow)
    result.isSuccess shouldBe true
    stageRows(result, "adult").map(_("id")).toSet shouldBe Set(1L, 3L)
    stageRows(result, "minor").map(_("id")) shouldBe Seq(2L)
    stageRows(result, "all").size shouldBe 3
  }

  test("not count the wait for the session's lock in the limit of a statement") {
    val session = engine.asInstanceOf[WvletEngineConnector].session
    val stages  = WvletStageEngine(session)
    val timer   = ScheduledThreadPoolExecutor(1)
    val table   = MemTable("wait_for_lock", Schema.empty, Nil)

    // Whether a statement is over its limit when another one holds the lock for much longer
    def isOverLimit(statement: => Unit): Boolean =
      val isHeld           = CountDownLatch(1)
      val holder: Runnable =
        () =>
          session.synchronized {
            isHeld.countDown()
            Thread.sleep(1500)
          }
      val other = Thread(holder)
      other.start()
      isHeld.await()
      val limit = RunTimeLimit(timer, Some(500.millis), "a")(_ => ())
      try
        limit.run(statement)
        false
      catch
        case e: WvletLangException if e.statusCode == StatusCode.OPERATION_TIMED_OUT =>
          true
      finally
        other.join()

    try
      isOverLimit(stages.tableExists("no_such_table")) shouldBe false
      isOverLimit(session.registerTemporary(table)) shouldBe false
      isOverLimit(stages.hasCommitted("other.t", "request1")) shouldBe false
      // The time in the lock counts
      isOverLimit(StatementClock.locked(session)(Thread.sleep(1000))) shouldBe true
      isOverLimit(session.synchronized(())) shouldBe true
    finally
      session.dropTemporary("wait_for_lock")
      timer.shutdownNow()
  }

  test("not count the wait for the session's lock in a stage's timeout and heartbeat") {
    val session     = engine.asInstanceOf[WvletEngineConnector].session
    val (flow, ctx) = compileFlow("""flow LockedOutFlow = {
        |  stage a with { timeout: 500ms, heartbeat: 200ms } = from [[1]] as t(id)
        |}""".stripMargin)
    val runner =
      new FlowStageRunner:
        // Another statement takes the lock when the stage already runs
        override def run(stage: StageDef, targetTable: String)(using Context): Unit =
          val isHeld           = CountDownLatch(1)
          val holder: Runnable =
            () =>
              session.synchronized {
                isHeld.countDown()
                Thread.sleep(1500)
              }
          Thread(holder).start()
          isHeld.await()
          WvletStageEngine(session).tableExists("no_such_table") shouldBe false
    val result = FlowExecutor(engine, workEnv, stageRunner = Some(runner)).execute(flow)(using ctx)
    result.stageResults.map(r => (r.name, r.state, r.attempts)) shouldBe
      List(("a", StageState.Success, 1))
  }

  test("route the rows of every case that names the same target to it") {
    val (flow, ctx) = compileFlow("""flow SameTargetRouteFlow = {
        |  stage src = from [[1, 'us'], [2, 'ca'], [3, 'jp'], [4, 'mx'], [5, 'de']] as t(id, c)
        |  stage gate = from src | route {
        |    case _.c = 'us' -> na
        |    case _.c = 'jp' -> other
        |    case _.c = 'ca' -> na
        |    case _.c = 'mx' -> na
        |    else -> other
        |  }
        |  stage na = from gate | select id
        |  stage other = from gate | select id
        |}""".stripMargin)
    given Context = ctx
    val result    = FlowExecutor(engine, workEnv).execute(flow)
    result.isSuccess shouldBe true
    stageRows(result, "na").map(_("id")).toSet shouldBe Set[Any](1L, 2L, 4L)
    stageRows(result, "na").size shouldBe 3
    stageRows(result, "other").map(_("id")).toSet shouldBe Set[Any](3L, 5L)
    stageRows(result, "other").size shouldBe 2
  }

  test("route a row whose condition is null to the next matching case or else") {
    val (flow, ctx) = compileFlow("""flow NullRouteFlow = {
        |  stage src = from [[1, 25, 'a'], [2, 15, 'b'], [3, null, 'c'], [4, null, 'd']] as t(id, age, c)
        |  stage gate = from src | route {
        |    case _.age >= 18 -> adult
        |    case _.c = 'd' -> special
        |    else -> minor
        |  }
        |  stage adult = from gate | select id
        |  stage special = from gate | select id
        |  stage minor = from gate | select id
        |}""".stripMargin)
    given Context = ctx
    val result    = FlowExecutor(engine, workEnv).execute(flow)
    result.isSuccess shouldBe true
    stageRows(result, "adult").map(_("id")).toSet shouldBe Set[Any](1L)
    stageRows(result, "adult").size shouldBe 1
    stageRows(result, "special").map(_("id")).toSet shouldBe Set[Any](4L)
    stageRows(result, "special").size shouldBe 1
    stageRows(result, "minor").map(_("id")).toSet shouldBe Set[Any](2L, 3L)
    stageRows(result, "minor").size shouldBe 2
  }

  test("route each row once when percentages, conditions, and null keys mix") {
    val (flow, ctx) = compileFlow("""flow MixedRouteFlow = {
        |  stage src = from [[1, 5], [2, 60], [3, 75], [4, null], [5, 7], [6, 95]] as t(id, k)
        |  stage gate = from src | route by k {
        |    case _.id = 5 -> pinned
        |    case 50 -> a
        |    case 20 -> b
        |    case 10 -> a
        |    case 20 -> b
        |  }
        |  stage pinned = from gate | select id
        |  stage a = from gate | select id
        |  stage b = from gate | select id
        |}""".stripMargin)
    given Context = ctx
    val result    = FlowExecutor(engine, workEnv).execute(flow)
    result.isSuccess shouldBe true
    stageRows(result, "pinned").map(_("id")).toSet shouldBe Set[Any](5L)
    stageRows(result, "pinned").size shouldBe 1
    stageRows(result, "a").map(_("id")).toSet shouldBe Set[Any](1L, 3L)
    stageRows(result, "a").size shouldBe 2
    stageRows(result, "b").map(_("id")).toSet shouldBe Set[Any](2L, 4L, 6L)
    stageRows(result, "b").size shouldBe 3
  }

  test("call methods on the input columns in a sensor condition") {
    val (flow, ctx) = compileFlow("""flow EngineSensorMethodFlow = {
        |  stage src = from [[1, 'ab'], [2, 'cd']] as t(id, s)
        |  stage gate with { poll_interval: 20ms, timeout: 20s } = from src | wait until _.s.upper = 'AB'
        |  stage bare with { poll_interval: 20ms, timeout: 20s } = from src | wait until s.upper.length = 2
        |}""".stripMargin)
    given Context = ctx
    val result    = FlowExecutor(engine, workEnv).execute(flow)
    result.getAllErrors.map(_.getMessage) shouldBe Nil
    stageRows(result, "gate").size shouldBe 2
    stageRows(result, "bare").size shouldBe 2
  }

  test("route a row with a null key of hash as one with a null key") {
    val (flow, ctx) = compileFlow("""flow HashNullRouteFlow = {
        |  stage src = from [[1, 5, 'x'], [2, null, 'x'], [3, 7, null], [4, null, null]] as t(id, k, v)
        |  stage gate_one = from src | route by hash(k) {
        |    case 50 -> one_a
        |    case 50 -> one_b
        |    else -> one_else
        |  }
        |  stage one_a = from gate_one | select id
        |  stage one_b = from gate_one | select id
        |  stage one_else = from gate_one | select id
        |  stage gate_two = from src | route by hash(k, v) {
        |    case 100 -> two_all
        |    else -> two_else
        |  }
        |  stage two_all = from gate_two | select id
        |  stage two_else = from gate_two | select id
        |  stage gate_last = from src | route by hash(k) {
        |    case 1 -> last_a
        |    case 99 -> last_b
        |  }
        |  stage last_a = from gate_last | select id
        |  stage last_b = from gate_last | select id
        |  stage gate_part = from src | route by hash(k) {
        |    case 99 -> part
        |  }
        |  stage part = from gate_part | select id
        |  stage gate_given = from src | route by hash(coalesce(k, 0)) {
        |    case 100 -> given
        |    else -> given_else
        |  }
        |  stage given = from gate_given | select id
        |  stage given_else = from gate_given | select id
        |  stage gate_guarded = from src | route by (if k is null then 0 else hash(k)) {
        |    case 100 -> guarded
        |    else -> guarded_else
        |  }
        |  stage guarded = from gate_guarded | select id
        |  stage guarded_else = from gate_guarded | select id
        |}""".stripMargin)
    given Context = ctx
    val result    = FlowExecutor(engine, workEnv).execute(flow)
    result.isSuccess shouldBe true
    def ids(stage: String): List[Any] = stageRows(result, stage)
      .map(_("id"))
      .toList
      .sortBy(_.toString)
    ids("one_else") shouldBe List(2L, 4L)
    (ids("one_a") ++ ids("one_b")).sortBy(_.toString) shouldBe List(1L, 3L)
    // One null key is enough
    ids("two_all") shouldBe List(1L)
    ids("two_else") shouldBe List(2L, 3L, 4L)
    // Without an else, to the last case of percentages that add up to 100, else nowhere
    ids("last_b").filter(Set[Any](2L, 4L)) shouldBe List(2L, 4L)
    (ids("last_a") ++ ids("last_b")).sortBy(_.toString) shouldBe List(1L, 2L, 3L, 4L)
    ids("part").filter(Set[Any](2L, 4L)) shouldBe Nil
    // These keys are never null
    ids("given") shouldBe List(1L, 2L, 3L, 4L)
    ids("given_else") shouldBe Nil
    ids("guarded") shouldBe List(1L, 2L, 3L, 4L)
    ids("guarded_else") shouldBe Nil
  }

  test("call methods on the input columns in route cases") {
    val (flow, ctx) = compileFlow("""flow EngineRouteMethodFlow = {
        |  stage src = from [[1, 'ab'], [2, 'cd']] as t(id, s)
        |  stage gate = from src | route {
        |    case _.s.upper = 'AB' -> hit
        |    else -> miss
        |  }
        |  stage hit = from gate | select id
        |  stage miss = from gate | select id
        |}""".stripMargin)
    given Context = ctx
    val result    = FlowExecutor(engine, workEnv).execute(flow)
    result.getAllErrors.map(_.getMessage) shouldBe Nil
    stageRows(result, "hit").map(_("id")) shouldBe Seq(1L)
    stageRows(result, "miss").map(_("id")) shouldBe Seq(2L)
  }

  test("record stage row counts and timings on the engine") {
    val registry    = FlowRunRegistry(Files.createTempDirectory("wv-engine-flow-rows"))
    val (flow, ctx) = compileFlow("""flow EngineRowsFlow = {
        |  stage src = from [[1], [2], [3], [4]] as t(id)
        |  stage out = from src | where id > 3
        |}""".stripMargin)
    given Context = ctx
    val result    = FlowExecutor(engine, workEnv, registry = Some(registry)).execute(flow)
    result.isSuccess shouldBe true
    val stages = registry.get(result.runId).get.stages
    stages.map(_.rows) shouldBe List(Some(4L), Some(1L))
    stages.forall(s => s.startedAtMillis.isDefined && s.finishedAtMillis.isDefined) shouldBe true
  }

  test("pass a sensor whose condition holds on the engine") {
    val (flow, ctx) = compileFlow("""flow EngineSensorFlow = {
        |  stage src = from [[10], [0]] as t(x)
        |  stage gate with { poll_interval: 20ms } = from src | wait until _.x > 5
        |}""".stripMargin)
    given Context = ctx
    val result    = FlowExecutor(engine, workEnv).execute(flow)
    result.isSuccess shouldBe true
    stageRows(result, "gate").size shouldBe 2
  }

  test("resume a failed run on the engine") {
    val registry    = FlowRunRegistry(Files.createTempDirectory("wv-engine-flow-resume"))
    var fail        = true
    val (flow, ctx) = compileFlow("""flow EngineResumeFlow = {
        |  stage src = from [[1], [2]] as t(id)
        |  stage out = from src | select id
        |}""".stripMargin)
    given Context = ctx
    val failing   =
      new FlowStageRunner:
        override def run(stage: wvlet.lang.model.plan.StageDef, targetTable: String)(using
            Context
        ): Unit =
          if fail then
            throw StatusCode.UNEXPECTED_STATE.newException("injected failure")
    val first = FlowExecutor(
      engine,
      workEnv,
      stageRunner = Some(failing),
      registry = Some(registry)
    ).execute(flow)
    first.hasError shouldBe true
    fail = false
    val resumed = FlowExecutor(engine, workEnv, registry = Some(registry)).execute(
      flow,
      resumeFrom = registry.get(first.runId)
    )
    resumed.isSuccess shouldBe true
    stageRows(resumed, "out").size shouldBe 2
  }

  test("keep the timings and rows of stages reused by a resumed run") {
    val registry    = FlowRunRegistry(Files.createTempDirectory("wv-engine-flow-resume-times"))
    val (flow, ctx) = compileFlow("""flow EngineResumeTimesFlow = {
        |  stage src = from [[1], [2]] as t(id)
        |  stage out = from src | where id > 1
        |}""".stripMargin)
    given Context = ctx
    val first     = FlowExecutor(engine, workEnv, registry = Some(registry)).execute(flow)
    val record    = registry.get(first.runId).get
    // As if `out` had failed long ago
    val past = record.copy(
      state = FlowRunRecord.STATE_FAILED,
      stages = List(
        record.stages(0).copy(startedAtMillis = Some(100L), finishedAtMillis = Some(150L)),
        StageRunRecord(
          "out",
          "failed",
          1,
          startedAtMillis = Some(160L),
          finishedAtMillis = Some(170L)
        )
      )
    )
    registry.save(past) shouldBe true
    val resumed = FlowExecutor(engine, workEnv, registry = Some(registry)).execute(
      flow,
      resumeFrom = Some(past)
    )
    val List(src, out) = registry.get(resumed.runId).get.stages: @unchecked
    src.startedAtMillis shouldBe Some(100L)
    src.finishedAtMillis shouldBe Some(150L)
    src.rows shouldBe Some(2L)
    // A re-executed stage is timed afresh
    (out.startedAtMillis.get > 170L) shouldBe true
    out.rows shouldBe Some(1L)
  }

  test("record one row per item of an activity stage on the engine") {
    val echo =
      new ActivityExecutor:
        override def name: String = "test.echo"
        override def execute(request: ActivityRequest, heartbeat: () => Unit): ActivityResult =
          ActivityResult.Completed(Map("echo" -> request.input("item")))
        override def cancel(attemptId: String): CancelAck = CancelAck.Acknowledged
    val (flow, ctx) = compileFlow("""flow EngineActivityFlow = {
        |  stage src = from [['a'], ['b'], ['a']] as t(name)
        |  stage calls = from src | for each _.name activity 'test.echo'
        |}""".stripMargin)
    given Context = ctx
    val registry  = FlowRunRegistry(Files.createTempDirectory("wv-engine-flow-activity"))
    val result    = FlowExecutor(
      engine,
      workEnv,
      activityExecutors = List(echo),
      registry = Some(registry)
    ).execute(flow)
    result.isSuccess shouldBe true
    // The row count of an activity stage is its item count
    registry.get(result.runId).get.stages.map(_.rows) shouldBe List(Some(3L), Some(2L))
    val rows = stageRows(result, "calls")
    rows.map(_("item_key")).toSet shouldBe Set("a", "b")
    rows.map(_("state")).toSet shouldBe Set("succeeded")
    rows.map(_("attempts")).toSet shouldBe Set(1)
  }

  /** A sink recording the request and the JSON rows of the delivered table */
  private class RecordingSink(override val name: String) extends ActivationSink:
    val delivered = ListBuffer.empty[(ActivationRequest, List[String])]
    override def activate(request: ActivationRequest): Unit =
      delivered += request -> request.jsonRows(10)

  test("deliver activated stage outputs to a sink on the engine") {
    val sink        = RecordingSink("collector")
    val (flow, ctx) = compileFlow("""flow EngineActivateFlow = {
        |  stage src = from [[1, 'a'], [2, 'b']] as t(id, name)
        |  stage send = from src | activate('collector', channel: 'sales')
        |}""".stripMargin)
    given Context = ctx
    val result    = FlowExecutor(engine, workEnv, activationSinks = List(sink)).execute(flow)
    result.isSuccess shouldBe true
    sink.delivered.size shouldBe 1
    val (request, rows) = sink.delivered.head
    request.params shouldBe Map("channel" -> "sales")
    request.sqlConnector.isEmpty shouldBe true
    rows.toSet shouldBe Set("""{"id":1,"name":"a"}""", """{"id":2,"name":"b"}""")
  }

  test("export activated stage outputs to files on the engine") {
    val dir         = Files.createTempDirectory("wv-engine-activate")
    val csv         = dir.resolve("out.csv")
    val json        = dir.resolve("out.json")
    val (flow, ctx) = compileFlow(s"""flow EngineFileFlow = {
        |  stage src = from [[1, 'a'], [2, 'b']] as t(id, name)
        |  stage to_csv = from src | activate('file', path: '${csv}')
        |  stage to_json = from src | activate('file', path: '${json}')
        |}""".stripMargin)
    given Context = ctx
    val result    = FlowExecutor(
      engine,
      workEnv,
      activationSinks = FlowExecutor.defaultActivationSinks
    ).execute(flow)
    result.isSuccess shouldBe true
    Files.readAllLines(csv).asScala.toList shouldBe List("id,name", "1,a", "2,b")
    Files.readAllLines(json).asScala.toList shouldBe
      List("""{"id":1,"name":"a"}""", """{"id":2,"name":"b"}""")
  }

  test("deliver run notifications on the engine") {
    val sink        = RecordingSink("test_notify")
    val (flow, ctx) = compileFlow(
      """flow EngineNotifyFlow with { timezone: 'Asia/Tokyo', on_finish: activate('test_notify') } = {
        |  stage src = from [[1]] as t(id)
        |}""".stripMargin
    )
    given Context = ctx
    val result    = FlowExecutor(engine, workEnv, activationSinks = List(sink)).execute(
      flow,
      runTime = Some(java.time.ZonedDateTime.parse("2026-07-01T02:00:00+09:00[Asia/Tokyo]"))
    )
    result.isSuccess shouldBe true
    sink.delivered.size shouldBe 1
    val rows = sink.delivered.head._2
    rows.size shouldBe 1
    rows.head shouldContain "\"run_state\":\"success\""
    rows.head shouldContain "\"run_time\":\"2026-07-01"
    rows.head shouldContain "02:00:00"
    rows.head shouldContain "\"stage\":\"src\""
    rows.head shouldContain "\"state\":\"success\""
  }

  test("drop run tables on the engine") {
    val (flow, ctx) = compileFlow("""flow EngineDropFlow = {
        |  stage src = from [[1]] as t(id)
        |}""".stripMargin)
    given Context = ctx
    val result    = FlowExecutor(engine, workEnv).execute(flow)
    val table     = result.stageResult("src").flatMap(_.table).get
    val session   = engine.asInstanceOf[WvletEngineConnector].session
    session.hasTable(table) shouldBe true
    FlowExecutor.dropRunTables(engine, result.runId, List("src"))
    session.hasTable(table) shouldBe false
  }

  test("drop run tables persisted in the warehouse from a new session") {
    val warehouse   = Files.createTempDirectory("wv-engine-run-tables").toString
    val profile     = warehouseProfile(warehouse)
    val (flow, ctx) = compileFlow("""flow EngineWarehouseDropFlow = {
        |  stage src = from [[1]] as t(id)
        |}""".stripMargin)
    given Context = ctx
    val writer    = ConnectorProvider(workEnv)
    val result    =
      try FlowExecutor(writer.getConnector(profile.defaultEngine), workEnv).execute(flow)
      finally writer.close()
    val table = result.stageResult("src").flatMap(_.table).get
    Files.isDirectory(java.nio.file.Path.of(warehouse, "main", table)) shouldBe true

    // A later process (e.g. `wvlet flow session clean`) sees the `__wv_flow_*` table and drops it
    val cleaner = ConnectorProvider(workEnv)
    try
      val connector = cleaner.getConnector(profile.defaultEngine)
      connector.asInstanceOf[WvletEngineConnector].session.hasTable(table) shouldBe true
      FlowExecutor.dropRunTables(connector, result.runId, List("src"))
    finally
      cleaner.close()
    Files.exists(java.nio.file.Path.of(warehouse, "main", table)) shouldBe false
  }

  // --- wvlet build ---

  private def project(files: (String, String)*): String =
    val dir = Files.createTempDirectory("wvlet-engine-build-test")
    files.foreach { (name, content) =>
      Files.writeString(dir.resolve(name), content)
    }
    dir.toAbsolutePath.toString

  private def warehouseProfile(warehouse: String): Profile = Profile(
    name = "local",
    connectors = Seq(
      ConnectorConfig(name = "wvlet", `type` = "wvlet", properties = Map("warehouse" -> warehouse))
    )
  )

  private def buildOn(profile: Profile, dir: String, selectors: List[String] = Nil) =
    val plan  = ModelBuildLauncher.plan(dir, workEnv, selectors, DBType.Wvlet)
    val store = FlowRunRegistry(Files.createTempDirectory("wv-engine-build-runs"))
    (plan, ModelBuildLauncher.execute(plan, profile, workEnv, store))

  private val shop = Seq("models.wv" -> """model raw_orders = {
        |  from [[1, 'alice', 100], [2, 'bob', 50], [3, 'alice', 30]] as t(id, customer, amount)
        |}
        |
        |model stg_orders with { materialized: 'table', alias: 'eb_stg_orders' } = {
        |  from raw_orders
        |  where amount > 40
        |}
        |
        |model customer_totals with { materialized: 'table', alias: 'eb_customer_totals' } = {
        |  from stg_orders
        |  group by customer
        |  agg amount.sum as total
        |  order by customer
        |}
        |""".stripMargin)

  test("record the row counts of stages in a warehouse, 0 for an empty stage") {
    val warehouse   = Files.createTempDirectory("wv-engine-flow-warehouse").toString
    val registry    = FlowRunRegistry(Files.createTempDirectory("wv-engine-flow-rows"))
    val (flow, ctx) = compileFlow("""flow EngineWarehouseRowsFlow = {
        |  stage src = from [[1], [2], [3], [4]] as t(id)
        |  stage none = from src | where id > 4
        |  stage after = from none | select id
        |}""".stripMargin)
    val connectors = ConnectorProvider(workEnv)
    try
      given Context = ctx
      val connector = connectors.getConnector(warehouseProfile(warehouse).defaultEngine)
      val result    = FlowExecutor(connector, workEnv, registry = Some(registry)).execute(flow)
      result.isSuccess shouldBe true
      registry.get(result.runId).get.stages.map(_.rows) shouldBe List(Some(4L), Some(0L), Some(0L))
    finally
      connectors.close()
  }

  test("build table models on the engine and persist them in the warehouse") {
    val dir            = project(shop*)
    val warehouse      = Files.createTempDirectory("wv-engine-warehouse").toString
    val profile        = warehouseProfile(warehouse)
    val (plan, result) = buildOn(profile, dir)
    result.hasError shouldBe false
    result.stageResult("customer_totals").map(_.state) shouldBe Some(StageState.Success)

    // A new session reads the built tables back from the warehouse
    val reader = ConnectorProvider(workEnv)
    try
      given Context = plan.context
      val rows      = rowsOf(reader.getConnector(profile.defaultEngine), "eb_customer_totals")
      rows.map(r => (r("customer"), r("total"))).toSet shouldBe Set(("alice", 100L), ("bob", 50L))

      // The selection's upstream is already built, so building only the mart passes the check
      val (_, again) = buildOn(profile, dir, List("customer_totals"))
      again.hasError shouldBe false
    finally
      reader.close()
  }

  test("fail a build whose unselected upstream is not built on the engine") {
    val dir       = project(shop*)
    val warehouse = Files.createTempDirectory("wv-engine-warehouse-empty").toString
    val e         = intercept[WvletLangException] {
      buildOn(warehouseProfile(warehouse), dir, List("customer_totals"))
    }
    e.statusCode shouldBe StatusCode.MODEL_NOT_FOUND
    e.getMessage shouldContain "stg_orders"
  }

  test("inline view models into the models that read them on the engine") {
    val dir = project(
      "models.wv" -> """model iv_src with { materialized: 'view', alias: 'iv_src' } = {
          |  from [[1], [2], [3]] as t(id)
          |}
          |
          |model iv_big with { materialized: 'table', alias: 'iv_big' } = {
          |  from iv_src
          |  where id > 1
          |}
          |""".stripMargin
    )
    val (plan, result) = buildOn(Profile.defaultWvletProfile, dir)
    plan.graph.inlinedViews shouldBe List("iv_src")
    result.hasError shouldBe false
    result.stageResults.map(_.name) shouldBe List("iv_big")
    intercept[WvletLangException] {
      buildOn(Profile.defaultWvletProfile, dir, List("iv_src"))
    }.getMessage shouldContain "iv_src is a view model, which the wvlet engine inlines"
  }

  test("reject a read of an inlined view by its relation name") {
    val dir = project(
      "models.wv" -> """model rv_src with { materialized: 'view', alias: 'rv_src' } = {
          |  from [[1]] as t(id)
          |}
          |
          |model rv_read with { materialized: 'table', alias: 'rv_read' } = {
          |  from main.rv_src
          |}
          |""".stripMargin
    )
    intercept[WvletLangException] {
      buildOn(Profile.defaultWvletProfile, dir)
    }.getMessage shouldContain "Read it as `from rv_src`"
  }

end EngineFlowExecutorTest
