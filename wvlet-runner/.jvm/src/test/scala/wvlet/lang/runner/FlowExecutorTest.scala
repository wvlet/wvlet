package wvlet.lang.runner

import wvlet.lang.api.Span
import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.api.v1.flow.StageState
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.Context
import wvlet.lang.compiler.Name
import wvlet.lang.compiler.Symbol
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.lstore.MemoryObjectStore
import wvlet.lang.lstore.ObjectLogStorage
import wvlet.lang.compiler.planner.ExecutionPlanner
import wvlet.lang.compiler.query.QueryAudit
import wvlet.lang.model.expr.Expression
import wvlet.lang.model.expr.FunctionArg
import wvlet.lang.model.expr.LongLiteral
import wvlet.lang.model.expr.SingleQuoteString
import wvlet.lang.model.plan.FlowDef
import wvlet.lang.model.plan.StageDef
import wvlet.lang.connector.duckdb.DuckDBConnector
import wvlet.lang.runner.connector.ConnectorProvider
import wvlet.uni.test.UniTest

import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import scala.collection.mutable.ListBuffer
import scala.concurrent.duration.*

/**
  * Tests for the stage execution model of FlowExecutor using DuckDB
  */
class FlowExecutorTest extends UniTest:
  private val workEnv             = WorkEnv(".")
  private val profile             = Profile.defaultDuckDBProfile
  private val dbConnectorProvider = ConnectorProvider(workEnv)
  private val connector           = dbConnectorProvider.getConnector(profile)

  override def afterAll: Unit = dbConnectorProvider.close()

  private def compileFlowUnit(wv: String): (CompilationUnit, FlowDef, Context) =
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
    (unit, flow.getOrElse(fail("No FlowDef found in the compiled plan")), ctx)

  private def compileFlow(wv: String): (FlowDef, Context) =
    val (_, flow, ctx) = compileFlowUnit(wv)
    (flow, ctx)

  private def runFlow(
      wv: String,
      config: FlowExecutorConfig = FlowExecutorConfig(),
      stageRunner: Option[FlowStageRunner] = None,
      retryScheduler: Option[(Long, () => Unit) => Unit] = None,
      registry: Option[FlowRunStore] = None,
      args: List[FunctionArg] = Nil,
      runTime: Option[java.time.ZonedDateTime] = None
  ): FlowExecutionResult =
    val (flow, ctx) = compileFlow(wv)
    FlowExecutor(connector, workEnv, config, stageRunner, retryScheduler, registry).execute(
      flow,
      resumeFrom = None,
      args = args,
      runTime = runTime
    )(using ctx)

  /** Compile a unit possibly containing multiple flows and return them by name */
  private def compileFlows(wv: String): (Map[String, FlowDef], Context) =
    val compiler = Compiler(CompilerOptions(workEnv = workEnv))
    val unit     = CompilationUnit.fromWvletString(wv)
    val result   = compiler.compileSingleUnit(unit)
    val ctx      = result.context.withCompilationUnit(unit).newContext(Symbol.NoSymbol)
    val flows    = Map.newBuilder[String, FlowDef]
    unit
      .resolvedPlan
      .traverse { case f: FlowDef =>
        flows += f.name.name -> f
      }
    (flows.result(), ctx)

  private def countRows(table: String): Long =
    connector.runQuery(s"""select count(*) cnt from "${table}"""") { rs =>
      rs.next()
      rs.getLong(1)
    }

  /** Count rows in the run-scoped materialization of the given stage */
  private def countStageRows(result: FlowExecutionResult, stage: String): Long = countRows(
    result
      .stageResult(stage)
      .flatMap(_.table)
      .getOrElse(fail(s"Stage ${stage} has no materialized table"))
  )

  /** The sorted ids of the run-scoped materialization of the given stage */
  private def stageIds(result: FlowExecutionResult, stage: String): List[Long] =
    val table = result
      .stageResult(stage)
      .flatMap(_.table)
      .getOrElse(fail(s"Stage ${stage} has no materialized table"))
    connector.runQuery(s"""select id from "${table}" order by id""") { rs =>
      val ids = List.newBuilder[Long]
      while rs.next() do
        ids += rs.getLong(1)
      ids.result()
    }

  test("run all stages of a successful flow in order") {
    val result = runFlow("""flow SimpleFlow = {
        |  stage src = from [[1, 'a'], [2, 'b'], [3, 'a']] as t(id, name)
        |  stage filtered = from src | where name = 'a'
        |  stage output = from filtered | select id
        |}""".stripMargin)
    result.isSuccess shouldBe true
    result.stageResults.map(_.state) shouldBe
      List(StageState.Success, StageState.Success, StageState.Success)
    result.stageResults.map(_.attempts) shouldBe List(1, 1, 1)
    // Each stage is materialized as a queryable run-scoped temp table
    result.stageResults.forall(_.table.exists(_.contains(result.runId.toLowerCase))) shouldBe true
    countStageRows(result, "filtered") shouldBe 2L
    countStageRows(result, "output") shouldBe 2L
  }

  test("bind qualified stage references in join conditions to run-scoped tables") {
    val result = runFlow("""flow JoinFlow = {
        |  stage orders = from [[1, 101, 120.50], [2, 102, -5.00], [3, 101, 89.99]] as t(order_id, customer_id, amount)
        |  stage customers = from [[101, 'Alice'], [102, 'Bob']] as t(customer_id, name)
        |  stage clean = from orders | where amount > 0
        |  stage enriched = from clean | join customers on clean.customer_id = customers.customer_id
        |}""".stripMargin)
    result.isSuccess shouldBe true
    countStageRows(result, "enriched") shouldBe 2L
  }

  test("keep a user-provided alias on a stage reference in a join") {
    val result = runFlow("""flow AliasedJoinFlow = {
        |  stage src = from [[1, 'a'], [2, 'b']] as t(id, name)
        |  stage lookup = from [[1, 'x']] as t(id, tag)
        |  stage joined = from src as s | join lookup as l on s.id = l.id | select s.id, l.tag
        |}""".stripMargin)
    result.isSuccess shouldBe true
    countStageRows(result, "joined") shouldBe 1L
  }

  test("skip downstream stages when an upstream stage fails") {
    val result = runFlow("""flow FailingFlow = {
        |  stage primary = from nonexistent_table_xyz
        |  stage transform = from primary | select *
        |}""".stripMargin)
    result.isSuccess shouldBe false
    result.stageResult("primary").get.state shouldBe StageState.Failed
    result.stageResult("primary").get.error.isDefined shouldBe true
    result.stageResult("transform").get.state shouldBe StageState.Skipped
    result.stageResult("transform").get.attempts shouldBe 0
  }

  test("run a fallback stage when the primary stage fails") {
    val result = runFlow("""flow ResilientFlow = {
        |  stage primary = from nonexistent_table_xyz
        |  stage fallback if primary.failed = from [[1]] as t(id)
        |  stage cleanup if primary.done = from [[1], [2]] as t(id)
        |}""".stripMargin)
    result.stageResult("primary").get.state shouldBe StageState.Failed
    result.stageResult("fallback").get.state shouldBe StageState.Success
    result.stageResult("cleanup").get.state shouldBe StageState.Success
  }

  test("skip a trigger stage when its condition does not hold") {
    val result = runFlow("""flow HealthyFlow = {
        |  stage src = from [[1]] as t(id)
        |  stage alert if src.failed = from [[1]] as t(id)
        |  stage notify if src.done = from [[1]] as t(id)
        |}""".stripMargin)
    result.stageResult("src").get.state shouldBe StageState.Success
    result.stageResult("alert").get.state shouldBe StageState.Skipped
    result.stageResult("notify").get.state shouldBe StageState.Success
  }

  test("evaluate and/or trigger conditions") {
    val result = runFlow("""flow TriggerFlow = {
        |  stage a = from [[1]] as t(id)
        |  stage b = from nonexistent_table_xyz
        |  stage alert if a.failed or b.failed = from [[1]] as t(id)
        |  stage summary if a.done and b.done = from [[1]] as t(id)
        |  stage never if a.failed and b.failed = from [[1]] as t(id)
        |}""".stripMargin)
    result.stageResult("alert").get.state shouldBe StageState.Success
    result.stageResult("summary").get.state shouldBe StageState.Success
    result.stageResult("never").get.state shouldBe StageState.Skipped
  }

  test("retry a failing stage with the configured backoff") {
    val delays = ListBuffer.empty[Long]
    val result = runFlow(
      """flow RetryFlow = {
        |  stage flaky with {
        |    retries: 2
        |    retry_delay: 10ms
        |  } = from nonexistent_table_xyz
        |}""".stripMargin,
      retryScheduler = Some { (delay, action) =>
        delays += delay
        action()
      }
    )
    val flaky = result.stageResult("flaky").get
    flaky.state shouldBe StageState.Failed
    flaky.attempts shouldBe 3
    // Default exponential backoff: 10ms, then 20ms
    delays.toList shouldBe List(10L, 20L)
  }

  test("run independent stages in parallel") {
    // Each stage blocks until both stages have started; this only completes if the
    // scheduler launches independent stages concurrently
    val bothStarted = CountDownLatch(2)
    val runner      =
      new FlowStageRunner:
        override def run(stage: StageDef, targetTable: String)(using Context): Unit =
          bothStarted.countDown()
          if !bothStarted.await(10, TimeUnit.SECONDS) then
            throw IllegalStateException(s"Stage ${stage.name.name} did not run in parallel")
    val result = runFlow(
      """flow ParallelFlow = {
        |  stage a = from [[1]] as t(id)
        |  stage b = from [[2]] as t(id)
        |}""".stripMargin,
      stageRunner = Some(runner)
    )
    result.stageResults.map(_.state) shouldBe List(StageState.Success, StageState.Success)
  }

  test("count the wait for a stage slot neither as run time nor as a missed heartbeat") {
    val (flow, ctx) = compileFlow("""flow SlotFlow = {
        |  stage late with { timeout: 2s, heartbeat: 200ms } = from [[1]] as t(id)
        |}""".stripMargin)
    val free = java.util.concurrent.atomic.AtomicInteger(0)
    // The first slot takes longer than the stage may run
    val slots: StageSlots =
      _ =>
        Thread.sleep(3000)
        () => free.incrementAndGet()
    val result = FlowExecutor(connector, workEnv, stageSlots = slots).execute(flow)(using ctx)
    result.stageResults.map(r => (r.name, r.state, r.attempts)) shouldBe
      List(("late", StageState.Success, 1))
    free.get shouldBe 1
  }

  test("not time out a stage whose worker is held by one that waits for a slot") {
    val (flow, ctx) = compileFlow("""flow BusyWorkerFlow = {
        |  stage a = from [[1]] as t(id)
        |  stage b with { timeout: 500ms, heartbeat: 200ms } = from [[1]] as t(id)
        |}""".stripMargin)
    val slots: StageSlots =
      _ =>
        Thread.sleep(1500)
        () => ()
    val config = FlowExecutorConfig().withMaxParallelism(1)
    val result =
      FlowExecutor(connector, workEnv, config, stageSlots = slots).execute(flow)(using ctx)
    result.stageResults.map(r => (r.name, r.state, r.attempts)) shouldBe
      List(("a", StageState.Success, 1), ("b", StageState.Success, 1))
  }

  test("not time out a stage that waits for a free worker") {
    val (flow, ctx) = compileFlow("""flow FewWorkersFlow = {
        |  stage a = from [[1]] as t(id)
        |  stage b with { timeout: 500ms, heartbeat: 200ms } = from [[1]] as t(id)
        |}""".stripMargin)
    val runner =
      new FlowStageRunner:
        override def run(stage: StageDef, targetTable: String)(using Context): Unit =
          if stage.name.name == "a" then
            Thread.sleep(1500)
    val config = FlowExecutorConfig().withMaxParallelism(1)
    val result =
      FlowExecutor(connector, workEnv, config, stageRunner = Some(runner)).execute(flow)(using ctx)
    result.stageResults.map(r => (r.name, r.state, r.attempts)) shouldBe
      List(("a", StageState.Success, 1), ("b", StageState.Success, 1))
  }

  test("ask for the slot of the connector a stage names") {
    val (flow, ctx) = compileFlow("""flow EngineSlotFlow = {
        |  stage a = from [[1]] as t(id)
        |  stage b in other = from [[1]] as t(id)
        |}""".stripMargin)
    val asked             = java.util.concurrent.ConcurrentLinkedQueue[Option[String]]()
    val slots: StageSlots =
      connector =>
        asked.add(connector)
        () => ()
    FlowExecutor(connector, workEnv, engineResolver = Some(_ => connector), stageSlots = slots)
      .execute(flow)(using ctx)
    asked.toArray.toSet shouldBe Set(None, Some("other"))
  }

  test("time out a stage that waited for its slot and then runs too long") {
    val (flow, ctx) = compileFlow("""flow SlowSensorFlow = {
        |  stage gate with { timeout: 300ms, poll_interval: 20ms } = from [[1]] as t(id) | wait until _.id > 5
        |}""".stripMargin)
    val slots: StageSlots =
      _ =>
        Thread.sleep(30)
        () => ()
    val result = FlowExecutor(connector, workEnv, stageSlots = slots).execute(flow)(using ctx)
    result.stageResults.map(_.state) shouldBe List(StageState.Failed)
  }

  private def auditsOfStages(caller: Option[QueryAudit]): (String, List[Option[QueryAudit]]) =
    val audits = java.util.concurrent.ConcurrentLinkedQueue[Option[QueryAudit]]()
    val runner =
      new FlowStageRunner:
        override def run(stage: StageDef, targetTable: String)(using Context): Unit = audits.add(
          QueryAudit.current
        )
    val (flow, ctx) = compileFlow("""flow AuditFlow = {
        |  stage a = from [[1]] as t(id)
        |  stage b = from a | select *
        |}""".stripMargin)
    val result =
      QueryAudit.withCurrent(caller) {
        FlowExecutor(connector, workEnv, stageRunner = Some(runner), auditUser = Some("svc-etl"))
          .execute(flow)(using ctx)
      }
    import scala.jdk.CollectionConverters.*
    (result.runId, audits.asScala.toList)

  test("tag the statements of a run started outside a query with its user and run id") {
    val (runId, audits) = auditsOfStages(caller = None)
    audits shouldBe List.fill(2)(Some(QueryAudit("svc-etl", runId)))
  }

  test("keep the audit of the query that started a run") {
    val caller      = QueryAudit("alice", "q1")
    val (_, audits) = auditsOfStages(caller = Some(caller))
    audits shouldBe List.fill(2)(Some(caller))
  }

  test("fail a stage whose body throws a fatal error instead of waiting for it forever") {
    val runner =
      new FlowStageRunner:
        override def run(stage: StageDef, targetTable: String)(using Context): Unit =
          if stage.name.name == "boom" then
            throw StackOverflowError("stage body overflowed")
    val result = runFlow(
      """flow FatalFlow = {
        |  stage boom = from [[1]] as t(id)
        |  stage after = from boom | select *
        |}""".stripMargin,
      stageRunner = Some(runner)
    )
    val boom = result.stageResult("boom").get
    boom.state shouldBe StageState.Failed
    boom.error.get.getMessage shouldContain "stage body overflowed"
    result.stageResult("after").get.state shouldBe StageState.Skipped
  }

  test("run a diamond-shaped DAG respecting data dependencies") {
    val result = runFlow("""flow DiamondFlow = {
        |  stage root = from [[1], [2], [3]] as t(id)
        |  stage left = from root | where id <= 2
        |  stage right = from root | where id >= 2
        |  stage merged = merge left, right
        |}""".stripMargin)
    result.isSuccess shouldBe true
    result.stageResults.map(_.state).distinct shouldBe List(StageState.Success)
    // left (2 rows) union all right (2 rows)
    countStageRows(result, "merged") shouldBe 4L
  }

  test("cancel a flow while a stage is running") {
    val stageStarted = CountDownLatch(1)
    val runner       =
      new FlowStageRunner:
        override def run(stage: StageDef, targetTable: String)(using Context): Unit =
          stageStarted.countDown()
          Thread.sleep(10000)
    val (flow, ctx) = compileFlow("""flow MidCancelFlow = {
        |  stage slow = from [[1]] as t(id)
        |  stage after = from slow | select *
        |}""".stripMargin)
    val executor  = FlowExecutor(connector, workEnv, stageRunner = Some(runner))
    val canceller = Thread { () =>
      stageStarted.await(10, TimeUnit.SECONDS)
      executor.cancel()
    }
    canceller.start()
    val result = executor.execute(flow)(using ctx)
    canceller.join()
    // The running stage and the pending downstream stage both end in cancelled
    result.stageResults.map(_.state) shouldBe List(StageState.Cancelled, StageState.Cancelled)
  }

  test("time out a slow stage attempt") {
    val runner =
      new FlowStageRunner:
        override def run(stage: StageDef, targetTable: String)(using Context): Unit = Thread.sleep(
          10000
        )
    val result = runFlow(
      """flow SlowFlow = {
        |  stage slow with { timeout: 50ms } = from [[1]] as t(id)
        |}""".stripMargin,
      stageRunner = Some(runner)
    )
    val slow = result.stageResult("slow").get
    slow.state shouldBe StageState.Failed
    slow.error.get.getMessage shouldContain "timed out"
  }

  test("free the worker slot when a timed-out attempt is interrupted") {
    // The first stage blocks its worker indefinitely; with a single worker slot, the second
    // stage can only run if the timed-out attempt is interrupted to free the slot
    val blocked = CountDownLatch(1)
    val runner  =
      new FlowStageRunner:
        override def run(stage: StageDef, targetTable: String)(using Context): Unit =
          if stage.name.name == "slow" then
            blocked.await()
    val result = runFlow(
      """flow TimeoutSlotFlow = {
        |  stage slow with { timeout: 100ms } = from [[1]] as t(id)
        |  stage fast = from [[2]] as t(id)
        |}""".stripMargin,
      config = FlowExecutorConfig(maxParallelism = 1),
      stageRunner = Some(runner)
    )
    val slow = result.stageResult("slow").get
    slow.state shouldBe StageState.Failed
    slow.error.get.getMessage shouldContain "timed out"
    result.stageResult("fast").get.state shouldBe StageState.Success
  }

  test("fail the run when the flow-level timeout expires") {
    val runner =
      new FlowStageRunner:
        override def run(stage: StageDef, targetTable: String)(using Context): Unit = Thread.sleep(
          10000
        )
    val result = runFlow(
      """flow FlowTimeoutFlow with { timeout: 100ms } = {
        |  stage slow = from [[1]] as t(id)
        |  stage after = from slow | select *
        |}""".stripMargin,
      stageRunner = Some(runner)
    )
    // A flow timeout is an error: the in-flight stage and the pending downstream stage both
    // fail with the flow-timeout message (unlike an operator cancel, which marks them cancelled)
    result.hasError shouldBe true
    val slow = result.stageResult("slow").get
    slow.state shouldBe StageState.Failed
    slow.error.get.getMessage shouldContain "timed out"
    val after = result.stageResult("after").get
    after.state shouldBe StageState.Failed
    after.error.get.getMessage shouldContain "timed out"
  }

  test("leave a fast flow unaffected by the flow-level timeout") {
    val result = runFlow("""flow FastFlowWithDeadline with { timeout: 30s } = {
        |  stage src = from [[1]] as t(id)
        |  stage out = from src | select *
        |}""".stripMargin)
    result.isSuccess shouldBe true
  }

  test("record a timed-out run as failed and fire on_failure hooks") {
    val sink   = RecordingSink()
    val runner =
      new FlowStageRunner:
        override def run(stage: StageDef, targetTable: String)(using Context): Unit = Thread.sleep(
          10000
        )
    val registry    = FlowRunRegistry(java.nio.file.Files.createTempDirectory("wv-flow-timeout"))
    val (flow, ctx) = compileFlow("""flow NotifyTimeoutFlow with {
        |  timeout: 100ms
        |  on_failure: activate('test_notify')
        |} = {
        |  stage slow = from [[1]] as t(id)
        |}""".stripMargin)
    val result =
      FlowExecutor(
        connector,
        workEnv,
        stageRunner = Some(runner),
        registry = Some(registry),
        activationSinks = List(sink)
      ).execute(flow)(using ctx)
    result.hasError shouldBe true
    val record = registry.get(result.runId).get
    record.state shouldBe FlowRunRecord.STATE_FAILED
    record.stages.head.error.get shouldContain "timed out"
    sink.requests.size shouldBe 1
    sink.requests.head._2 shouldBe List("slow:failed")
  }

  test("give a resumed run the full flow-timeout budget from its resume start") {
    val registry = FlowRunRegistry(java.nio.file.Files.createTempDirectory("wv-flow-timeout"))
    val stalling =
      new FlowStageRunner:
        override def run(stage: StageDef, targetTable: String)(using Context): Unit = Thread.sleep(
          10000
        )
    val (flow, ctx) = compileFlow("""flow ResumeTimeoutFlow with { timeout: 200ms } = {
        |  stage src = from [[1]] as t(id)
        |}""".stripMargin)
    val first =
      FlowExecutor(connector, workEnv, stageRunner = Some(stalling), registry = Some(registry))
        .execute(flow)(using ctx)
    first.hasError shouldBe true
    val record = registry.get(first.runId).get
    record.state shouldBe FlowRunRecord.STATE_FAILED
    // The resume is well past the original deadline in wall-clock terms, but its budget
    // restarts from the resume start, so the (now fast) stage completes
    val resumed =
      FlowExecutor(connector, workEnv, registry = Some(registry)).execute(
        flow,
        resumeFrom = Some(record)
      )(using ctx)
    resumed.isSuccess shouldBe true
  }

  test("cancel a timed-out SQL statement server-side to free the worker slot") {
    // A cross join large enough to run for minutes if not cancelled server-side. With a
    // single worker slot, the second stage can only complete once the timed-out statement
    // is actually stopped in the database
    connector.execute(
      "create or replace table __wv_slow_cross_src as select range as id from range(1000000)"
    )
    try
      val result = runFlow(
        """flow SqlCancelFlow = {
          |  stage slow with { timeout: 500ms } = from __wv_slow_cross_src as a cross join __wv_slow_cross_src as b | select max(a.id * b.id) as m
          |  stage fast = from [[1]] as t(id)
          |}""".stripMargin,
        config = FlowExecutorConfig(maxParallelism = 1)
      )
      val slow = result.stageResult("slow").get
      slow.state shouldBe StageState.Failed
      slow.error.get.getMessage shouldContain "timed out"
      result.stageResult("fast").get.state shouldBe StageState.Success
    finally
      connector.execute("drop table if exists __wv_slow_cross_src")
  }

  private def runWithStatementLimit(wv: String, limit: FiniteDuration): FlowExecutionResult =
    val (flow, ctx) = compileFlow(wv)
    FlowExecutor(
      connector,
      workEnv,
      FlowExecutorConfig(maxParallelism = 1),
      maxStatementTime = Some(limit)
    ).execute(flow)(using ctx)

  test("stop a statement and a sensor poll that run longer than the limit") {
    connector.execute(
      "create or replace table __wv_long_src as select range as id from range(1000000)"
    )
    try
      // Each takes hours in DuckDB, which an interrupt doesn't stop, and holds the only worker.
      // DuckDB would skip the scan for a condition that its statistics can decide
      val pairs = "from __wv_long_src as a cross join __wv_long_src as b"
      Seq(
        s"${pairs} | select max(a.id * b.id) as m",
        s"${pairs} | select a.id * b.id * 2 as m | wait until _.m % 2 = 1"
      ).foreach { body =>
        val result = runWithStatementLimit(
          s"""flow LimitedFlow = {
             |  stage slow with { timeout: 30s } = ${body}
             |  stage fast = from [[1]] as t(id)
             |}""".stripMargin,
          500.millis
        )
        val slow = result.stageResult("slow").get
        slow.state shouldBe StageState.Failed
        slow.error.get.getMessage shouldContain "longer than the limit of 500 milliseconds"
        result.stageResult("fast").get.state shouldBe StageState.Success
      }
    finally
      connector.execute("drop table if exists __wv_long_src")
  }

  test("stop the export of a file that runs longer than the limit") {
    connector.execute(
      "create or replace view __wv_long_view as select a.range * b.range as v from range(1000000) a, range(1000000) b"
    )
    val file = java.nio.file.Files.createTempFile("wv-long", ".csv")
    @volatile
    var ended = false
    val sink  =
      new ActivationSink:
        override def name: String                               = "long_file"
        override def activate(request: ActivationRequest): Unit =
          try request.source.exportToFile("__wv_long_view", file.toString, "csv")
          finally ended = true
    try
      val (flow, ctx) = compileFlow("""flow LongExportFlow = {
          |  stage send with { timeout: 60s } = from [[1]] as t(id) | activate('long_file')
          |}""".stripMargin)
      val result =
        FlowExecutor(
          connector,
          workEnv,
          activationSinks = List(sink),
          maxStatementTime = Some(500.millis)
        ).execute(flow)(using ctx)
      result.stageResult("send").flatMap(_.error).get.getMessage shouldContain "maxQueryRunTime"
      val until = System.currentTimeMillis() + 20000
      while !ended && System.currentTimeMillis() < until do
        Thread.sleep(20)
      ended shouldBe true
    finally
      java.nio.file.Files.deleteIfExists(file)
      connector.execute("drop view if exists __wv_long_view")
  }

  test("let a stage wait longer than the limit of its statements") {
    connector.execute("create or replace table __wv_late as select 1 as x limit 0")
    try
      val feeder = Thread { () =>
        Thread.sleep(3000)
        connector.execute("insert into __wv_late values (10)")
        ()
      }
      feeder.setDaemon(true)
      feeder.start()
      val startedAt = System.currentTimeMillis()
      val result    = runWithStatementLimit(
        """flow WaitingFlow = {
          |  stage gate with { poll_interval: 100ms } = from __wv_late | wait until _.x > 5
          |  stage later = from gate | wait(2500ms)
          |}""".stripMargin,
        2.seconds
      )
      result.stageResults.flatMap(_.error) shouldBe Nil
      (System.currentTimeMillis() - startedAt) >= 5000 shouldBe true
    finally
      connector.execute("drop table if exists __wv_late")
  }

  test("retry timed-out attempts until retries are exhausted") {
    val delays = ListBuffer.empty[Long]
    val runner =
      new FlowStageRunner:
        override def run(stage: StageDef, targetTable: String)(using Context): Unit = Thread.sleep(
          10000
        )
    val result = runFlow(
      """flow SlowRetryFlow = {
        |  stage slow with {
        |    timeout: 20ms
        |    retries: 1
        |    retry_delay: 1ms
        |  } = from [[1]] as t(id)
        |}""".stripMargin,
      stageRunner = Some(runner),
      retryScheduler = Some { (delay, action) =>
        delays += delay
        action()
      }
    )
    val slow = result.stageResult("slow").get
    slow.state shouldBe StageState.Failed
    slow.attempts shouldBe 2
    delays.toList shouldBe List(1L)
  }

  test("materialize stages whose names are reserved SQL keywords") {
    val result = runFlow("""flow ReservedNameFlow = {
        |  stage primary = from [[1], [2]] as t(id)
        |  stage transform = from primary | select id
        |}""".stripMargin)
    result.isSuccess shouldBe true
    result.stageResults.map(_.state) shouldBe List(StageState.Success, StageState.Success)
  }

  test("merge stages with union-all semantics") {
    val result = runFlow("""flow MergeFlow = {
        |  stage source_a = from [[1], [2]] as t(id)
        |  stage source_b = from [[3]] as t(id)
        |  stage merged = merge source_a, source_b
        |  stage output = from merged | select id
        |}""".stripMargin)
    result.isSuccess shouldBe true
    countStageRows(result, "merged") shouldBe 3L
    countStageRows(result, "output") shouldBe 3L
  }

  test("report a clear compile-time error when a merge source is a table, not a stage") {
    // Merge sources must be stages: even when a real table with that name exists, the
    // compiler rejects it upfront instead of failing at runtime with a missing-table error
    connector.execute("create or replace table __wv_merge_real as select 1 as id")
    try
      val e = intercept[WvletLangException] {
        runFlow("""flow MergeRealTable = {
            |  stage src = from [[1]] as t(id)
            |  stage merged = merge src, __wv_merge_real
            |}""".stripMargin)
      }
      e.statusCode shouldBe StatusCode.STAGE_NOT_FOUND
      e.getMessage shouldContain "__wv_merge_real"
    finally
      connector.execute("drop table if exists __wv_merge_real")
  }

  test("merge a real table by wrapping it in a stage") {
    connector.execute("create or replace table __wv_merge_wrapped as select 10 as id")
    try
      val result = runFlow("""flow MergeWrappedTable = {
          |  stage src = from [[1], [2]] as t(id)
          |  stage tbl = from __wv_merge_wrapped
          |  stage merged = merge src, tbl
          |}""".stripMargin)
      result.isSuccess shouldBe true
      countStageRows(result, "merged") shouldBe 3L
    finally
      connector.execute("drop table if exists __wv_merge_wrapped")
  }

  test("skip a merge stage when one of its sources failed") {
    val result = runFlow("""flow BrokenMergeFlow = {
        |  stage source_a = from [[1]] as t(id)
        |  stage source_b = from nonexistent_table_xyz
        |  stage merged = merge source_a, source_b
        |}""".stripMargin)
    result.stageResult("merged").get.state shouldBe StageState.Skipped
  }

  test("fail fast when a jump references an undefined flow") {
    val e = intercept[WvletLangException] {
      runFlow("""flow JumpFlow = {
          |  stage entry = from [[1]] as t(id)
          |  stage jump = from entry | -> NoSuchFlow
          |}""".stripMargin)
    }
    e.statusCode shouldBe StatusCode.FLOW_NOT_FOUND
  }

  test("trigger the jump target flow as a new run") {
    val registry     = FlowRunRegistry(java.nio.file.Files.createTempDirectory("wv-flow-reg"))
    val (flows, ctx) = compileFlows("""flow MainFlow = {
        |  stage entry = from [[1], [2]] as t(id)
        |  stage jump = from entry | -> Downstream
        |}
        |
        |flow Downstream = {
        |  stage report = from [[1], [2], [3]] as t(id)
        |}
        |""".stripMargin)
    val result =
      FlowExecutor(connector, workEnv, registry = Some(registry)).execute(flows("MainFlow"))(using
        ctx
      )
    result.isSuccess shouldBe true
    // The jumping stage materializes its input like a regular stage
    countStageRows(result, "jump") shouldBe 2L
    // The target flow ran as its own recorded run
    val downstream = registry.latestRunOf("Downstream").get
    downstream.state shouldBe FlowRunRecord.STATE_SUCCESS
    downstream.runId shouldNotBe result.runId
    countRows(downstream.stages.head.table.get) shouldBe 3L
  }

  test("keep the result of a run whose jump target can't start") {
    val registry     = FlowRunRegistry(java.nio.file.Files.createTempDirectory("wv-flow-reg"))
    val (flows, ctx) = compileFlows("""flow MainFlow = {
        |  stage first = from [[1]] as t(id) | -> NeedsArg
        |  stage second = from [[1]] as t(id) | -> Downstream
        |}
        |
        |flow NeedsArg(cutoff: int) = {
        |  stage report = from [[1]] as t(id) | where id > cutoff
        |}
        |
        |flow Downstream = {
        |  stage report = from [[1]] as t(id)
        |}
        |""".stripMargin)
    val result =
      FlowExecutor(connector, workEnv, registry = Some(registry)).execute(flows("MainFlow"))(using
        ctx
      )
    result.isSuccess shouldBe true
    registry.latestRunOf("NeedsArg") shouldBe None
    // The other jump still runs
    registry.latestRunOf("Downstream").get.state shouldBe FlowRunRecord.STATE_SUCCESS
  }

  test("ignore a late attempt of a run that jumped") {
    val registry     = FlowRunRegistry(java.nio.file.Files.createTempDirectory("wv-flow-reg"))
    val (flows, ctx) = compileFlows("""flow MainFlow = {
        |  stage slow with { timeout: 50ms } = from [[1]] as t(id)
        |  stage jump = from [[1]] as t(id) | -> Downstream
        |}
        |
        |flow Downstream = {
        |  stage report = from [[1]] as t(id)
        |}
        |""".stripMargin)
    val targetStarted = CountDownLatch(1)
    val slowReturned  = CountDownLatch(1)

    def awaitUninterrupted(latch: CountDownLatch): Unit =
      var done = false
      while !done do
        try
          done = latch.await(20, TimeUnit.SECONDS)
          if !done then
            fail("Timed out")
        catch
          case _: InterruptedException =>
    val runner =
      new FlowStageRunner:
        override def run(stage: StageDef, targetTable: String)(using Context): Unit =
          stage.name.name match
            case "slow" =>
              // Returns only after its timeout ended the run
              awaitUninterrupted(targetStarted)
              slowReturned.countDown()
            case "report" =>
              targetStarted.countDown()
              awaitUninterrupted(slowReturned)
              // The result of `slow` arrives before the one of this stage
              Thread.sleep(200)
            case _ =>
    val result =
      FlowExecutor(connector, workEnv, stageRunner = Some(runner), registry = Some(registry))
        .execute(flows("MainFlow"))(using ctx)
    result.stageResult("slow").get.state shouldBe StageState.Failed
    registry.latestRunOf("Downstream").get.state shouldBe FlowRunRecord.STATE_SUCCESS
  }

  test("cancel a run by an interrupt only when asked to") {
    val (flow, ctx) = compileFlow("""flow InterruptedFlow = {
        |  stage src = from [[1]] as t(id)
        |}""".stripMargin)

    def interrupted(cancelsOnInterrupt: Boolean): (FlowRunRecord, Boolean) =
      val registry = FlowRunRegistry(java.nio.file.Files.createTempDirectory("wv-flow-reg"))
      val started  = CountDownLatch(1)
      val runner   =
        new FlowStageRunner:
          override def run(stage: StageDef, targetTable: String)(using Context): Unit =
            started.countDown()
            CountDownLatch(1).await(30, TimeUnit.SECONDS)
      @volatile
      var ended = false
      val t     = Thread { () =>
        try
          FlowExecutor(
            connector,
            workEnv,
            stageRunner = Some(runner),
            registry = Some(registry),
            cancelsOnInterrupt = cancelsOnInterrupt
          ).execute(flow)(using ctx)
        catch
          case _: InterruptedException =>
            ended = true
        ()
      }
      t.start()
      started.await(10, TimeUnit.SECONDS) shouldBe true
      t.interrupt()
      t.join(30000)
      (registry.list().head, ended)

    val (cancelled, stopped) = interrupted(cancelsOnInterrupt = true)
    cancelled.state shouldBe FlowRunRecord.STATE_CANCELLED
    stopped shouldBe true
    // A server that stops leaves the run to be resumed
    interrupted(cancelsOnInterrupt = false)._1.state shouldBe FlowRunRecord.STATE_RUNNING
  }

  test("skip jumps of failed stages") {
    val registry     = FlowRunRegistry(java.nio.file.Files.createTempDirectory("wv-flow-reg"))
    val (flows, ctx) = compileFlows("""flow BrokenJumpFlow = {
        |  stage jump = from nonexistent_table_xyz | -> Downstream
        |}
        |
        |flow Downstream = {
        |  stage report = from [[1]] as t(id)
        |}
        |""".stripMargin)
    val result =
      FlowExecutor(connector, workEnv, registry = Some(registry)).execute(flows("BrokenJumpFlow"))(
        using ctx
      )
    result.isSuccess shouldBe false
    registry.latestRunOf("Downstream") shouldBe None
  }

  test("bound jump chains with the max jump depth") {
    val registry     = FlowRunRegistry(java.nio.file.Files.createTempDirectory("wv-flow-reg"))
    val (flows, ctx) = compileFlows("""flow PingFlow = {
        |  stage ping = from [[1]] as t(id) | -> PongFlow
        |}
        |
        |flow PongFlow = {
        |  stage pong = from [[1]] as t(id) | -> PingFlow
        |}
        |""".stripMargin)
    // Depth limit 3 permits runs at depths 0..3 and then stops the cycle
    FlowExecutor(
      connector,
      workEnv,
      config = FlowExecutorConfig(maxJumpDepth = 3),
      registry = Some(registry)
    ).execute(flows("PingFlow"))(using ctx)
    val runs = registry.list()
    runs.size shouldBe 4
    runs.count(_.flowName == "PingFlow") shouldBe 2
    runs.count(_.flowName == "PongFlow") shouldBe 2
    runs.forall(_.state == FlowRunRecord.STATE_SUCCESS) shouldBe true
  }

  test("route rows to target stages with conditional predicates") {
    val result = runFlow("""flow RouteFlow = {
        |  stage src = from [[1, 25], [2, 15], [3, 40]] as t(id, age)
        |  stage gate = from src | route {
        |    case _.age >= 18 -> adult
        |    else -> minor
        |  }
        |  stage adult = from gate | select id
        |  stage minor = from gate | select id
        |}""".stripMargin)
    result.isSuccess shouldBe true
    // The route stage materializes its full input; targets receive the routed subsets
    countStageRows(result, "gate") shouldBe 3L
    countStageRows(result, "adult") shouldBe 2L
    countStageRows(result, "minor") shouldBe 1L
  }

  test("route overlapping conditional cases with first-match semantics") {
    val result = runFlow("""flow TieredRouteFlow = {
        |  stage src = from [[1, 430], [2, 60], [3, 375], [4, 15], [5, 42]] as t(id, total)
        |  stage gate = from src | route {
        |    case _.total >= 300 -> vip
        |    case _.total >= 50 -> regular
        |    else -> occasional
        |  }
        |  stage vip = from gate | select id
        |  stage regular = from gate | select id
        |  stage occasional = from gate | select id
        |}""".stripMargin)
    result.isSuccess shouldBe true
    // Each row lands in exactly one target: 430/375 -> vip, 60 -> regular, 15/42 -> occasional
    countStageRows(result, "vip") shouldBe 2L
    countStageRows(result, "regular") shouldBe 1L
    countStageRows(result, "occasional") shouldBe 2L
  }

  test("route rows deterministically with percentage buckets") {
    val values = (1 to 100).map(i => s"[${i}]").mkString(", ")
    val flowWv =
      s"""flow ABTestFlow = {
         |  stage src = from [${values}] as t(id)
         |  stage split = from src | route by hash(id) {
         |    case 50 -> variant_a
         |    case 50 -> variant_b
         |  }
         |  stage variant_a = from split | select id
         |  stage variant_b = from split | select id
         |}""".stripMargin
    val result1 = runFlow(flowWv)
    result1.isSuccess shouldBe true
    val a1 = countStageRows(result1, "variant_a")
    val b1 = countStageRows(result1, "variant_b")
    // Buckets partition the input: every row lands in exactly one variant
    a1 + b1 shouldBe 100L
    // Deterministic partitioning: a re-run produces the identical split
    val result2 = runFlow(flowWv)
    countStageRows(result2, "variant_a") shouldBe a1
    countStageRows(result2, "variant_b") shouldBe b1
  }

  test("route the rows of every case that names the same target to it") {
    val result = runFlow("""flow SameTargetRouteFlow = {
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
    result.isSuccess shouldBe true
    stageIds(result, "na") shouldBe List(1L, 2L, 4L)
    stageIds(result, "other") shouldBe List(3L, 5L)
  }

  test("route a row whose condition is null to the next matching case or else") {
    val result = runFlow("""flow NullRouteFlow = {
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
    result.isSuccess shouldBe true
    stageIds(result, "adult") shouldBe List(1L)
    stageIds(result, "special") shouldBe List(4L)
    stageIds(result, "minor") shouldBe List(2L, 3L)
  }

  test("route each row once when percentages, conditions, and null keys mix") {
    val result = runFlow("""flow MixedRouteFlow = {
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
    result.isSuccess shouldBe true
    stageIds(result, "pinned") shouldBe List(5L)
    stageIds(result, "a") shouldBe List(1L, 3L)
    stageIds(result, "b") shouldBe List(2L, 4L, 6L)
  }

  test("route a row with a null key of hash as one with a null key") {
    val result = runFlow("""flow HashNullRouteFlow = {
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
    result.isSuccess shouldBe true
    stageIds(result, "one_else") shouldBe List(2L, 4L)
    (stageIds(result, "one_a") ++ stageIds(result, "one_b")).sorted shouldBe List(1L, 3L)
    // One null key is enough
    stageIds(result, "two_all") shouldBe List(1L)
    stageIds(result, "two_else") shouldBe List(2L, 3L, 4L)
    // Without an else, to the last case of percentages that add up to 100, else nowhere
    stageIds(result, "last_b").filter(Set(2L, 4L)) shouldBe List(2L, 4L)
    (stageIds(result, "last_a") ++ stageIds(result, "last_b")).sorted shouldBe List(1L, 2L, 3L, 4L)
    stageIds(result, "part").filter(Set(2L, 4L)) shouldBe Nil
    // These keys are never null
    stageIds(result, "given") shouldBe List(1L, 2L, 3L, 4L)
    stageIds(result, "given_else") shouldBe Nil
    stageIds(result, "guarded") shouldBe List(1L, 2L, 3L, 4L)
    stageIds(result, "guarded_else") shouldBe Nil
  }

  test("flatten fork stages and run them against the shared input") {
    val result = runFlow("""flow ForkFlow = {
        |  stage entry = from [[1], [2]] as t(id)
        |  stage parallel = from entry | fork {
        |    stage email = from entry | select id
        |    stage sms = from entry | select id
        |  }
        |}""".stripMargin)
    result.isSuccess shouldBe true
    result.stageResults.map(_.name) shouldBe List("entry", "parallel", "email", "sms")
    countStageRows(result, "email") shouldBe 2L
    countStageRows(result, "sms") shouldBe 2L
  }

  test("delay a stage with the wait operator") {
    val start  = System.nanoTime()
    val result = runFlow("""flow WaitFlow = {
        |  stage src = from [[1]] as t(id)
        |  stage delayed = from src | wait('100 ms')
        |}""".stripMargin)
    val elapsedMillis = (System.nanoTime() - start) / 1000000L
    result.isSuccess shouldBe true
    elapsedMillis >= 100L shouldBe true
    countStageRows(result, "delayed") shouldBe 1L
  }

  test("fail before any stage runs when an activation target is unknown") {
    val registry    = FlowRunRegistry(java.nio.file.Files.createTempDirectory("wv-flow-reg"))
    val (flow, ctx) = compileFlow("""flow UnknownTargetFlow = {
        |  stage src = from [[1], [2]] as t(id)
        |  stage send = from src | activate('emial')
        |}""".stripMargin)
    val e = intercept[WvletLangException] {
      FlowExecutor(connector, workEnv, registry = Some(registry)).execute(flow)(using ctx)
    }
    e.statusCode shouldBe StatusCode.INVALID_ARGUMENT
    e.getMessage shouldContain "'emial'"
    e.sourceLocation.position.line shouldBe 3
    registry.list() shouldBe Nil
  }

  test("activate a target given as a flow argument") {
    val registry  = FlowRunRegistry(java.nio.file.Files.createTempDirectory("wv-flow-reg"))
    var delivered = 0
    val sink      =
      new ActivationSink:
        override def name: String                               = "slack"
        override def activate(request: ActivationRequest): Unit = delivered += 1
    val (flow, ctx) = compileFlow("""flow TargetParamFlow(ch: string) = {
        |  stage send = from [[1]] as t(id) | activate(ch)
        |}""".stripMargin)
    def run(target: String): FlowExecutionResult =
      val literal = SingleQuoteString(target, Span.NoSpan)
      val arg     = FunctionArg(None, literal, false, Nil, Span.NoSpan)
      FlowExecutor(connector, workEnv, activationSinks = List(sink), registry = Some(registry))
        .execute(flow, args = List(arg))(using ctx)
    run("slack").isSuccess shouldBe true
    delivered shouldBe 1
    val e = intercept[WvletLangException](run("slakc"))
    e.getMessage shouldContain "No activation target is named 'slakc'"
    registry.list().size shouldBe 1
  }

  test("activate materializes its input") {
    val out    = java.nio.file.Files.createTempDirectory("wv-activate").resolve("out.csv")
    val result = runFlow(s"""flow ActivateFlow = {
        |  stage src = from [[1], [2]] as t(id)
        |  stage send = from src | activate('file', path: '${out}')
        |  stage done = from send | end()
        |}""".stripMargin)
    result.isSuccess shouldBe true
    countStageRows(result, "send") shouldBe 2L
    countStageRows(result, "done") shouldBe 2L
  }

  test("run a stage after a skipped one only if its trigger is done") {
    val result = runFlow("""flow SkippedTriggerFlow = {
        |  stage broken = from nonexistent_table_xyz
        |  stage skipped = from broken
        |  stage after_skip = from skipped
        |  stage on_failed if skipped.failed = from [[1]] as t(id)
        |  stage on_done if skipped.done = from [[1]] as t(id)
        |}""".stripMargin)
    result.stageResults.map(r => r.name -> r.state) shouldBe
      List(
        "broken"     -> StageState.Failed,
        "skipped"    -> StageState.Skipped,
        "after_skip" -> StageState.Skipped,
        "on_failed"  -> StageState.Skipped,
        "on_done"    -> StageState.Success
      )
  }

  test("cancel remaining stages when cancellation is requested") {
    val (flow, ctx) = compileFlow("""flow CancelFlow = {
        |  stage a = from [[1]] as t(id)
        |  stage b = from a | select *
        |}""".stripMargin)
    val executor = FlowExecutor(connector, workEnv)
    executor.cancel()
    val result = executor.execute(flow)(using ctx)
    result.stageResults.map(_.state) shouldBe List(StageState.Cancelled, StageState.Cancelled)
  }

  test("parse stage execution config from with block") {
    val (flow, _) = compileFlow("""flow ConfigFlow = {
        |  stage s with {
        |    retries: 3
        |    timeout: 5m
        |    retry_delay: 1s
        |    backoff: 'linear'
        |    max_retry_delay: 30s
        |  } = from [[1]] as t(id)
        |}""".stripMargin)
    val config = StageExecutionConfig.fromConfigItems(flow.stages.head.config)
    config.retries shouldBe 3
    config.timeoutMillis shouldBe Some(5 * 60 * 1000L)
    config.retryDelayMillis shouldBe 1000L
    config.backoff shouldBe "linear"
    config.maxRetryDelayMillis shouldBe Some(30000L)
  }

  test("parse the activity rerun options") {
    val (flow, _) = compileFlow("""flow RerunOptions = {
        |  stage s with {
        |    retry_uncertain: true
        |    retry_failed: true
        |  } = from [[1]] as t(id)
        |}""".stripMargin)
    val config = StageExecutionConfig.fromConfigItems(flow.stages.head.config)
    config.retryUncertain shouldBe true
    config.retryFailed shouldBe true
    StageExecutionConfig().retryFailed shouldBe false
  }

  test("execute a flow via the ExecuteFlow execution plan") {
    val (unit, flow, ctx) = compileFlowUnit("""flow WiredFlow = {
        |  stage src = from [[1], [2]] as t(id)
        |  stage doubled = from src | select id * 2 as id2
        |}""".stripMargin)
    val executionPlan = ExecutionPlanner.plan(unit, flow)(using ctx)
    val queryExecutor = QueryExecutor(dbConnectorProvider, profile, workEnv)
    val result        = queryExecutor.execute(executionPlan, ctx)
    result match
      case f: FlowExecutionResult =>
        f.flowName shouldBe "WiredFlow"
        f.stageResults.map(_.state) shouldBe List(StageState.Success, StageState.Success)
      case other =>
        fail(s"Expected FlowExecutionResult, but got: ${other}")
  }

  test("execute a flow with the run flow statement and query its summary") {
    val (unit, _, ctx) = compileFlowUnit("""flow StmtFlow = {
        |  stage src = from [[1], [2]] as t(id)
        |  stage doubled = from src | select id * 2 as id2
        |}
        |
        |run flow StmtFlow
        |""".stripMargin)
    val executionPlan = ExecutionPlanner.plan(unit, ctx)
    val queryExecutor = QueryExecutor(dbConnectorProvider, profile, workEnv)
    val result        = queryExecutor.execute(executionPlan, ctx)
    result match
      case t: TableRows =>
        t.rows.size shouldBe 2
        t.rows.map(_("stage")) shouldBe Seq("src", "doubled")
        t.rows.map(_("state")) shouldBe Seq("success", "success")
      case other =>
        fail(s"Expected TableRows summary, but got: ${other}")
    // The summary is a table only while the statement runs
    queryExecutor
      .getDBConnector(profile)
      .runQuery(
        "select count(*) from duckdb_tables() where table_name like '\\_\\_wv\\_flow\\_run\\_%' escape '\\'"
      ) { rs =>
        rs.next()
        rs.getInt(1)
      } shouldBe 0
  }

  test("report an error when running an undefined flow") {
    val e = intercept[WvletLangException] {
      compileFlowUnit("""flow DefinedFlow = {
          |  stage src = from [[1]] as t(id)
          |}
          |
          |run flow NoSuchFlow
          |""".stripMargin)
    }
    e.statusCode shouldBe StatusCode.FLOW_NOT_FOUND
  }

  test("not execute flow definitions on whole-file execution") {
    val (unit, _, ctx) = compileFlowUnit("""flow DefinedOnlyFlow = {
        |  stage boom = from nonexistent_table_xyz
        |}""".stripMargin)
    val executionPlan = ExecutionPlanner.plan(unit, ctx)
    val queryExecutor = QueryExecutor(dbConnectorProvider, profile, workEnv)
    // The flow contains a failing stage, but merely defining it must not run it
    val result = queryExecutor.execute(executionPlan, ctx)
    result.hasError shouldBe false
  }

  test("record flow runs in the registry") {
    val registry = FlowRunRegistry(java.nio.file.Files.createTempDirectory("wv-flow-reg"))
    val result   = runFlow(
      """flow RecordedFlow = {
        |  stage src = from [[1], [2]] as t(id)
        |  stage out = from src | select id
        |}""".stripMargin,
      registry = Some(registry)
    )
    val record = registry.get(result.runId).get
    record.flowName shouldBe "RecordedFlow"
    record.state shouldBe FlowRunRecord.STATE_SUCCESS
    record.finishedAtMillis.isDefined shouldBe true
    record.stages.map(_.name) shouldBe List("src", "out")
    record.stages.map(_.state).distinct shouldBe List("success")
    registry.latestRunOf("RecordedFlow").get.runId shouldBe result.runId
  }

  test("record stage timings and row counts") {
    val registry = FlowRunRegistry(java.nio.file.Files.createTempDirectory("wv-flow-reg"))
    val result   = runFlow(
      """flow TimedFlow = {
        |  stage src = from [[1], [2], [3]] as t(id)
        |  stage out = from src | where id > 1
        |}""".stripMargin,
      registry = Some(registry)
    )
    val record = registry.get(result.runId).get
    record.stages.map(_.rows) shouldBe List(Some(3L), Some(2L))
    record
      .stages
      .foreach { s =>
        val started  = s.startedAtMillis.getOrElse(fail(s"${s.name} has no start time"))
        val finished = s.finishedAtMillis.getOrElse(fail(s"${s.name} has no finish time"))
        (started >= record.startedAtMillis) shouldBe true
        (finished >= started) shouldBe true
      }
    // A stage starts after the stage it reads has finished
    (record.stages(1).startedAtMillis.get >= record.stages(0).finishedAtMillis.get) shouldBe true
  }

  test("keep a stage successful and on time when counting its rows is slow or fails") {
    val (flow, ctx) = compileFlow("""flow SlowCountFlow = {
        |  stage src with { timeout: 300ms } = from [[1], [2]] as t(id)
        |  stage out = from src
        |}""".stripMargin)
    val slow =
      new DuckDBConnector(workEnv):
        override private[lang] def streamJsonRows[U](sql: String)(body: Iterator[String] => U): U =
          if sql.contains("count(*)") then
            Thread.sleep(600)
            if sql.contains("_out") then
              throw IllegalStateException("count failed")
          super.streamJsonRows(sql)(body)
    try
      val registry = FlowRunRegistry(java.nio.file.Files.createTempDirectory("wv-flow-reg"))
      val result   = FlowExecutor(slow, workEnv, registry = Some(registry)).execute(flow)(using ctx)
      result.isSuccess shouldBe true
      val record = registry.get(result.runId).get
      record.stages.map(_.attempts) shouldBe List(1, 1)
      record.stages.map(_.rows) shouldBe List(Some(2L), None)
      // Neither the stages nor the run wait for the counts
      (record.stages(1).startedAtMillis.get - record.stages(0).finishedAtMillis.get < 500) shouldBe
        true
      (record.finishedAtMillis.get - record.stages(1).finishedAtMillis.get < 500) shouldBe true
    finally
      slow.close()
  }

  test("record a completed run when its caller is interrupted while rows are counted") {
    val (flow, ctx) = compileFlow("""flow InterruptedCountFlow = {
        |  stage src = from [[1], [2]] as t(id)
        |}""".stripMargin)
    val counting = java.util.concurrent.CountDownLatch(1)
    val hung     =
      new DuckDBConnector(workEnv):
        override private[lang] def streamJsonRows[U](sql: String)(body: Iterator[String] => U): U =
          counting.countDown()
          Thread.sleep(10000)
          super.streamJsonRows(sql)(body)
    try
      val registry = FlowRunRegistry(java.nio.file.Files.createTempDirectory("wv-flow-reg"))
      val caller   = Thread.currentThread()
      val killer   = Thread(() =>
        counting.await()
        // Let the caller reach its wait for the count
        Thread.sleep(300)
        caller.interrupt()
      )
      killer.start()
      val result = FlowExecutor(hung, workEnv, registry = Some(registry)).execute(flow)(using ctx)
      // The interrupt is kept for the caller
      Thread.interrupted() shouldBe true
      killer.join()
      result.isSuccess shouldBe true
      registry.get(result.runId).get.state shouldBe FlowRunRecord.STATE_SUCCESS
    finally
      hung.close()
  }

  test("record a failed run with the error and the time of its stage") {
    val registry = FlowRunRegistry(java.nio.file.Files.createTempDirectory("wv-flow-reg"))
    val result   = runFlow(
      """flow BrokenTimedFlow = {
        |  stage broken = from nonexistent_table_xyz
        |}""".stripMargin,
      registry = Some(registry)
    )
    val record = registry.get(result.runId).get
    record.state shouldBe FlowRunRecord.STATE_FAILED
    val stage = record.stages.head
    stage.state shouldBe "failed"
    stage.error.isDefined shouldBe true
    stage.startedAtMillis.isDefined shouldBe true
    stage.finishedAtMillis.isDefined shouldBe true
    stage.rows shouldBe None
  }

  test("evaluate cross-flow dependencies against the run registry") {
    val registry     = FlowRunRegistry(java.nio.file.Files.createTempDirectory("wv-flow-reg"))
    val (flows, ctx) = compileFlows("""flow Upstream = {
        |  stage src = from [[1]] as t(id)
        |}
        |
        |flow Downstream depends on Upstream = {
        |  stage report = from [[1]] as t(id)
        |}
        |
        |flow Recovery if Upstream.failed = {
        |  stage alert = from [[1]] as t(id)
        |}
        |
        |flow Cleanup if Upstream.done = {
        |  stage archive = from [[1]] as t(id)
        |}
        |
        |flow NeverRunFlow = {
        |  stage src = from [[1]] as t(id)
        |}
        |
        |flow Orphan depends on NeverRunFlow = {
        |  stage x = from [[1]] as t(id)
        |}
        |""".stripMargin)

    def run(name: String): FlowExecutionResult =
      FlowExecutor(connector, workEnv, registry = Some(registry)).execute(flows(name))(using ctx)

    // Before any upstream run, dependent flows are skipped entirely
    run("Downstream").stageResults.map(_.state) shouldBe List(StageState.Skipped)

    run("Upstream").isSuccess shouldBe true

    // depends on: runs only after the upstream flow succeeded
    run("Downstream").stageResults.map(_.state) shouldBe List(StageState.Success)
    // if Upstream.failed: upstream succeeded, so the recovery flow is skipped
    run("Recovery").stageResults.map(_.state) shouldBe List(StageState.Skipped)
    // if Upstream.done: upstream reached a terminal state, so cleanup runs
    run("Cleanup").stageResults.map(_.state) shouldBe List(StageState.Success)
    // depends on a flow that never ran
    run("Orphan").stageResults.map(_.state) shouldBe List(StageState.Skipped)

    // Dependency-skipped runs are recorded with the skipped state
    registry.latestRunOf("Orphan").get.state shouldBe FlowRunRecord.STATE_SKIPPED
  }

  test("run dependent flows by the terminal state of the upstream run, as the docs list") {
    val (flows, ctx) = compileFlows("""flow StateUpstream = { stage src = from [[1]] as t(id) }
        |flow OnSuccess depends on StateUpstream = { stage s = from [[1]] as t(id) }
        |flow OnFailed if StateUpstream.failed = { stage s = from [[1]] as t(id) }
        |flow OnDone if StateUpstream.done = { stage s = from [[1]] as t(id) }
        |""".stripMargin)
    def ranAfter(state: String): List[String] =
      val registry = FlowRunRegistry(java.nio.file.Files.createTempDirectory("wv-flow-states"))
      val now      = System.currentTimeMillis()
      registry.save(FlowRunRecord(s"run_${state}", "StateUpstream", state, now, Some(now), Nil))
      List("OnSuccess", "OnFailed", "OnDone").filter { name =>
        FlowExecutor(connector, workEnv, registry = Some(registry))
          .execute(flows(name))(using ctx)
          .stageResults
          .forall(_.state == StageState.Success)
      }
    ranAfter("success") shouldBe List("OnSuccess", "OnDone")
    ranAfter("failed") shouldBe List("OnFailed", "OnDone")
    ranAfter("skipped") shouldBe List("OnDone")
    ranAfter("cancelled") shouldBe List("OnDone")
  }

  test("run a dependent flow once for each success of its upstream flow") {
    val registry = FlowRunRegistry(java.nio.file.Files.createTempDirectory("wv-flow-new-success"))
    val (flows, ctx) = compileFlows("""flow FreshUpstream = { stage src = from [[1]] as t(id) }
        |flow FreshReport depends on FreshUpstream = { stage s = from [[1]] as t(id) }
        |""".stripMargin)
    def run(name: String, isBackfill: Boolean = false): StageState =
      // Runs that start or end in the same millisecond have no order
      Thread.sleep(2)
      FlowExecutor(connector, workEnv, registry = Some(registry), rerunsOnSameUpstream = isBackfill)
        .execute(flows(name))(using ctx)
        .stageResults
        .head
        .state
    def upstreamEndsAs(state: String): Unit =
      Thread.sleep(2)
      val now = System.currentTimeMillis()
      registry.save(FlowRunRecord(s"up_${now}", "FreshUpstream", state, now, Some(now)))

    run("FreshUpstream") shouldBe StageState.Success
    run("FreshReport") shouldBe StageState.Success
    run("FreshReport") shouldBe StageState.Skipped
    // A backfill runs each of its windows
    run("FreshReport", isBackfill = true) shouldBe StageState.Success
    run("FreshReport", isBackfill = true) shouldBe StageState.Success

    // The skipped run uses up no success, and skipped upstream runs hide none
    upstreamEndsAs(FlowRunRecord.STATE_SKIPPED)
    run("FreshReport") shouldBe StageState.Skipped
    run("FreshUpstream") shouldBe StageState.Success
    upstreamEndsAs(FlowRunRecord.STATE_SKIPPED)
    run("FreshReport") shouldBe StageState.Success

    // A success is of no use once a later run failed
    run("FreshUpstream") shouldBe StageState.Success
    upstreamEndsAs(FlowRunRecord.STATE_FAILED)
    run("FreshReport") shouldBe StageState.Skipped
    run("FreshReport", isBackfill = true) shouldBe StageState.Skipped
  }

  test("run a dependent flow again when its upstream succeeded between a failure and the resume") {
    val registry     = FlowRunRegistry(java.nio.file.Files.createTempDirectory("wv-flow-resumed"))
    val (flows, ctx) = compileFlows("""flow ResumeUpstream = { stage src = from [[1]] as t(id) }
        |flow ResumeReport depends on ResumeUpstream = {
        |  stage input = from [[1]] as t(id)
        |  stage report = from input | join resume_report_input as r on input.id = r.id | select input.id
        |}
        |""".stripMargin)
    def run(name: String, resumeFrom: Option[FlowRunRecord] = None): FlowExecutionResult =
      Thread.sleep(2)
      FlowExecutor(connector, workEnv, registry = Some(registry)).execute(
        flows(name),
        resumeFrom = resumeFrom
      )(using ctx)
    run("ResumeUpstream").isSuccess shouldBe true
    val failed = run("ResumeReport")
    failed.stageResults.map(_.state) shouldBe List(StageState.Success, StageState.Failed)
    run("ResumeUpstream").isSuccess shouldBe true

    connector.execute("create table resume_report_input as select 1 as id")
    try
      // Its first stage keeps the rows of before the second success
      run("ResumeReport", registry.get(failed.runId)).isSuccess shouldBe true
      run("ResumeReport").stageResults.map(_.state).distinct shouldBe List(StageState.Success)
      run("ResumeReport").stageResults.map(_.state).distinct shouldBe List(StageState.Skipped)
    finally
      connector.execute("drop table resume_report_input")
  }

  test("count a failed run of a dependent flow as a run, which a resume retries") {
    val registry = FlowRunRegistry(java.nio.file.Files.createTempDirectory("wv-flow-failed-run"))
    val (flows, ctx) = compileFlows("""flow RetryUpstream = { stage src = from [[1]] as t(id) }
        |flow RetryReport depends on RetryUpstream = { stage s = from retry_report_input }
        |""".stripMargin)
    def executor = FlowExecutor(connector, workEnv, registry = Some(registry))
    executor.execute(flows("RetryUpstream"))(using ctx).isSuccess shouldBe true
    Thread.sleep(2)
    val failed = executor.execute(flows("RetryReport"))(using ctx)
    failed.stageResults.map(_.state) shouldBe List(StageState.Failed)
    Thread.sleep(2)
    executor.execute(flows("RetryReport"))(using ctx).stageResults.map(_.state) shouldBe
      List(StageState.Skipped)

    connector.execute("create table retry_report_input as select 1 as id")
    try
      executor
        .execute(flows("RetryReport"), resumeFrom = registry.get(failed.runId))(using ctx)
        .stageResults
        .map(_.state) shouldBe List(StageState.Success)
    finally connector.execute("drop table retry_report_input")
  }

  test("treat a stale running record as failed in cross-flow dependency evaluation") {
    val registry     = FlowRunRegistry(java.nio.file.Files.createTempDirectory("wv-flow-reg"))
    val (flows, ctx) = compileFlows("""flow LeaseUpstream = {
        |  stage src = from [[1]] as t(id)
        |}
        |
        |flow LeaseRecovery if LeaseUpstream.failed = {
        |  stage alert = from [[1]] as t(id)
        |}""".stripMargin)

    def run(name: String): FlowExecutionResult =
      FlowExecutor(connector, workEnv, registry = Some(registry)).execute(flows(name))(using ctx)

    val now = System.currentTimeMillis()
    // The upstream flow is running and holds a live lease: the recovery flow does not fire
    registry.save(
      FlowRunRecord(
        "upstreamrun",
        "LeaseUpstream",
        FlowRunRecord.STATE_RUNNING,
        now,
        leaseExpiresAtMillis = Some(now + 60000)
      )
    )
    run("LeaseRecovery").stageResults.map(_.state) shouldBe List(StageState.Skipped)

    // The lease expired (the upstream process crashed): the phantom running record is observed
    // as failed, so the recovery flow fires instead of waiting forever
    registry.save(
      FlowRunRecord(
        "upstreamrun",
        "LeaseUpstream",
        FlowRunRecord.STATE_RUNNING,
        now,
        leaseExpiresAtMillis = Some(now - 10000)
      )
    )
    run("LeaseRecovery").stageResults.map(_.state) shouldBe List(StageState.Success)
  }

  test("maintain a liveness lease on the run record while running") {
    val registry = FlowRunRegistry(java.nio.file.Files.createTempDirectory("wv-flow-reg"))
    @volatile
    var leaseAtStart: Option[Long] = None
    @volatile
    var refreshedLease: Option[Long] = None
    val runner                       =
      new FlowStageRunner:
        override def run(stage: StageDef, targetTable: String)(using Context): Unit =
          def currentLease = registry.list().headOption.flatMap(_.leaseExpiresAtMillis)
          leaseAtStart = currentLease
          // The refresh interval is leaseTimeout / 3 = 50ms; wait until the timer extends the
          // lease beyond the value observed at stage start
          val deadline = System.currentTimeMillis() + 10000
          var current  = currentLease
          while current == leaseAtStart && System.currentTimeMillis() < deadline do
            Thread.sleep(20)
            current = currentLease
          refreshedLease = current

    val result = runFlow(
      """flow LeasedFlow = {
        |  stage src = from [[1]] as t(id)
        |}""".stripMargin,
      config = FlowExecutorConfig().withLeaseTimeoutMillis(150),
      stageRunner = Some(runner),
      registry = Some(registry)
    )
    result.isSuccess shouldBe true
    // The run record carried a lease from the very first snapshot, and the timer refreshed it
    leaseAtStart.isDefined shouldBe true
    (refreshedLease.get > leaseAtStart.get) shouldBe true
    // The terminal record carries no lease and is never considered stale
    val terminal = registry.get(result.runId).get
    terminal.leaseExpiresAtMillis shouldBe None
    terminal.isStaleAt(System.currentTimeMillis() + 1000000) shouldBe false
  }

  /**
    * Runs a flow of two stages, whose first one runs `body` with the store and the run. Returns the
    * store, the executed stages, and how the execution failed
    */
  private def runLosing(leaseTimeoutMillis: Long)(
      body: (FlowRunStore, FlowRunRecord) => Unit
  ): (FlowRunStore, List[String], Throwable) =
    val registry = FlowRunRegistry(java.nio.file.Files.createTempDirectory("wv-flow-reg"))
    val stages   = java.util.concurrent.ConcurrentLinkedQueue[String]()
    val runner   =
      new FlowStageRunner:
        override def run(stage: StageDef, targetTable: String)(using Context): Unit =
          stages.add(stage.name.name)
          body(registry, registry.list().head)
    val e = intercept[WvletLangException] {
      runFlow(
        """flow LostFlow = {
          |  stage src = from [[1]] as t(id)
          |  stage out = from src
          |}""".stripMargin,
        config = FlowExecutorConfig().withLeaseTimeoutMillis(leaseTimeoutMillis),
        stageRunner = Some(runner),
        registry = Some(registry)
      )
    }
    (registry, stages.toArray(Array.empty[String]).toList, e)

  /** Takes the run over once its lease has expired, as a sweep or a resume elsewhere does */
  private def takeOver(store: FlowRunStore, run: FlowRunRecord): Unit =
    var taken = false
    while !taken do
      // The process is paused for longer than its lease
      store.refreshLease(run.runId, run.owner, 1L)
      taken = store.start(
        run.copy(owner = Some("other"), startedAtMillis = 7L),
        store.get(run.runId)
      )

  test("start no more stages after another process took the run over") {
    val (store, stages, e) = runLosing(leaseTimeoutMillis = 60000)(takeOver)
    FlowExecutor.isRunLost(e) shouldBe true
    stages shouldBe List("src")
    val List(run) = store.list(): @unchecked
    run.owner shouldBe Some("other")
    run.startedAtMillis shouldBe 7L
    run.state shouldBe FlowRunRecord.STATE_RUNNING
  }

  test("stop a running stage once a lease refresh finds the run taken over") {
    val interrupted    = CountDownLatch(1)
    val (_, stages, e) =
      runLosing(leaseTimeoutMillis = 150) { (store, run) =>
        takeOver(store, run)
        try
          Thread.sleep(60000)
        catch
          case ie: InterruptedException =>
            interrupted.countDown()
            throw ie
      }
    FlowExecutor.isRunLost(e) shouldBe true
    interrupted.await(10, TimeUnit.SECONDS) shouldBe true
    stages shouldBe List("src")
  }

  test("don't bring back a run that was deleted while it executed") {
    val (store, stages, e) =
      runLosing(leaseTimeoutMillis = 60000)((store, run) => store.delete(run.runId))
    FlowExecutor.isRunLost(e) shouldBe true
    stages shouldBe List("src")
    store.list() shouldBe Nil
  }

  test("refuse to resume a run that another process resumed first") {
    val registry = FlowRunRegistry(java.nio.file.Files.createTempDirectory("wv-flow-reg"))
    val executed = java.util.concurrent.atomic.AtomicInteger()
    var fail     = true
    val runner   =
      new FlowStageRunner:
        override def run(stage: StageDef, targetTable: String)(using Context): Unit =
          executed.incrementAndGet()
          if fail then
            throw IllegalStateException("boom")
    val (flow, ctx) = compileFlow("""flow TwiceResumed = {
        |  stage src = from [[1]] as t(id)
        |}""".stripMargin)
    def execute(from: Option[FlowRunRecord]) =
      FlowExecutor(connector, workEnv, stageRunner = Some(runner), registry = Some(registry))
        .execute(flow, resumeFrom = from)(using ctx)
    val failed = registry.get(execute(None).runId)
    fail = false
    execute(failed).isSuccess shouldBe true
    val before = executed.get()
    FlowExecutor.isRunLost(intercept[WvletLangException](execute(failed))) shouldBe true
    executed.get() shouldBe before
    registry.list().map(_.state) shouldBe List(FlowRunRecord.STATE_SUCCESS)
  }

  test("resume a failed run reusing successful stage materializations") {
    val registry = FlowRunRegistry(java.nio.file.Files.createTempDirectory("wv-flow-reg"))
    val wv       =
      """flow ResumableFlow = {
        |  stage src = from [[1], [2]] as t(id)
        |  stage out = from src cross join __wv_resume_dep as d | select id
        |}""".stripMargin
    connector.execute("drop table if exists __wv_resume_dep")
    val first = runFlow(wv, registry = Some(registry))
    first.isSuccess shouldBe false
    first.stageResult("src").get.state shouldBe StageState.Success
    first.stageResult("out").get.state shouldBe StageState.Failed

    try
      // Create the dependency that was missing in the first run, and tag the recorded src
      // materialization so that re-execution of src would be detectable
      connector.execute("create or replace table __wv_resume_dep as select 10 as x")
      val srcTable = first.stageResult("src").get.table.get
      connector.execute(s"""insert into "${srcTable}" values (99)""")

      val record = registry.get(first.runId).get
      record.state shouldBe FlowRunRecord.STATE_FAILED
      val (flow, ctx) = compileFlow(wv)
      val resumed     =
        FlowExecutor(connector, workEnv, registry = Some(registry)).execute(
          flow,
          resumeFrom = Some(record)
        )(using ctx)
      resumed.runId shouldBe first.runId
      resumed.isSuccess shouldBe true
      resumed.stageResult("out").get.state shouldBe StageState.Success
      // out read the src table recorded in the first run (2 rows + 1 tagged row), proving
      // that the successful stage was reused instead of re-executed
      countStageRows(resumed, "out") shouldBe 3L
      registry.get(first.runId).get.state shouldBe FlowRunRecord.STATE_SUCCESS
    finally
      connector.execute("drop table if exists __wv_resume_dep")
  }

  test("cancel a run across processes via the registry cancel marker") {
    val registry     = FlowRunRegistry(java.nio.file.Files.createTempDirectory("wv-flow-reg"))
    val stageStarted = CountDownLatch(1)
    val runner       =
      new FlowStageRunner:
        override def run(stage: StageDef, targetTable: String)(using Context): Unit =
          stageStarted.countDown()
          Thread.sleep(30000)
    val (flow, ctx) = compileFlow("""flow MarkerCancelFlow = {
        |  stage slow = from [[1]] as t(id)
        |}""".stripMargin)
    val executor = FlowExecutor(
      connector,
      workEnv,
      config = FlowExecutorConfig(cancelPollIntervalMillis = 10L),
      stageRunner = Some(runner),
      registry = Some(registry)
    )
    // Simulate another process: locate the running record via the registry and place the
    // cancellation marker
    val canceller = Thread { () =>
      stageStarted.await(10, TimeUnit.SECONDS)
      var runId: Option[String] = None
      while runId.isEmpty do
        runId = registry.list().headOption.map(_.runId)
        if runId.isEmpty then
          Thread.sleep(10)
      registry.requestCancel(runId.get)
    }
    canceller.start()
    val result = executor.execute(flow)(using ctx)
    canceller.join()
    result.stageResults.map(_.state) shouldBe List(StageState.Cancelled)
    // Unlike a cancelled build, a cancelled flow has no error
    result.hasError shouldBe false
    registry.get(result.runId).get.state shouldBe FlowRunRecord.STATE_CANCELLED
    // The marker is cleared once the run reaches a terminal state
    registry.cancelRequested(result.runId) shouldBe false
  }

  test("resume a cancelled run from the tables of its stages on another connector") {
    val registry    = FlowRunRegistry(java.nio.file.Files.createTempDirectory("wv-flow-reg"))
    val (flow, ctx) = compileFlow("""flow CancelledElsewhereFlow = {
        |  stage a in other = from [[1], [2]] as t(id)
        |  stage b in other = from a | select id
        |}""".stripMargin)
    def executor(slots: StageSlots) = FlowExecutor(
      connector,
      workEnv,
      registry = Some(registry),
      engineResolver = Some(_ => connector),
      stageSlots = slots
    )
    val asked                        = java.util.concurrent.atomic.AtomicInteger()
    lazy val cancelled: FlowExecutor = executor { _ =>
      // The slot of b
      if asked.incrementAndGet() == 2 then
        cancelled.cancel()
        CountDownLatch(1).await()
      () => ()
    }
    val first  = cancelled.execute(flow)(using ctx)
    val record = registry.get(first.runId).get
    record.state shouldBe FlowRunRecord.STATE_CANCELLED
    first.stageResults.map(_.state) shouldBe List(StageState.Success, StageState.Cancelled)
    // Would tell another execution of a
    connector.execute(s"""insert into "${first.stageResult("a").get.table.get}" values (99)""")
    var rows    = 0L
    val resumed =
      executor { _ =>
        rows = countStageRows(first, "a")
        () => ()
      }.execute(flow, resumeFrom = Some(record))(using ctx)
    resumed.stageResults.map(_.state) shouldBe List(StageState.Success, StageState.Success)
    rows shouldBe 3L
  }

  test("record flow runs with the SQLite-backed store") {
    val store = SQLiteFlowRunStore(
      java.nio.file.Files.createTempDirectory("wv-flow-sqlite").resolve("registry.db")
    )
    try
      val result = runFlow(
        """flow SqliteRecordedFlow = {
          |  stage src = from [[1], [2]] as t(id)
          |  stage out = from src | select id
          |}""".stripMargin,
        registry = Some(store)
      )
      result.isSuccess shouldBe true
      val record = store.get(result.runId).get
      record.flowName shouldBe "SqliteRecordedFlow"
      record.state shouldBe FlowRunRecord.STATE_SUCCESS
      record.stages.map(_.state).distinct shouldBe List("success")
      store.latestRunOf("SqliteRecordedFlow").get.runId shouldBe result.runId
    finally
      store.close()
  }

  test("enforce the flow-level concurrency limit through the run store") {
    val registry = FlowRunRegistry(java.nio.file.Files.createTempDirectory("wv-flow-reg"))
    val wv       =
      """flow LimitedFlow with { concurrency: 1 } = {
        |  stage src = from [[1]] as t(id)
        |}""".stripMargin
    val (flow, ctx) = compileFlow(wv)

    val started        = CountDownLatch(1)
    val release        = CountDownLatch(1)
    val blockingRunner =
      new FlowStageRunner:
        override def run(stage: StageDef, targetTable: String)(using Context): Unit =
          started.countDown()
          release.await(30, TimeUnit.SECONDS)

    // Hold the single run slot with a long-running first run
    @volatile
    var firstResult: Option[FlowExecutionResult] = None
    val firstRun                                 = Thread { () =>
      firstResult = Some(
        FlowExecutor(
          connector,
          workEnv,
          stageRunner = Some(blockingRunner),
          registry = Some(registry)
        ).execute(flow)(using ctx)
      )
    }
    firstRun.start()
    started.await(10, TimeUnit.SECONDS) shouldBe true

    // A second run of the same flow cannot claim a slot and is recorded as skipped
    val second =
      FlowExecutor(connector, workEnv, registry = Some(registry)).execute(flow)(using ctx)
    second.stageResults.map(_.state) shouldBe List(StageState.Skipped)
    registry.get(second.runId).get.state shouldBe FlowRunRecord.STATE_SKIPPED

    release.countDown()
    firstRun.join(30000)
    firstResult.get.isSuccess shouldBe true

    // Once the first run finished, the slot is free again
    val third = FlowExecutor(connector, workEnv, registry = Some(registry)).execute(flow)(using ctx)
    third.isSuccess shouldBe true
  }

  test("claim a run slot when resuming a run that was cancelled in its wait for one") {
    val registry    = FlowRunRegistry(java.nio.file.Files.createTempDirectory("wv-flow-reg"))
    val sink        = RecordingSink()
    val (flow, ctx) = compileFlow("""flow WaitingFlow with {
        |  concurrency: 1
        |  on_finish: activate('test_notify')
        |} = {
        |  stage src = from [[1]] as t(id)
        |}""".stripMargin)
    val started = CountDownLatch(1)
    val release = CountDownLatch(1)
    val runner  =
      new FlowStageRunner:
        override def run(stage: StageDef, targetTable: String)(using Context): Unit =
          started.countDown()
          release.await(30, TimeUnit.SECONDS)
    val firstRun = Thread { () =>
      FlowExecutor(
        connector,
        workEnv,
        stageRunner = Some(runner),
        registry = Some(registry),
        activationSinks = List(sink)
      ).execute(flow)(using ctx)
      ()
    }
    firstRun.start()
    started.await(10, TimeUnit.SECONDS) shouldBe true

    val waiting = FlowExecutor(
      connector,
      workEnv,
      registry = Some(registry),
      activationSinks = List(sink),
      waitForRunSlot = true
    )
    waiting.cancel()
    val cancelled = registry.get(waiting.execute(flow)(using ctx).runId).get
    cancelled.state shouldBe FlowRunRecord.STATE_CANCELLED
    sink.requests.map(_._2).toList shouldBe List(List("src:cancelled"))

    // A run that is skipped at the limit never ran, so it tells nothing
    FlowExecutor(connector, workEnv, registry = Some(registry), activationSinks = List(sink))
      .execute(flow)(using ctx)
      .stageResults
      .map(_.state) shouldBe List(StageState.Skipped)
    sink.requests.size shouldBe 1

    def resume() =
      FlowExecutor(connector, workEnv, registry = Some(registry), activationSinks = List(sink))
        .execute(flow, resumeFrom = Some(cancelled))(using ctx)
    val e = intercept[WvletLangException](resume())
    e.statusCode shouldBe StatusCode.RESOURCE_EXHAUSTED
    // It can still be resumed
    registry.get(cancelled.runId) shouldBe Some(cancelled)

    release.countDown()
    firstRun.join(30000)
    resume().isSuccess shouldBe true
  }

  test("limit, cancel, and resume runs across processes that share an object store") {
    val objects                 = MemoryObjectStore()
    def openStore: FlowRunStore = LogFlowRunStore(ObjectLogStorage(objects, "s3://bucket/runs"))
    val (flow, ctx)             = compileFlow("""flow SharedFlow with { concurrency: 1 } = {
        |  stage src = from [[1]] as t(id)
        |}""".stripMargin)
    val started        = CountDownLatch(1)
    val blockingRunner =
      new FlowStageRunner:
        override def run(stage: StageDef, targetTable: String)(using Context): Unit =
          started.countDown()
          CountDownLatch(1).await(30, TimeUnit.SECONDS)

    @volatile
    var firstResult: Option[FlowExecutionResult] = None
    val firstRun                                 = Thread { () =>
      firstResult = Some(
        FlowExecutor(
          connector,
          workEnv,
          FlowExecutorConfig().withCancelPollIntervalMillis(20),
          stageRunner = Some(blockingRunner),
          registry = Some(openStore)
        ).execute(flow)(using ctx)
      )
    }
    firstRun.start()
    started.await(10, TimeUnit.SECONDS) shouldBe true

    val other  = openStore
    val second = FlowExecutor(connector, workEnv, registry = Some(other)).execute(flow)(using ctx)
    second.stageResults.map(_.state) shouldBe List(StageState.Skipped)

    val runId = other.list().find(!_.isTerminal).map(_.runId).getOrElse(fail("no running run"))
    other.requestCancel(runId)
    firstRun.join(30000)
    firstResult.get.runId shouldBe runId
    val cancelled = other.get(runId).get
    cancelled.state shouldBe FlowRunRecord.STATE_CANCELLED
    other.cancelRequested(runId) shouldBe false

    val resumed =
      FlowExecutor(connector, workEnv, registry = Some(other)).execute(
        flow,
        resumeFrom = Some(cancelled)
      )(using ctx)
    resumed.isSuccess shouldBe true
    openStore.get(runId).get.state shouldBe FlowRunRecord.STATE_SUCCESS
  }

  test("fail an attempt that stops heartbeating and retry it") {
    val blocked = CountDownLatch(1)
    val delays  = ListBuffer.empty[Long]
    val runner  =
      new FlowStageRunner:
        override def run(stage: StageDef, targetTable: String)(using Context): Unit = ()
        override def runWithHeartbeat(stage: StageDef, targetTable: String, heartbeat: () => Unit)(
            using Context
        ): Unit =
          heartbeat()
          // Stop heartbeating: the attempt blocks until the stall detector interrupts it
          blocked.await()
    val result = runFlow(
      """flow StalledFlow = {
        |  stage stuck with {
        |    heartbeat: 100ms
        |    retries: 1
        |    retry_delay: 1ms
        |  } = from [[1]] as t(id)
        |}""".stripMargin,
      stageRunner = Some(runner),
      retryScheduler = Some { (delay, action) =>
        delays += delay
        action()
      }
    )
    val stuck = result.stageResult("stuck").get
    stuck.state shouldBe StageState.Failed
    stuck.attempts shouldBe 2
    stuck.error.get.getMessage shouldContain "no heartbeat"
  }

  test("keep attempts alive while they heartbeat") {
    val runner =
      new FlowStageRunner:
        override def run(stage: StageDef, targetTable: String)(using Context): Unit = ()
        override def runWithHeartbeat(stage: StageDef, targetTable: String, heartbeat: () => Unit)(
            using Context
        ): Unit =
          // Run well past the heartbeat interval, but report liveness frequently
          (1 to 12).foreach { _ =>
            Thread.sleep(50)
            heartbeat()
          }
    val result = runFlow(
      """flow BeatingFlow = {
        |  stage steady with { heartbeat: 300ms } = from [[1]] as t(id)
        |}""".stripMargin,
      stageRunner = Some(runner)
    )
    result.stageResult("steady").get.state shouldBe StageState.Success
  }

  test("treat waits and executing SQL statements as alive under a heartbeat config") {
    // The intentional wait exceeds the heartbeat interval; the sliced sleep and the
    // statement-level liveness of the materializing SQL keep the attempt alive
    val result = runFlow("""flow WaitingHeartbeatFlow = {
        |  stage delayed with { heartbeat: 100ms } = from [[1], [2]] as t(id) | wait('400 ms')
        |}""".stripMargin)
    result.stageResult("delayed").get.state shouldBe StageState.Success
    countStageRows(result, "delayed") shouldBe 2L
  }

  test("treat a slow delivery to a sink as alive under a heartbeat config") {
    val calls = java.util.concurrent.atomic.AtomicInteger()
    val sink  =
      new ActivationSink:
        override def name: String                               = "slow_sink"
        override def activate(request: ActivationRequest): Unit =
          calls.incrementAndGet()
          Thread.sleep(600)
    val (flow, ctx) = compileFlow("""flow SlowSinkFlow = {
        |  stage send with { heartbeat: 100ms, retries: 1, retry_delay: 1ms } = from [[1]] as t(id) | activate('slow_sink')
        |}""".stripMargin)
    val result =
      FlowExecutor(connector, workEnv, activationSinks = List(sink)).execute(flow)(using ctx)
    result.stageResult("send").get.state shouldBe StageState.Success
    calls.get shouldBe 1
  }

  test("stop asking the store about a run that it couldn't start") {
    val folder = java.nio.file.Files.createTempDirectory("wv-flow-reg")
    val asked  = java.util.concurrent.atomic.AtomicInteger()
    val store  =
      new FileFlowRunStore(folder.toString):
        override def start(record: FlowRunRecord, seen: Option[FlowRunRecord]): Boolean =
          throw IllegalStateException("disk full")
        override def cancelRequested(runId: String): Boolean =
          asked.incrementAndGet()
          false
    val e = intercept[IllegalStateException] {
      runFlow(
        "flow UnrecordedFlow = {\n  stage a = from [[1]] as t(id)\n}",
        config = FlowExecutorConfig(cancelPollIntervalMillis = 5L),
        registry = Some(store)
      )
    }
    e.getMessage shouldBe "disk full"
    // A check that was running may still end
    Thread.sleep(100)
    val before = asked.get
    Thread.sleep(200)
    asked.get shouldBe before
  }

  test("deliver activated stage outputs to a matching sink with parameters") {
    val requests = ListBuffer.empty[ActivationRequest]
    val sink     =
      new ActivationSink:
        override def name: String                               = "collector"
        override def activate(request: ActivationRequest): Unit = requests += request
    val (flow, ctx) = compileFlow("""flow SinkFlow = {
        |  stage src = from [[1], [2]] as t(id)
        |  stage send = from src | activate('collector', channel: 'sales', batch: 10)
        |}""".stripMargin)
    val result =
      FlowExecutor(connector, workEnv, activationSinks = List(sink)).execute(flow)(using ctx)
    result.isSuccess shouldBe true
    requests.size shouldBe 1
    val r = requests.head
    r.target shouldBe "collector"
    r.stageName shouldBe "send"
    r.params shouldBe Map("channel" -> "sales", "batch" -> "10")
    // The sink receives the materialized run-scoped table of the activating stage
    countRows(r.table) shouldBe 2L
  }

  test("export activated stage outputs with the built-in file sink") {
    val out    = java.nio.file.Files.createTempDirectory("wv-activate").resolve("out.csv")
    val result = runFlow(s"""flow ExportFlow = {
        |  stage src = from [[1, 'a'], [2, 'b']] as t(id, name)
        |  stage export = from src | activate('file', path: '${out}')
        |}""".stripMargin)
    result.isSuccess shouldBe true
    val lines = java.nio.file.Files.readAllLines(out)
    lines.size shouldBe 3
    lines.get(0) shouldBe "id,name"
  }

  /** Start a local HTTP server for webhook tests, passing its port to the body */
  private def withHttpServer(status: Int, received: ListBuffer[(String, String)])(
      body: Int => Unit
  ): Unit =
    val server = com
      .sun
      .net
      .httpserver
      .HttpServer
      .create(java.net.InetSocketAddress("localhost", 0), 0)
    server.createContext(
      "/hook",
      exchange =>
        val requestBody = String(
          exchange.getRequestBody.readAllBytes(),
          java.nio.charset.StandardCharsets.UTF_8
        )
        received.synchronized {
          received += exchange.getRequestHeaders.getFirst("Content-Type") -> requestBody
        }
        exchange.sendResponseHeaders(status, -1)
        exchange.close()
    )
    server.start()
    try body(server.getAddress.getPort)
    finally server.stop(0)

  test("post activated stage outputs to a webhook as a JSON array") {
    val received = ListBuffer.empty[(String, String)]
    withHttpServer(status = 200, received) { port =>
      val result = runFlow(s"""flow WebhookFlow = {
          |  stage src = from [[1, 'a'], [2, 'b']] as t(id, name)
          |  stage send = from src | activate('webhook', url: 'http://localhost:${port}/hook')
          |}""".stripMargin)
      result.isSuccess shouldBe true
      received.size shouldBe 1
      val (contentType, body) = received.head
      contentType shouldBe "application/json"
      body shouldContain "\"id\":1"
      body shouldContain "\"name\":\"a\""
      body shouldContain "\"id\":2"
      body.startsWith("[") shouldBe true
      body.endsWith("]") shouldBe true
    }
  }

  test("post newline-delimited rows to a webhook with the ndjson format") {
    val received = ListBuffer.empty[(String, String)]
    withHttpServer(status = 200, received) { port =>
      val result = runFlow(s"""flow NdjsonWebhookFlow = {
          |  stage src = from [[1], [2], [3]] as t(id)
          |  stage send = from src |
          |    activate('webhook', url: 'http://localhost:${port}/hook', format: 'ndjson', max_rows: 2)
          |}""".stripMargin)
      result.isSuccess shouldBe true
      val (contentType, body) = received.head
      contentType shouldBe "application/x-ndjson"
      // max_rows bounds the batch: only the first two rows are delivered
      body.trim.linesIterator.size shouldBe 2
    }
  }

  test("fail the stage when the webhook responds with an error status") {
    val received = ListBuffer.empty[(String, String)]
    withHttpServer(status = 500, received) { port =>
      val result = runFlow(s"""flow BrokenWebhookFlow = {
          |  stage send = from [[1]] as t(id) |
          |    activate('webhook', url: 'http://localhost:${port}/hook')
          |}""".stripMargin)
      result.isSuccess shouldBe false
      val send = result.stageResult("send").get
      send.state shouldBe StageState.Failed
      send.error.get.getMessage shouldContain "status 500"
    }
  }

  test("say which webhook can't be reached") {
    val result = runFlow("""flow UnreachableWebhookFlow = {
        |  stage send = from [[1]] as t(id) | activate('webhook', url: 'http://localhost:1/hook')
        |}""".stripMargin)
    result.stageResult("send").get.error.get.getMessage shouldContain
      "Can't reach http://localhost:1/hook"
  }

  test("require a url parameter for the webhook sink") {
    val result = runFlow("""flow UrllessWebhookFlow = {
        |  stage send = from [[1]] as t(id) | activate('webhook')
        |}""".stripMargin)
    result.isSuccess shouldBe false
    result.stageResult("send").get.error.get.getMessage shouldContain "requires a url"
  }

  test("fail and retry a stage whose activation sink fails") {
    var calls = 0
    val sink  =
      new ActivationSink:
        override def name: String                               = "flaky_sink"
        override def activate(request: ActivationRequest): Unit =
          calls += 1
          throw IllegalStateException("sink unavailable")
    val (flow, ctx) = compileFlow("""flow SinkFailFlow = {
        |  stage send with { retries: 1, retry_delay: 1ms } = from [[1]] as t(id) | activate('flaky_sink')
        |}""".stripMargin)
    val result =
      FlowExecutor(
        connector,
        workEnv,
        activationSinks = List(sink),
        retryScheduler = Some((_, action) => action())
      ).execute(flow)(using ctx)
    val send = result.stageResult("send").get
    send.state shouldBe StageState.Failed
    send.attempts shouldBe 2
    send.error.get.getMessage shouldContain "sink unavailable"
    calls shouldBe 2
  }

  test("compute retry delays for backoff strategies") {
    val base = StageExecutionConfig(retryDelayMillis = 100L)
    base.withBackoff("constant").retryDelayFor(1) shouldBe 100L
    base.withBackoff("constant").retryDelayFor(3) shouldBe 100L
    base.withBackoff("linear").retryDelayFor(1) shouldBe 100L
    base.withBackoff("linear").retryDelayFor(3) shouldBe 300L
    base.retryDelayFor(1) shouldBe 100L
    base.retryDelayFor(2) shouldBe 200L
    base.retryDelayFor(4) shouldBe 800L
    base.withMaxRetryDelayMillis(150L).retryDelayFor(4) shouldBe 150L
  }

  // --- Runtime flow parameters ---

  private def namedArg(name: String, value: Expression): FunctionArg = FunctionArg(
    Some(Name.termName(name)),
    value,
    isDistinct = false,
    Nil,
    Span.NoSpan
  )

  private def positionalArg(value: Expression): FunctionArg = FunctionArg(
    None,
    value,
    isDistinct = false,
    Nil,
    Span.NoSpan
  )

  private def str(v: String): Expression = SingleQuoteString(v, Span.NoSpan)
  private def num(v: Long): Expression   = LongLiteral(v, v.toString, Span.NoSpan)

  private val paramFlow =
    """flow ParamFlow(target_name: string, min_id: int = 1) = {
      |  stage src = from [[1, 'a'], [2, 'b'], [3, 'a']] as t(id, name)
      |  stage filtered = from src | where name = target_name and id >= min_id
      |}""".stripMargin

  test("bind named flow arguments and fill unbound parameters with defaults") {
    val result = runFlow(paramFlow, args = List(namedArg("target_name", str("a"))))
    result.isSuccess shouldBe true
    countStageRows(result, "filtered") shouldBe 2L
  }

  test("bind positional flow arguments") {
    val result = runFlow(paramFlow, args = List(positionalArg(str("a")), positionalArg(num(3))))
    result.isSuccess shouldBe true
    countStageRows(result, "filtered") shouldBe 1L
  }

  test("fail before any stage runs when a required flow parameter is missing") {
    val e = intercept[WvletLangException] {
      runFlow(paramFlow)
    }
    e.statusCode shouldBe StatusCode.INVALID_ARGUMENT
    e.getMessage shouldContain "target_name"
  }

  test("fail on an unknown flow argument name") {
    val e = intercept[WvletLangException] {
      runFlow(
        paramFlow,
        args = List(namedArg("target_name", str("a")), namedArg("no_such_param", str("x")))
      )
    }
    e.statusCode shouldBe StatusCode.INVALID_ARGUMENT
    e.getMessage shouldContain "no_such_param"
  }

  test("fail on a mistyped flow argument") {
    val e = intercept[WvletLangException] {
      runFlow(paramFlow, args = List(namedArg("target_name", num(1))))
    }
    e.statusCode shouldBe StatusCode.INVALID_ARGUMENT
    e.getMessage shouldContain "expects string"
  }

  test("record the resolved arguments and logical run time on the run record") {
    val registry = FlowRunRegistry(java.nio.file.Files.createTempDirectory("wv-flow-reg"))
    val runTime  = java.time.ZonedDateTime.of(2026, 7, 1, 2, 30, 0, 0, java.time.ZoneId.of("UTC"))
    val result   = runFlow(
      paramFlow,
      registry = Some(registry),
      args = List(namedArg("target_name", str("a"))),
      runTime = Some(runTime)
    )
    result.isSuccess shouldBe true
    val record = registry.get(result.runId).get
    // The record captures the resolved bindings after defaults, rendered as wvlet literals
    record.args shouldBe Map("target_name" -> "'a'", "min_id" -> "1")
    record.runTimeMillis shouldBe Some(runTime.toInstant.toEpochMilli)
    record.flowCallForm shouldBe "ParamFlow(min_id = 1, target_name = 'a')"
  }

  test("resume a parameterized flow re-binding its recorded arguments and run time") {
    val registry = FlowRunRegistry(java.nio.file.Files.createTempDirectory("wv-flow-reg"))
    val wv       =
      """flow ResumeParamFlow(target_name: string, above: int = -1) with {
        |  timezone: 'UTC'
        |} = {
        |  stage src = from [[1, 'a'], [2, 'b'], [3, 'a']] as t(id, name)
        |  stage out = from src cross join __wv_resume_param_dep as d
        |    | where name = target_name and id > above
        |    | select id, run_date as rd
        |}""".stripMargin
    connector.execute("drop table if exists __wv_resume_param_dep")
    val originalRunTime = java
      .time
      .ZonedDateTime
      .of(2020, 6, 15, 0, 0, 0, 0, java.time.ZoneId.of("UTC"))
    val first = runFlow(
      wv,
      registry = Some(registry),
      args = List(namedArg("target_name", str("a"))),
      runTime = Some(originalRunTime)
    )
    first.isSuccess shouldBe false
    first.stageResult("out").get.state shouldBe StageState.Failed

    try
      connector.execute("create or replace table __wv_resume_param_dep as select 10 as x")
      val record = registry.get(first.runId).get
      record.args shouldBe Map("target_name" -> "'a'", "above" -> "-1")

      // Resume passes no arguments and no run time: both are re-bound from the record
      val (flow, ctx) = compileFlow(wv)
      val resumed     =
        FlowExecutor(connector, workEnv, registry = Some(registry)).execute(
          flow,
          resumeFrom = Some(record)
        )(using ctx)
      resumed.runId shouldBe first.runId
      resumed.isSuccess shouldBe true
      // The original argument filtered the rows, and the original run_date was substituted
      // instead of today's wall clock
      val table = resumed.stageResult("out").flatMap(_.table).get
      val rows  =
        connector.runQuery(s"""select count(*), min(cast(rd as varchar)) from "${table}"""") { rs =>
          rs.next()
          (rs.getLong(1), rs.getString(2))
        }
      rows._1 shouldBe 2L
      rows._2 shouldBe "2020-06-15"
    finally
      connector.execute("drop table if exists __wv_resume_param_dep")
  }

  test("substitute parameters into route predicates") {
    // Note: the parameter is written on the left of the comparison because a route condition
    // ending with a bare identifier would parse `<identifier> -> <target>` as a lambda
    val result = runFlow(
      """flow RouteParamFlow(adult_age: int) = {
        |  stage src = from [[1, 25], [2, 15], [3, 40]] as t(id, age)
        |  stage gate = from src | route {
        |    case adult_age <= _.age -> adult
        |    else -> minor
        |  }
        |  stage adult = from gate | select id
        |  stage minor = from gate | select id
        |}""".stripMargin,
      args = List(namedArg("adult_age", num(18)))
    )
    result.isSuccess shouldBe true
    countStageRows(result, "adult") shouldBe 2L
    countStageRows(result, "minor") shouldBe 1L
  }

  // --- Event sensors (wait until) ---

  test("wait until the sensor condition holds before materializing the stage") {
    connector.execute("drop table if exists __wv_sensor_dep")
    connector.execute("create table __wv_sensor_dep as select 1 as x limit 0")
    try
      // Satisfy the sensor condition from another thread while the flow is polling
      val feeder = Thread(
        new Runnable:
          override def run(): Unit =
            Thread.sleep(300)
            connector.execute("insert into __wv_sensor_dep values (10), (0)")
      )
      feeder.setDaemon(true)
      feeder.start()

      val startedAt = System.currentTimeMillis()
      val result    = runFlow("""flow SensorFlow = {
          |  stage gate with { poll_interval: 20ms } = from __wv_sensor_dep | wait until _.x > 5
          |  stage out = from gate | select x
          |}""".stripMargin)
      result.isSuccess shouldBe true
      // The sensor really waited for the feeder instead of proceeding immediately
      (System.currentTimeMillis() - startedAt) >= 300 shouldBe true
      // The gate materialized all input rows; the sensor only gates, it does not filter
      countStageRows(result, "gate") shouldBe 2L
      countStageRows(result, "out") shouldBe 2L
    finally
      connector.execute("drop table if exists __wv_sensor_dep")
  }

  test("surface sensor liveness on the run record while a stage is waiting") {
    connector.execute("drop table if exists __wv_sensor_live")
    connector.execute("create table __wv_sensor_live as select 1 as x limit 0")
    try
      val registry = FlowRunRegistry(java.nio.file.Files.createTempDirectory("wv-flow-sensor"))
      // Observe the persisted snapshot while the sensor polls, then satisfy the condition
      @volatile
      var observed: Option[StageRunRecord] = None
      val feeder                           = Thread(
        new Runnable:
          override def run(): Unit =
            val deadline = System.currentTimeMillis() + 10000
            while observed.isEmpty && System.currentTimeMillis() < deadline do
              registry
                .list()
                .headOption
                .flatMap(_.stages.find(_.name == "gate"))
                .filter(_.waitingSinceMillis.isDefined)
                .foreach(s => observed = Some(s))
              Thread.sleep(10)
            connector.execute("insert into __wv_sensor_live values (10)")
      )
      feeder.setDaemon(true)
      feeder.start()
      val result = runFlow(
        """flow SensorLivenessFlow = {
          |  stage gate with { poll_interval: 20ms } = from __wv_sensor_live | wait until _.x > 5
          |}""".stripMargin,
        registry = Some(registry)
      )
      feeder.join()
      result.isSuccess shouldBe true
      // While polling, the persisted snapshot carried the waiting markers of the running stage
      val waiting = observed.getOrElse(fail("No waiting snapshot was observed"))
      waiting.state shouldBe "running"
      waiting.waitingSinceMillis.isDefined shouldBe true
      waiting.lastPollAtMillis.isDefined shouldBe true
      // The terminal record no longer reports the stage as waiting
      val finalStage = registry.get(result.runId).get.stages.find(_.name == "gate").get
      finalStage.state shouldBe "success"
      finalStage.waitingSinceMillis shouldBe None
      finalStage.lastPollAtMillis shouldBe None
    finally
      connector.execute("drop table if exists __wv_sensor_live")
    end try
  }

  test("fail a sensor stage when its timeout expires before the condition holds") {
    connector.execute("drop table if exists __wv_sensor_empty")
    connector.execute("create table __wv_sensor_empty as select 1 as x limit 0")
    try
      val result = runFlow("""flow SensorTimeoutFlow = {
          |  stage gate with {
          |    poll_interval: 10ms
          |    timeout: 150ms
          |  } = from __wv_sensor_empty | wait until _.x > 0
          |  stage out = from gate | select x
          |}""".stripMargin)
      result.isSuccess shouldBe false
      // The timed-out sensor follows the stage's regular failure policy (no retries here)
      result.stageResult("gate").get.state shouldBe StageState.Failed
      result.stageResult("out").get.state shouldBe StageState.Skipped
    finally
      connector.execute("drop table if exists __wv_sensor_empty")
  }

  test("wait until an aggregate sensor condition holds") {
    // Aggregate conditions are phrased by aggregating in the pipeline before the sensor
    val result = runFlow("""flow AggSensorFlow = {
        |  stage src = from [[1], [2], [3]] as t(id)
        |  stage gate = from src | select count(*) as cnt | wait until _.cnt > 2
        |}""".stripMargin)
    result.isSuccess shouldBe true
    countStageRows(result, "gate") shouldBe 1L
  }

  test("poll a sensor over an upstream stage") {
    // The sensor input references a stage, which resolves to its run-scoped table; the
    // condition holds immediately, so the flow completes without external help
    val result = runFlow("""flow StageSensorFlow = {
        |  stage src = from [[1, 'ready'], [2, 'ready']] as t(id, status)
        |  stage gate = from src | wait until _.status = 'ready'
        |}""".stripMargin)
    result.isSuccess shouldBe true
    countStageRows(result, "gate") shouldBe 2L
  }

  test("call methods on the input columns in a sensor condition") {
    val result = runFlow("""flow SensorMethodFlow = {
        |  stage src = from [[1, 'ab'], [2, 'cd']] as t(id, s)
        |  stage gate with { poll_interval: 20ms, timeout: 20s } = from src | wait until _.s.upper = 'AB'
        |  stage bare with { poll_interval: 20ms, timeout: 20s } = from src | wait until s.upper.length = 2
        |}""".stripMargin)
    result.getAllErrors.map(_.getMessage) shouldBe Nil
    countStageRows(result, "gate") shouldBe 2L
    countStageRows(result, "bare") shouldBe 2L
  }

  test("call methods on the input columns in route cases") {
    val result = runFlow("""flow RouteMethodFlow = {
        |  stage src = from [[1, 'ab'], [2, 'cd'], [3, 'ab']] as t(id, s)
        |  stage gate = from src | route {
        |    case _.s.upper = 'AB' -> hit
        |    else -> miss
        |  }
        |  stage hit = from gate | select id
        |  stage miss = from gate | select id
        |}""".stripMargin)
    result.getAllErrors.map(_.getMessage) shouldBe Nil
    countStageRows(result, "hit") shouldBe 2L
    countStageRows(result, "miss") shouldBe 1L
  }

  test("read a flow parameter, not the function of the same name") {
    val result = runFlow(
      """flow ParamNamedLikeFunctionFlow(rank: int) = {
        |  stage src = from [[1], [2], [3]] as t(id)
        |  stage filtered = from src | where id > rank
        |  stage gate with { poll_interval: 20ms, timeout: 5s } = from src | wait until _.id = rank
        |  stage split = from src | route {
        |    case rank < _.id -> hit
        |    else -> miss
        |  }
        |  stage hit = from split
        |  stage miss = from split
        |}""".stripMargin,
      args = List(namedArg("rank", LongLiteral(1L, "1", Span.NoSpan)))
    )
    result.getAllErrors.map(_.getMessage) shouldBe Nil
    countStageRows(result, "filtered") shouldBe 2L
    countStageRows(result, "hit") shouldBe 2L
    countStageRows(result, "miss") shouldBe 1L
  }

  // --- Implicit run_time / run_date bindings ---

  private val utcRunTime = java
    .time
    .ZonedDateTime
    .of(2026, 7, 3, 4, 5, 0, 0, java.time.ZoneId.of("UTC"))

  test("bind the implicit run_date of the run") {
    val result = runFlow(
      """flow RunDateFlow = {
        |  stage src = from [[1, '2026-07-03'], [2, '2026-07-04']] as t(id, d)
        |  stage filtered = from src | where d = run_date
        |}""".stripMargin,
      runTime = Some(utcRunTime)
    )
    result.isSuccess shouldBe true
    countStageRows(result, "filtered") shouldBe 1L
  }

  test("bind the implicit run_time as a timestamp") {
    val result = runFlow(
      """flow RunTimeFlow = {
        |  stage src = from [[1]] as t(id)
        |  stage stamped = from src | select id, ts = run_time
        |}""".stripMargin,
      runTime = Some(utcRunTime)
    )
    result.isSuccess shouldBe true
    val table = result.stageResult("stamped").flatMap(_.table).get
    val ts    =
      connector.runQuery(s"""select cast(ts as varchar) from "${table}"""") { rs =>
        rs.next()
        rs.getString(1)
      }
    ts shouldBe "2026-07-03 04:05:00"
  }

  test("prefer a declared flow parameter over the implicit run binding") {
    val result = runFlow(
      """flow ShadowedRunDateFlow(run_date: string) = {
        |  stage src = from [[1, '2026-07-03'], [2, '2026-07-04']] as t(id, d)
        |  stage filtered = from src | where d = run_date
        |}""".stripMargin,
      args = List(namedArg("run_date", str("2026-07-04"))),
      runTime = Some(utcRunTime)
    )
    result.isSuccess shouldBe true
    val table = result.stageResult("filtered").flatMap(_.table).get
    val id    =
      connector.runQuery(s"""select id from "${table}"""") { rs =>
        rs.next()
        rs.getLong(1)
      }
    id shouldBe 2L
  }

  // --- Flow notification hooks ---

  private class RecordingSink extends ActivationSink:
    val requests              = ListBuffer.empty[(ActivationRequest, List[String])]
    override def name: String = "test_notify"
    override def activate(request: ActivationRequest): Unit =
      val rows =
        connector.runQuery(s"""select stage, state from "${request.table}" order by stage""") {
          rs =>
            val b = ListBuffer.empty[String]
            while rs.next() do
              b += s"${rs.getString(1)}:${rs.getString(2)}"
            b.toList
        }
      requests += ((request, rows))

  test("fire on_failure hooks with the run summary") {
    val sink        = RecordingSink()
    val (flow, ctx) = compileFlow(
      """flow NotifyFailFlow with { on_failure: activate('test_notify', channel: 'ops') } = {
        |  stage broken = from nonexistent_table_xyz
        |  stage downstream = from broken | select *
        |}""".stripMargin
    )
    val result =
      FlowExecutor(connector, workEnv, activationSinks = List(sink)).execute(flow)(using ctx)
    result.hasError shouldBe true
    sink.requests.size shouldBe 1
    val (req, rows) = sink.requests.head
    req.params shouldBe Map("channel" -> "ops")
    req.stageName shouldBe "NotifyFailFlow"
    rows shouldBe List("broken:failed", "downstream:skipped")
  }

  test("send the state and the times of the run with each stage of the summary") {
    var rows = List.empty[List[String]]
    val sink =
      new ActivationSink:
        override def name: String                               = "test_notify"
        override def activate(request: ActivationRequest): Unit =
          rows =
            connector.runQuery(
              s"""select stage, state, run_state, strftime(run_time, '%Y-%m-%d %H:%M:%S'),
               |run_started_at <= run_finished_at, typeof(run_started_at)
               |from "${request.table}" order by stage""".stripMargin
            ) { rs =>
              val b = ListBuffer.empty[List[String]]
              while rs.next() do
                b += (1 to 6).map(rs.getString(_)).toList
              b.toList
            }
    val (flow, ctx) = compileFlow("""flow NotifyRunFlow with {
        |  timezone: 'Asia/Tokyo'
        |  on_finish: activate('test_notify')
        |} = {
        |  stage a_ok = from [[1]] as t(id)
        |  stage b_broken = from nonexistent_table_xyz
        |}""".stripMargin)
    FlowExecutor(connector, workEnv, activationSinks = List(sink)).execute(
      flow,
      runTime = Some(java.time.ZonedDateTime.parse("2026-07-01T02:00:00+09:00[Asia/Tokyo]"))
    )(using ctx)
    val run = List("failed", "2026-07-01 02:00:00", "true", "TIMESTAMP")
    rows shouldBe List(List("a_ok", "success") ++ run, List("b_broken", "failed") ++ run)
  }

  test("fire on_success hooks only for successful runs") {
    val sink        = RecordingSink()
    val (flow, ctx) = compileFlow("""flow NotifyOkFlow with {
        |  on_failure: activate('test_notify', kind: 'fail')
        |  on_success: activate('test_notify', kind: 'ok')
        |} = {
        |  stage src = from [[1]] as t(id)
        |}""".stripMargin)
    val result =
      FlowExecutor(connector, workEnv, activationSinks = List(sink)).execute(flow)(using ctx)
    result.isSuccess shouldBe true
    sink.requests.map(_._1.params) shouldBe List(Map("kind" -> "ok"))
  }

  test("fire on_finish hooks for a successful run") {
    val sink        = RecordingSink()
    val (flow, ctx) = compileFlow(
      """flow NotifyFinishFlow with { on_finish: activate('test_notify') } = {
        |  stage src = from [[1]] as t(id)
        |}""".stripMargin
    )
    FlowExecutor(connector, workEnv, activationSinks = List(sink)).execute(flow)(using ctx)
    sink.requests.size shouldBe 1
  }

  test("fire only on_finish hooks for a cancelled run") {
    val sink        = RecordingSink()
    val (flow, ctx) = compileFlow("""flow NotifyCancelFlow with {
        |  on_failure: activate('test_notify', kind: 'fail')
        |  on_success: activate('test_notify', kind: 'ok')
        |  on_finish: activate('test_notify', kind: 'end')
        |} = {
        |  stage src = from [[1]] as t(id)
        |}""".stripMargin)
    lazy val executor: FlowExecutor = FlowExecutor(
      connector,
      workEnv,
      activationSinks = List(sink),
      stageSlots =
        _ =>
          executor.cancel()
          CountDownLatch(1).await()
          () => ()
    )
    executor.execute(flow)(using ctx).stageResults.map(_.state) shouldBe List(StageState.Cancelled)
    sink.requests.map(_._1.params).toList shouldBe List(Map("kind" -> "end"))
  }

  test("keep the run result when a notification sink fails") {
    val failingSink =
      new ActivationSink:
        override def name: String                               = "test_notify"
        override def activate(request: ActivationRequest): Unit =
          throw IllegalStateException("notification endpoint down")
    val (flow, ctx) = compileFlow(
      """flow NotifySinkDownFlow with { on_success: activate('test_notify') } = {
        |  stage src = from [[1]] as t(id)
        |}""".stripMargin
    )
    val result =
      FlowExecutor(connector, workEnv, activationSinks = List(failingSink)).execute(flow)(using ctx)
    result.isSuccess shouldBe true
  }

end FlowExecutorTest
