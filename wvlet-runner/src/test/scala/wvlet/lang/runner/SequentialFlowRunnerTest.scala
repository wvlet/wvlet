package wvlet.lang.runner

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.api.v1.flow.StageState
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.engine.catalog.lstore.LogWarehouse
import wvlet.uni.io.FileSystem
import wvlet.uni.log.LogLevel
import wvlet.uni.test.UniTest

import scala.collection.mutable.ListBuffer

/** The flow runner of the npm and Native CLIs, on the wvlet engine */
class SequentialFlowRunnerTest extends UniTest:

  /** Runs flows of one folder, and reads their records */
  private class Project(
      flows: String,
      leaseMillis: Long = 60000L,
      onDelivery: String => Unit = _ => (),
      defaultConnector: String = "wvlet"
  ):
    private val folder = FileSystem.createTempDirectory("sequential-flow")
    // Before the WorkEnv: a folder without .wv files keeps its runs in the user's cache folder
    FileSystem.writeString(folder.resolve("flows.wv"), flows)
    private val workEnv = WorkEnv(folder.path, LogLevel.OFF)
    val store           = FileFlowRunStore.forWorkEnv(workEnv)
    require(workEnv.targetFolder.startsWith(folder.path))
    val delivered          = ListBuffer.empty[String]
    private val connectors = List(
      ConnectorConfig(
        name = "wvlet",
        `type` = "wvlet",
        properties = Map("lstore" -> folder.resolve("db").path)
      ),
      ConnectorConfig(
        name = "other",
        `type` = "wvlet",
        properties = Map("lstore" -> folder.resolve("other-db").path)
      ),
      ConnectorConfig(name = "snow", `type` = "snowflake"),
      ConnectorConfig(name = "duck", `type` = "duckdb")
    )

    private val sink =
      new ActivationSink:
        override def name: String                               = "probe"
        override def activate(request: ActivationRequest): Unit =
          delivered += s"${request.stageName}: ${request.jsonRows(10).sorted.mkString(" ")}"
          onDelivery(request.stageName)

    def run(call: String): FlowExecutionResult =
      val profile = Profile(
        "test",
        connectors.map(c => c.copy(default = c.name == defaultConnector))
      )
      val loaded       = FlowLoader.loadFlows(folder.path, workEnv, Some(profile))
      val (name, args) = FlowLoader.parseFlowCall(call)
      val runner       = SequentialFlowRunner(loaded, profile, workEnv, List(sink), leaseMillis)
      try runner.run(name, args)
      finally runner.close()

    /** Whether the database has the commit of a request */
    def isCommitted(request: String): Boolean =
      LogWarehouse.open(folder.resolve("db").path).committedRequest(request).isDefined

    /** Whether the database has the run table of a successful stage */
    def hasTable(r: FlowExecutionResult, stage: String): Boolean =
      val db = folder.resolve("db").path
      new LogWarehouse(db, LogWarehouse.open(db))
        .tableState(s"main.${r.stageResult(stage).get.table.get}")
        .isDefined

    def record(r: FlowExecutionResult): FlowRunRecord = store.get(r.runId).get

    def rejects(call: String, message: String): Unit =
      val e = intercept[WvletLangException](run(call))
      e.getMessage shouldContain message
      delivered.toList shouldBe Nil
      store.list() shouldBe Nil

    def close(): Unit = FileSystem.deleteRecursively(folder)

  end Project

  private def withProject[A](
      flows: String,
      leaseMillis: Long = 60000L,
      onDelivery: String => Unit = _ => (),
      defaultConnector: String = "wvlet"
  )(body: Project => A): A =
    val p = Project(flows, leaseMillis, onDelivery, defaultConnector)
    try body(p)
    finally p.close()

  private def states(r: FlowExecutionResult): List[String] = r
    .stageResults
    .map(s => s"${s.name}: ${s.state.stateName} ${s.attempts}")

  test("should run stages after the stages that they read, and record the run") {
    withProject("""flow F(min: int = 1) = {
        |  stage src = from [[1, 'a'], [2, 'b'], [3, 'c']] as t(id, name)
        |  stage big = from src | where id > min
        |  stage out = from big | activate('probe')
        |}""".stripMargin) { p =>
      val r = p.run("F(min = 2)")
      states(r) shouldBe List("src: success 1", "big: success 1", "out: success 1")
      p.delivered.toList shouldBe List("""out: {"id":3,"name":"c"}""")
      val record = p.record(r)
      record.state shouldBe FlowRunRecord.STATE_SUCCESS
      record.flowCallForm shouldBe "F(min = 2)"
      record.stages.map(_.rows) shouldBe List(Some(3L), Some(1L), Some(1L))
      record.leaseExpiresAtMillis shouldBe None
    }
  }

  test("should commit the rows of each stage under the request id of its record") {
    withProject("""flow F = {
        |  stage src = from [[1], [2]] as t(id)
        |  stage kept = from src | append to total
        |}""".stripMargin) { p =>
      val runs     = List(p.run("F"), p.run("F")).map(p.record)
      val requests = runs.flatMap(_.stages.flatMap(_.request))
      requests.distinct.size shouldBe 4
      requests.filterNot(p.isCommitted) shouldBe Nil
    }
  }

  test("should retry a failed stage, then run its fallback") {
    withProject("""flow F = {
        |  stage broken with { retries: 2, retry_delay: 20ms } = from no_such_table
        |  stage reader = from broken
        |  stage fallback if broken.failed = from [[0]] as t(id)
        |}""".stripMargin) { p =>
      val r = p.run("F")
      states(r) shouldBe List("broken: failed 3", "reader: skipped 0", "fallback: success 1")
      p.record(r).state shouldBe FlowRunRecord.STATE_FAILED
    }
  }

  test("should run other stages while one waits") {
    withProject("""flow F = {
        |  stage late = from [[1]] as t(id) | wait(1s) | activate('probe')
        |  stage early = from [[2]] as t(id) | activate('probe')
        |}""".stripMargin) { p =>
      val start = System.currentTimeMillis()
      states(p.run("F")) shouldBe List("late: success 1", "early: success 1")
      p.delivered.toList shouldBe List("""early: {"id":2}""", """late: {"id":1}""")
      (System.currentTimeMillis() - start >= 1000) shouldBe true
    }
  }

  test("should end a wait at the timeout of its stage") {
    withProject("""flow F = {
        |  stage a with { timeout: 200ms } = from [[1]] as t(id) | wait(1m)
        |}""".stripMargin) { p =>
      p.run("F").getAllErrors.head.getMessage shouldContain "Stage a timed out after 200ms"
    }
  }

  test("should end a wait at the timeout of its stage while another stage runs") {
    withProject(
      """flow F = {
        |  stage late with { timeout: 300ms } = from [[1]] as t(id) | wait(1m)
        |  stage slow = from [[2]] as t(id) | activate('probe')
        |}""".stripMargin,
      onDelivery = _ => wvlet.lang.runner.compat.Sleep.sleepMillis(600)
    ) { p =>
      val r = p.run("F")
      states(r) shouldBe List("late: failed 1", "slow: success 1")
      r.getAllErrors.head.getMessage shouldContain "Stage late timed out after 300ms"
    }
  }

  test("should not repeat a delivery that ended after the timeout") {
    withProject(
      """flow F = {
        |  stage a with { timeout: 1s, retries: 2, retry_delay: 10ms } =
        |    from [[1]] as t(id) | activate('probe')
        |}""".stripMargin,
      onDelivery =
        _ =>
          val end = System.currentTimeMillis() + 1500L
          try
            while System.currentTimeMillis() < end do
              (
            )
          finally Thread.interrupted()
    ) { p =>
      val r = p.run("F")
      states(r) shouldBe List("a: failed 1")
      p.delivered.size shouldBe 1
      r.getAllErrors.head.getMessage shouldContain "already written"
    }
  }

  test("should need no default engine when no stage runs on it") {
    withProject("flow F = { stage a in wvlet = from [[1]] as t(id) }", defaultConnector = "snow")(
      p => states(p.run("F")) shouldBe List("a: success 1")
    )
    withProject(
      """flow F with { on_finish: activate('probe') } = {
        |  stage a in wvlet = from [[1]] as t(id)
        |}""".stripMargin,
      defaultConnector = "snow"
    )(p => p.rejects("F", "Connector type 'snowflake' is not supported"))
  }

  test("should poll a sensor until its timeout") {
    withProject("""flow F = {
        |  stage ready = from [[1]] as t(id) | wait until _.id = 1
        |}
        |flow Never = {
        |  stage src = from [[1]] as t(id)
        |  stage blocked with { timeout: 400ms, poll_interval: 50ms } =
        |    from src | wait until _.id > 1 | activate('probe')
        |  stage other = from src
        |}""".stripMargin) { p =>
      states(p.run("F")) shouldBe List("ready: success 1")
      val r = p.run("Never")
      states(r) shouldBe List("src: success 1", "blocked: failed 1", "other: success 1")
      r.getAllErrors.head.getMessage shouldContain "Stage blocked timed out after 400ms"
      p.delivered.toList shouldBe Nil
    }
  }

  test("should end a flow at its timeout") {
    withProject("""flow F with { timeout: 3s } = {
        |  stage a = from [[1]] as t(id) | -> After
        |  stage b = from a | wait(1m)
        |}
        |flow After = { stage c = from [[1]] as t(id) }""".stripMargin) { p =>
      val r = p.run("F")
      r.stageResults.map(_.state) shouldBe List(StageState.Success, StageState.Failed)
      r.getAllErrors.head.getMessage shouldContain "timed out after 3000ms"
      p.store.list().map(_.flowName) shouldBe List("F")
    }
  }

  test("should stop before the next stage when a cancel is requested") {
    var project: Project = null
    withProject(
      """flow F = {
        |  stage a = from [[1]] as t(id) | activate('probe') | -> After
        |  stage b = from a
        |}
        |flow After = { stage c = from [[1]] as t(id) }""".stripMargin,
      onDelivery = _ => project.store.list().foreach(r => project.store.requestCancel(r.runId))
    ) { p =>
      project = p
      val r = p.run("F")
      r.stageResults.map(_.state) shouldBe List(StageState.Success, StageState.Cancelled)
      p.record(r).state shouldBe FlowRunRecord.STATE_CANCELLED
      p.store.list().map(_.flowName) shouldBe List("F")
      p.store.cancelRequested(r.runId) shouldBe false
    }
  }

  test("should keep the tables of a cancelled run, and tell only its on_finish hooks") {
    var project: Project  = null
    def flow(end: String) =
      s"""flow F with {
        |  on_success: activate('probe', kind: 'ok')
        |  on_finish: activate('probe', kind: 'end')
        |} = {
        |  stage a in wvlet = from [[1]] as t(id)${end}
        |  stage b in wvlet = from a
        |}""".stripMargin
    // A run that succeeds drops those outside the default engine, and tells both hooks
    withProject(flow(""), defaultConnector = "other") { p =>
      val r = p.run("F")
      p.hasTable(r, "a") shouldBe false
      p.delivered.size shouldBe 2
    }
    withProject(
      flow(" | activate('probe')"),
      onDelivery = _ => project.store.list().foreach(r => project.store.requestCancel(r.runId)),
      defaultConnector = "other"
    ) { p =>
      project = p
      val r = p.run("F")
      r.stageResults.map(_.state) shouldBe List(StageState.Success, StageState.Cancelled)
      p.hasTable(r, "a") shouldBe true
      p.delivered.map(_.takeWhile(_ != ':')).toList shouldBe List("a", "F")
    }
  }

  test("should skip a flow at its concurrency limit, and one without new upstream results") {
    withProject("""flow Limited with { concurrency: 1 } = { stage a = from [[1]] as t(id) }
        |flow Up = { stage a = from [[1]] as t(id) }
        |flow Down depends on Up = { stage a = from [[1]] as t(id) }""".stripMargin) { p =>
      states(p.run("Down")) shouldBe List("a: skipped 0")
      p.run("Up")
      states(p.run("Down")) shouldBe List("a: success 1")
      val now = System.currentTimeMillis()
      p.store
        .start(
          FlowRunRecord(
            "other",
            "Limited",
            FlowRunRecord.STATE_RUNNING,
            now,
            stages = Nil,
            leaseExpiresAtMillis = Some(now + 60000L),
            owner = Some("someone")
          ),
          seen = None
        )
      val r = p.run("Limited")
      states(r) shouldBe List("a: skipped 0")
      p.record(r).state shouldBe FlowRunRecord.STATE_SKIPPED
    }
  }

  test("should keep the lease of a run while a stage is busy") {
    var project: Project = null
    var stale            = List.empty[Boolean]
    withProject(
      "flow F = { stage a = from [[1]] as t(id) | activate('probe') }",
      leaseMillis = 1500L,
      onDelivery =
        _ =>
          // Busy, as a query is: on Node.js nothing else runs on this thread meanwhile
          val end = System.currentTimeMillis() + 4000L
          while System.currentTimeMillis() < end do
            (
          )
          stale = project.store.list().map(_.isStaleAt(System.currentTimeMillis()))
    ) { p =>
      project = p
      val r = p.run("F")
      stale shouldBe List(false)
      p.record(r).state shouldBe FlowRunRecord.STATE_SUCCESS
    }
  }

  test("should name what only the JVM CLI runs before the first stage") {
    def rejects(stage: String, message: String): Unit =
      withProject(s"""flow F = {
          |  stage one = from [[1]] as t(id) | activate('probe')
          |  ${stage}
          |}""".stripMargin) { p =>
        p.rejects("F", message)
      }
    rejects(
      "stage a = from one | activity 'agent.x'",
      "Stage a invokes an activity, which only the JVM"
    )
    rejects("stage a = sh\"ls\"", "Stage a runs a shell command, which only the JVM")
    rejects(
      "stage a in snow = from [[1]] as t(id)",
      "Stage a runs on the snowflake connector 'snow', which only the JVM"
    )
    rejects(
      "stage a = from one | activate('snow')",
      "Stage a delivers to the connector 'snow', which only the JVM"
    )
    rejects(
      "stage a = from duck.main.t",
      "Stage a on 'wvlet' reads 'duck.main.t' of connector 'duck'"
    )
  }

  test("should reject an unknown activation target before the first stage") {
    withProject("""flow F = {
        |  stage one = from [[1]] as t(id) | activate('probe')
        |  stage a = from one | activate('prob')
        |}""".stripMargin) { p =>
      p.rejects("F", "No activation target is named 'prob'")
    }
  }

  private val source =
    new ActivationSource:
      override def jsonRows(table: String, limit: Int): List[String]               = List("{}")
      override def exportToFile(table: String, path: String, format: String): Unit = ()

  test("should refuse a webhook's max_rows that is no number of rows") {
    for n <- Seq("all", "-1", "2147483647") do
      val e = intercept[WvletLangException] {
        UniWebhookSink().activate(
          ActivationRequest(
            "webhook",
            Map("url" -> "http://127.0.0.1:1/none", "max_rows" -> n),
            "send",
            "t",
            source
          )
        )
      }
      e.statusCode shouldBe StatusCode.INVALID_ARGUMENT
      e.getMessage shouldContain s"stage send: max_rows must be a number of rows, not '${n}'"
  }

  test("should fail with one line when a webhook can't be reached") {
    val e = intercept[WvletLangException] {
      UniWebhookSink().activate(
        ActivationRequest("webhook", Map("url" -> "http://127.0.0.1:1/none"), "a", "t", source)
      )
    }
    e.statusCode shouldBe StatusCode.ACTIVATION_FAILED
    e.getMessage shouldContain "Can't reach http://127.0.0.1:1/none"
    e.getMessage.linesIterator.size shouldBe 1
  }

end SequentialFlowRunnerTest
