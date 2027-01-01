package wvlet.lang.server

import wvlet.lang.api.v1.query.ResourceUsage
import wvlet.lang.api.v1.query.QueryUsage
import wvlet.lang.api.v1.query.QueryStatus
import wvlet.lang.api.v1.query.QueryOutcome
import wvlet.lang.api.v1.query.PlanFeatures
import wvlet.lang.api.v1.query.QueryTemplate
import wvlet.lang.api.v1.query.QueryEngine
import wvlet.lang.api.StatusCode
import wvlet.lang.engine.exec.MemoryContext
import wvlet.lang.server.job.TemplateRun
import wvlet.uni.test.UniTest

class QueryRecorderTest extends UniTest:

  test("should say in its plan that a statement moved while it ran") {
    val r = QueryRecorder()
    r.engineQueryMoved("nowhere")
    r.enginePlans shouldBe Nil
    r.engineQueryStarted("Scan a", MemoryContext.NoOp)
    r.engineQueryPlaced("the cluster")
    r.engineQueryStarted("Scan b", MemoryContext.NoOp)
    r.engineQueryMoved("the local engine: why")
    r.engineQueryStarted("Scan c", MemoryContext.NoOp)
    r.enginePlans shouldBe
      Seq("Scan a", "Moved to the local engine: why\nRuns on the cluster\n\nScan b", "Scan c")
  }

  test("should not change another statement's plan once it keeps no more of them") {
    val r = QueryRecorder()
    (1 to QueryRecorder.MaxStatements + 1).foreach(i =>
      r.engineQueryStarted(s"Scan ${i}", MemoryContext.NoOp)
    )
    r.engineQueryMoved("the local engine")
    r.enginePlans.exists(_.contains("Moved")) shouldBe false
  }

  private def used(n: Long): ResourceUsage = ResourceUsage(
    Some(n),
    Some(n),
    Some(n),
    Some(n),
    Some(n)
  )

  private def usageOf(r: QueryRecorder): QueryUsage = r.usage(QueryOutcome.FINISHED, None, None)

  private val trino = QueryEngine.sql("trino", "prod")

  test("should add up what the statements used, and take the largest peak") {
    val r = QueryRecorder()
    r.statementSent(trino)
    r.statementEnded(used(3))
    r.statementSent(trino)
    r.statementEnded(used(4))
    val u = usageOf(r)
    u.engine shouldBe Some(trino)
    u.resources shouldBe used(7).copy(peakMemoryBytes = Some(4L))
    u.exchangedBytes shouldBe None
  }

  test("should report a run that ended on another engine on its own") {
    val r = QueryRecorder()
    r.templateFound(QueryTemplate(1, "abc"), PlanFeatures(scans = 2), isRun = true)
    r.statementSent(trino)
    r.statementEnded(used(3))
    r.workerAwaited(15)
    Thread.sleep(20)
    r.queryRestarts(QueryOutcome.OUT_OF_MEMORY)
    r.engineQueryStarted("Scan a", MemoryContext.NoOp)
    val last = r.usage(QueryOutcome.FINISHED, Some(5L), Some(10_000L))
    last.engine shouldBe Some(QueryEngine.Local)
    last.outcome shouldBe QueryOutcome.FINISHED
    val first = r.earlierUsage.head
    r.earlierUsage.size shouldBe 1
    first.engine shouldBe Some(trino)
    first.outcome shouldBe QueryOutcome.OUT_OF_MEMORY
    first.resources shouldBe used(3)
    first.template shouldBe last.template
    first.wallMillis.exists(_ >= 5) shouldBe true
    // Each run has its own time, and the wait of the first isn't the last one's
    last.wallMillis.get + first.wallMillis.get + 15 shouldBe 10_000L
    last.queuedMillis shouldBe Some(5L)
    val total = QueryUsage.total(r.earlierUsage :+ last).get
    total.queuedMillis shouldBe Some(20L)
    total.wallMillis shouldBe Some(9_985L)
  }

  test("should count the wait for a worker as time in the queue") {
    val r = QueryRecorder()
    r.workerAwaited(21_000)
    val u = r.usage(QueryOutcome.FINISHED, Some(5L), Some(31_000L))
    u.queuedMillis shouldBe Some(21_005L)
    u.wallMillis shouldBe Some(10_000L)
  }

  test("should blame the server's own engine for a query that fails while it is planned") {
    val r = QueryRecorder()
    r.engineQueryPlanning()
    r.usage(QueryOutcome.OUT_OF_MEMORY, None, None).engine shouldBe Some(QueryEngine.Local)
  }

  test("should tell no other query the past runs of an explained one") {
    var reads = 0
    val r     = QueryRecorder(runsOf =
      _ =>
        reads += 1
        Nil
    )
    r.history shouldBe None
    r.templateFound(QueryTemplate(1, "a"), PlanFeatures(), isRun = false)
    r.history.isDefined shouldBe true
    r.queryExplained()
    r.history shouldBe None
    reads shouldBe 1
    usageOf(r).template shouldBe None
    // A store that can't be read doesn't fail the query
    val broken = QueryRecorder(runsOf = _ => throw IllegalStateException("closed"))
    broken.templateFound(QueryTemplate(1, "a"), PlanFeatures(), isRun = true)
    broken.history shouldBe None
  }

  test("should tell which engines ran a query, also when several ran it at once") {
    val t                          = QueryTemplate(1, "a")
    def run(engines: QueryEngine*) = TemplateRun(
      "q",
      t,
      1,
      engines,
      QueryOutcome.FINISHED,
      java.time.Instant.EPOCH
    )
    val trino = QueryEngine.sql("trino", "adhoc")
    val r     = QueryRecorder(runsOf =
      _ => Seq(run(QueryEngine.Local, QueryEngine.Cluster), run(trino))
    )
    r.templateFound(t, PlanFeatures(), isRun = true)
    r.history.get.runs.map(_.engine) shouldBe Seq(trino)
    r.history.get.tried shouldBe Set(QueryEngine.Local, QueryEngine.Cluster, trino)
  }

  test("should leave out a number that one of the engines didn't report") {
    val r = QueryRecorder()
    r.engineQueryStarted("Scan a", MemoryContext.NoOp)
    r.resources.get.add(used(5))
    usageOf(r).resources shouldBe used(5)
    usageOf(r).engine shouldBe Some(QueryEngine.Local)
    r.statementSent(QueryEngine.sql("duckdb", "d"))
    usageOf(r).resources shouldBe ResourceUsage.unknown
    usageOf(r).engines.map(_.kind) shouldBe Seq("local", "duckdb")
    usageOf(r).engine shouldBe None
    // Before any statement
    usageOf(QueryRecorder()).resources shouldBe ResourceUsage.unknown
    usageOf(QueryRecorder()).engines shouldBe Nil
  }

  test("should not hide a statement without a report behind reports of other statements") {
    val r = QueryRecorder()
    r.statementSent(QueryEngine.sql("duckdb", "d"))
    r.statementSent(trino)
    Seq(1, 2, 3).foreach(_ => r.statementEnded(used(1)))
    usageOf(r).resources shouldBe ResourceUsage.unknown
  }

  test("should tell which engines ran a statement on the cluster") {
    def enginesOf(f: QueryRecorder => Unit): Seq[QueryEngine] =
      val r = QueryRecorder()
      f(r)
      r.engineQueryStarted("Scan a", MemoryContext.NoOp)
      usageOf(r).engines
    enginesOf(_.clusterQueryPlanned(() => None)) shouldBe Seq(QueryEngine.Cluster)
    enginesOf { r =>
      r.clusterQueryPlanned(() => None)
      r.engineQueryRunsHereToo()
    } shouldBe Seq(QueryEngine.Cluster, QueryEngine.Local)
  }

  test("should tell how a query failed") {
    def outcome(code: StatusCode, message: String = "m") = QueryRecorder.outcomeOf(
      QueryStatus.FAILED,
      code,
      Some(message)
    )
    outcome(StatusCode.RESOURCE_EXHAUSTED) shouldBe QueryOutcome.OUT_OF_MEMORY
    outcome(StatusCode.RESOURCE_EXHAUSTED, "raise maxRemoteRows") shouldBe QueryOutcome.FAILED
    outcome(StatusCode.OPERATION_TIMED_OUT) shouldBe QueryOutcome.TIMED_OUT
    outcome(StatusCode.SYNTAX_ERROR) shouldBe QueryOutcome.FAILED
    outcome(StatusCode.SYNTAX_ERROR, "Out of Memory Error: failed to allocate") shouldBe
      QueryOutcome.OUT_OF_MEMORY
  }

end QueryRecorderTest
