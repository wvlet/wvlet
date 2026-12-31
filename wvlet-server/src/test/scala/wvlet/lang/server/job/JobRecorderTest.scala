package wvlet.lang.server.job

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.api.v1.job.JobInfo
import wvlet.lang.api.v1.query.QueryEngine
import wvlet.lang.api.v1.query.QueryOutcome
import wvlet.lang.api.v1.query.QuerySelection
import wvlet.lang.access.Principal
import wvlet.lang.api.v1.frontend.FrontendApi.QueryInfoRequest
import wvlet.lang.api.v1.job.JobKind
import wvlet.lang.api.v1.job.JobState
import wvlet.lang.api.v1.query.QueryRequest
import wvlet.lang.api.v1.query.QueryStatus
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.runner.ThreadManager
import wvlet.lang.runner.WvletScriptRunnerConfig
import wvlet.lang.runner.activity.InMemoryItemStore
import wvlet.lang.runner.activity.TaskQueue
import wvlet.lang.runner.connector.ConnectorProvider
import wvlet.lang.server.QueryIdGenerator
import wvlet.lang.server.QueryManagerConfig
import wvlet.lang.server.QueryService
import wvlet.lang.server.ScriptRunnerSessions
import wvlet.lang.server.ServerMetrics
import wvlet.lang.oltp.CommitLog
import wvlet.lang.oltp.LsmStore
import wvlet.lang.oltp.OltpConfig
import wvlet.lang.oltp.OltpStore
import wvlet.lang.oltp.SegmentCommitLog
import wvlet.lang.oltp.TxnRecord
import wvlet.uni.http.Request
import wvlet.uni.http.Response
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.rx.Rx
import wvlet.uni.test.UniTest

import java.time.Instant
import java.util.concurrent.atomic.AtomicBoolean

/** Queries and native statements of a [[QueryService]] become jobs in the job store */
class JobRecorderTest extends UniTest:
  private val workDir = new java.io.File("target/job-recorder-test")
  workDir.mkdirs()
  private val workEnv = WorkEnv(path = workDir.getPath)

  // The server's default engine, which opens L-Store databases
  private val engine = ConnectorConfig(name = "wvlet", `type` = "wvlet", default = true)

  private val provider      = ConnectorProvider(workEnv)
  private val threadManager = ThreadManager()
  private val sessions      = ScriptRunnerSessions(
    workEnv,
    WvletScriptRunnerConfig(
      interactive = false,
      profile = Profile(name = "test", connectors = Seq(engine)),
      catalog = engine.catalog,
      schema = engine.schema
    ),
    provider,
    threadManager,
    TaskQueue(InMemoryItemStore()),
    ScriptRunnerSessions.DefaultIdleTimeout
  )

  private val base = IOPath.of("target", "job-recorder-test", "jobs")
  FileSystem.createDirectoryIfNotExists(base)
  private val store = JobStore.open(
    JobStoreConfig(FileSystem.createTempDirectory("j", Some(base)).toString)
  )

  private val recorder = JobRecorder(store)
  private val service  = QueryService(sessions, QueryManagerConfig(), recorder, QueryIdGenerator())

  override def afterAll: Unit =
    service.close()
    store.close()
    sessions.close()
    threadManager.close()
    provider.close()

  private def await(queryId: String): Unit =
    val deadline = System.currentTimeMillis() + 30000
    // The query's status changes before the event the job is recorded from
    while !store.get(queryId).exists(_.state.isFinished) && System.currentTimeMillis() < deadline do
      Thread.sleep(20)

  test("should keep the changes that the store refuses while its flushes fail") {
    val dir    = FileSystem.createTempDirectory("full", Some(base))
    def open() = JobStore.openLocal(
      JobStoreConfig(dir.toString),
      d =>
        val s = OltpStore(
          OltpConfig().withMemtableBytes(1),
          SegmentCommitLog(d / "log"),
          LsmStore.open(d / "runs")
        )
        s.flushPatienceMillis = 100
        s
    )
    // The first commit writes to the runs' folder itself
    val first = open()
    first.write(Seq(JobWrite.Create(JobRecorderTest.job("first"))))
    first.close()

    val full    = open()
    val r       = JobRecorder(full)
    val queries = QueryService(sessions, QueryManagerConfig(), r, QueryIdGenerator())
    try
      // Flushes fail while their folder is a file
      val runs = dir / "store" / "runs"
      FileSystem.move(runs, dir / "away")
      FileSystem.writeString(runs, "")
      var refused = false
      var version = 0L
      while !refused && version < 100 do
        try
          version += 1
          full.tryWrite(Seq(JobWrite.Create(JobRecorderTest.job(s"filler${version}"))))
        catch
          case e: WvletLangException =>
            e.statusCode shouldBe StatusCode.RESOURCE_EXHAUSTED
            refused = true
      refused shouldBe true
      val id = queries.enqueue(QueryRequest(query = "select 1 as x"), Principal("alice")).queryId
      // Longer than the store takes to refuse a write
      Thread.sleep(2500)
      full.get(id) shouldBe None
      FileSystem.delete(runs)
      FileSystem.move(dir / "away", runs)
      val deadline = System.currentTimeMillis() + 30000
      while !full.get(id).exists(_.state.isFinished) && System.currentTimeMillis() < deadline do
        Thread.sleep(20)
      full.events(id).map(_.state) shouldBe
        Seq(JobState.QUEUED, JobState.RUNNING, JobState.FINISHED)
    finally
      queries.close()
      full.close()
    end try
  }

  test("should go on recording after a fatal error") {
    val failed   = AtomicBoolean()
    val recorder =
      new JobRecorder(store):
        override protected def write(writes: Seq[JobWrite]): Seq[Boolean] =
          if failed.compareAndSet(false, true) then
            throw OutOfMemoryError("for this test")
          super.write(writes)
    val queries = QueryService(sessions, QueryManagerConfig(), recorder, QueryIdGenerator())
    try
      queries.enqueue(QueryRequest(query = "select 1 as x"))
      recorder.flush()
      failed.get() shouldBe true
      val id = queries.enqueue(QueryRequest(query = "select 2 as x")).queryId
      await(id)
      store.get(id).map(_.state) shouldBe Some(JobState.FINISHED)
    finally
      queries.close()
  }

  test("should run queries, but refuse new jobs, after an append to the log failed") {
    @volatile
    var isFull = false
    class FullLog(log: CommitLog) extends CommitLog:
      override def append(records: IndexedSeq[TxnRecord]): Unit =
        if isFull then
          throw java.io.IOException("No space left on device")
        log.append(records)
      override def readFrom(version: Long): Iterator[TxnRecord] = log.readFrom(version)
      override def lastVersion: Long                            = log.lastVersion
      override def truncateBefore(version: Long): Unit          = log.truncateBefore(version)
      override def close(): Unit                                = log.close()

    val failing = JobStore.openLocal(
      JobStoreConfig(FileSystem.createTempDirectory("failed", Some(base)).toString),
      d => OltpStore(OltpConfig(), FullLog(SegmentCommitLog(d / "log")), LsmStore.open(d / "runs"))
    )
    val r       = JobRecorder(failing)
    val queries = QueryService(sessions, QueryManagerConfig(), r, QueryIdGenerator())
    val health  = ServerMetrics.withHealth(_ => Rx.single(Response.notFound), () => failing.failure)
    def answer(path: String): Response             = health.handle(Request.get(path)).toRx.await
    def codeOf(body: => Any): (StatusCode, String) =
      val e = intercept[WvletLangException](body)
      e.statusCode -> e.getMessage
    def create(id: String) = Seq(JobWrite.Create(JobRecorderTest.job(id)))
    try
      failing.tryWrite(create("before")) shouldBe Seq(true)
      answer("/ready").status.code shouldBe 200
      isFull = true
      // The first request to fail, and the ones after it, also when the disk has space again
      for id <- Seq("during", "after") do
        val (code, message) = codeOf(failing.tryWrite(create(id)))
        code shouldBe StatusCode.RESOURCE_EXHAUSTED
        message shouldContain "job store"
        message shouldContain "restart the server"
        isFull = false
      // A task's runner drops what a refused request reported, and sends it again otherwise
      codeOf(failing.write(create("reported")))._1 shouldBe StatusCode.INTERNAL_ERROR
      codeOf(failing.checkRecording())._1 shouldBe StatusCode.RESOURCE_EXHAUSTED
      failing.get("before").isDefined shouldBe true

      val ready = answer("/ready")
      ready.status.code shouldBe 429
      ready.contentAsString.getOrElse("") shouldContain "RESOURCE_EXHAUSTED"
      answer("/health").status.code shouldBe 200

      val id = queries.enqueue(QueryRequest(query = "select 1 as x"), Principal("alice")).queryId
      val deadline = System.currentTimeMillis() + 30000
      def status   = queries.fetchNext(QueryInfoRequest(id, "1")).status
      while !status.isFinished && System.currentTimeMillis() < deadline do
        Thread.sleep(20)
      status shouldBe QueryStatus.FINISHED
    finally
      queries.close()
      failing.close()
    end try
  }

  test("should not advise a restart that takes the job log back from another server") {
    val config = JobStoreConfig("jobs")
    JobStore.failedMessage(config) shouldNotContain "another server"
    JobStore.failedMessage(config.withLog("s3://b/jobs")) shouldContain "stop this server"
    JobStore.failedMessage(config.withLog("s3://b/jobs")) shouldNotContain "disk"
  }

  test("should record a query as a job from QUEUED to FINISHED") {
    val alice = Principal("alice", org = Some("a"))
    val id    =
      service.enqueue(QueryRequest(query = "select 1 as x", sessionId = Some("s1")), alice).queryId
    await(id)
    val j = store.get(id).get
    j.kind shouldBe JobKind.QUERY
    j.state shouldBe JobState.FINISHED
    j.queue shouldBe "default"
    j.ownerUser shouldBe "alice"
    j.ownerOrg shouldBe Some("a")
    j.spec.statement shouldBe Some("select 1 as x")
    j.spec.sessionId shouldBe Some("s1")
    j.resultRows shouldBe Some(1L)
    store.events(id).map(_.state) shouldBe Seq(JobState.QUEUED, JobState.RUNNING, JobState.FINISHED)
  }

  test("should record a failed query with its error") {
    val id = service.enqueue(QueryRequest(query = "from no_such_table_xyz")).queryId
    await(id)
    val j = store.get(id).get
    j.state shouldBe JobState.FAILED
    j.statusCode.isDefined shouldBe true
    j.error.isDefined shouldBe true
  }

  test("should record a native-protocol statement as a statement job") {
    val (id, result) = service.enqueueNative(QueryRequest(query = "select 2 as y"), Principal.admin)
    await(id)
    val j = store.get(id).get
    j.kind shouldBe JobKind.STATEMENT
    j.state shouldBe JobState.FINISHED
    j.ownerAdmin shouldBe true
    result.drop()
  }

  test("should keep what the runs of a repeated query used under one template") {
    val alice = Principal("alice", org = Some("a"))
    def run(
        query: String,
        user: Principal = alice,
        language: String = "wvlet"
    ): Option[TemplateRun] =
      val id =
        service
          .enqueue(
            QueryRequest(
              query = query,
              querySelection = QuerySelection.All,
              language = Some(language)
            ),
            user
          )
          .queryId
      await(id)
      store.get(id).flatMap(_.error) shouldBe None
      store.runOfJob(id)
    val file = s"${workDir.getAbsolutePath}/numbers.parquet"
    val copy = s"${workDir.getAbsolutePath}/copy.parquet"
    run(s"from [[1], [5]] as t(x)\nsave to '${file}'")
    val first  = run(s"from '${file}' where x > 4").get
    val second = run(s"-- the same\nselect * from '${file}' where x > 1", language = "sql").get
    second.template shouldBe first.template
    store.runsOf(first.template).map(_.jobId) shouldBe Seq(second.jobId, first.jobId)
    second.number shouldBe 2L
    second.engines shouldBe Seq(QueryEngine.Local)
    second.outcome shouldBe QueryOutcome.FINISHED
    second.wallMillis.isDefined shouldBe true
    second.features.scans shouldBe 1
    // Only mode selection sizes the input before it runs
    second.features.inputBytes shouldBe None
    second.resources.inputRows.isDefined shouldBe true
    // Another query, and another user
    run(s"from '${file}' where x < 4").get.template shouldNotBe first.template
    run(s"from '${file}' where x > 4", Principal("bob", org = Some("a"))).get.template shouldNotBe
      first.template
    // How the rows are stored makes another template, and other changes have none
    def save(to: String) = run(s"from '${file}' where x > 4\n${to}").map(_.template)
    val writes           = Seq(s"save to '${copy}'", "save to stored", "append to stored").map(save)
    (first.template +: writes.flatten).distinct.size shouldBe 4
    save("save as view shown") shouldBe None
    run("from stored where x > 4 delete") shouldBe None
    // The time of these isn't that of their last query
    run(s"val n = (from '${file}' select x.max)\nfrom '${file}' where x > 4") shouldBe None
    run(s"-- a comment\nfrom '${file}' where x > 4").map(_.template) shouldBe Some(first.template)
    // A script of several queries has no template
    run(s"from '${file}' where x > 4\n\nfrom '${file}'") shouldBe None
  }

  test("should let an admin query the job history with import database") {
    val id = service.enqueue(QueryRequest(query = "select 3 as z")).queryId
    await(id)
    store.cut()
    val session  = Some("history")
    val imported =
      service
        .enqueue(
          QueryRequest(
            query =
              s"import database '${java
                  .io
                  .File(store.mirrorPath)
                  .getAbsolutePath}' as wvlet_server",
            sessionId = session
          )
        )
        .queryId
    await(imported)
    service.fetchNext(QueryInfoRequest(imported, pageToken = "0")).errors.map(_.message) shouldBe
      Nil
    val q =
      service
        .enqueue(
          QueryRequest(
            query = s"from wvlet_server.jobs where job_id = '${id}' select kind, state",
            sessionId = session
          )
        )
        .queryId
    await(q)
    val info = service.fetchNext(QueryInfoRequest(q, pageToken = "0"))
    info.errors shouldBe Nil
    info.result.get.rows.map(_.map(String.valueOf)) shouldBe List(List("query", "FINISHED"))
  }

end JobRecorderTest

object JobRecorderTest:
  private def job(id: String): JobInfo = JobInfo(
    jobId = id,
    kind = JobKind.QUERY,
    state = JobState.QUEUED,
    queue = JobRecorder.DefaultQueue,
    target = JobRecorder.LocalTarget,
    attemptId = s"${id}-a1",
    ownerUser = "alice",
    createdAt = Instant.now()
  )
