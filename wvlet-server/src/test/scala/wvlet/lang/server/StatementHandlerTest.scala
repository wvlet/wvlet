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
package wvlet.lang.server

import wvlet.lang.access.Principal
import wvlet.lang.api.v1.query.QueryStatus
import wvlet.lang.api.v1.query.StatementProtocol as P
import wvlet.lang.api.v1.query.StatementRequest
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.engine.distributed.Crc32c
import wvlet.lang.runner.ResultArrow
import wvlet.lang.runner.ThreadManager
import wvlet.lang.runner.WvletScriptRunnerConfig
import wvlet.lang.runner.activity.InMemoryItemStore
import wvlet.lang.runner.activity.TaskQueue
import wvlet.lang.runner.connector.ConnectorProvider
import wvlet.lang.server.auth.Authenticator
import wvlet.uni.http.Request
import wvlet.uni.http.Response
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.test.UniTest
import wvlet.uni.weaver.Weaver

import java.util.concurrent.Callable
import java.util.concurrent.Executors
import scala.concurrent.duration.*

/**
  * The native query protocol over [[StatementHandler]], with small batches and a small memory
  * budget so results span many batches and spill files
  */
class StatementHandlerTest extends UniTest:

  private val workDir = "target/statement-handler-test"
  FileSystem.createDirectoryIfNotExists(IOPath.parse(workDir))
  private val workEnv      = WorkEnv(path = workDir)
  private val resultFolder = IOPath.parse(s"${workDir}/results")

  private def newService(
      engine: ConnectorConfig,
      config: QueryManagerConfig,
      others: Seq[ConnectorConfig] = Nil,
      folder: IOPath = resultFolder,
      listener: QueryEventListener = QueryEventListener.noOp
  ): QueryService =
    val profile  = Profile(name = "test", connectors = engine +: others)
    val sessions = ScriptRunnerSessions(
      workEnv,
      WvletScriptRunnerConfig(
        interactive = false,
        profile = profile,
        catalog = engine.catalog,
        schema = engine.schema
      ),
      ConnectorProvider(workEnv),
      ThreadManager(),
      TaskQueue(InMemoryItemStore()),
      ScriptRunnerSessions.DefaultIdleTimeout
    )
    QueryService(sessions, config, listener, QueryIdGenerator(), resultFolder = folder)

  private val small = QueryManagerConfig()
    .withResultBatchBytes(4096)
    .withResultMemoryPerQuery(16384)

  private val engineService = newService(
    ConnectorConfig(name = "wvlet", `type` = "wvlet", default = true),
    small
  )

  private val handler = StatementHandler(engineService)

  private val alice = Principal(user = "alice@example.com")
  private val bob   = Principal(user = "bob@example.com")

  private def post(path: String, body: String = "", as: Option[Principal] = Some(alice)): Response =
    val req = Request.post(path).withJsonContent(body)
    handler.answer(as.fold(req)(p => req.withAttribute(Authenticator.identity, p)))

  private def submit(query: String, as: Principal = alice, language: String = "wvlet"): Response =
    post(
      P.BasePath,
      requestCodec.toJson(
        StatementRequest(query, language = Some(language), waitMillis = Some(30000L))
      ),
      Some(as)
    )

  private val requestCodec = Weaver.of[StatementRequest]

  private def idAndSlug(r: Response): (String, String) =
    (r.header(P.QueryIdHeader).get, r.header(P.SlugHeader).get)

  private def fetch(id: String, slug: String, i: Int, as: Principal = alice): Response = post(
    s"${P.batchPath(id, slug, i)}?${P.WaitParam}=30000",
    as = Some(as)
  )

  test("should answer a small query with its only batch in the submit") {
    val r = submit("from [[1, 'a'], [2, 'b']] as t(id, name)")
    r.statusCode shouldBe 200
    r.header("Content-Type") shouldBe Some(P.ArrowStreamMediaType)
    r.header(P.StatusHeader) shouldBe Some("FINISHED")
    r.header(P.BatchCountHeader) shouldBe Some("1")
    r.header(P.RowCountHeader) shouldBe Some("2")
    val body = r.contentAsBytes.get
    r.header(P.Crc32cHeader) shouldBe Some(Integer.toUnsignedLong(Crc32c.of(body)).toString)
    val decoded = ResultArrow.decode(body)
    decoded.columns.map(_.name) shouldBe IndexedSeq("id", "name")
    decoded.rows shouldBe IndexedSeq(IndexedSeq(1L, "a"), IndexedSeq(2L, "b"))
    // The whole result went out in one round trip, so the server kept nothing
    val (id, slug) = idAndSlug(r)
    fetch(id, slug, 0).statusCode shouldBe 410
  }

  test("should fetch many batches in parallel, in any order, with some spilled to disk") {
    val r          = submit("from unnest(range(0, 20000)) as t(i) select i, i * 2 as j")
    val (id, slug) = idAndSlug(r)
    // Wait for the end to learn the count
    var count = Option.empty[Int]
    var i     = 1
    while count.isEmpty do
      val f = fetch(id, slug, i)
      if f.statusCode == 204 then
        count = f.header(P.BatchCountHeader).map(_.toInt)
      else
        f.statusCode shouldBe 200
      i += 1
    count.get > 4 shouldBe true
    FileSystem.exists(resultFolder / id) shouldBe true

    val pool = Executors.newFixedThreadPool(4)
    try
      val futures = (count.get - 1 to 0 by -1).map(k =>
        k -> pool.submit((() => fetch(id, slug, k)): Callable[Response])
      )
      val rows = futures
        .sortBy(_._1)
        .flatMap { (_, f) =>
          val resp = f.get()
          resp.statusCode shouldBe 200
          ResultArrow.decode(resp.contentAsBytes.get).rows
        }
      rows.size shouldBe 20000
      rows.map(_.head) shouldBe (0 until 20000).map(_.toLong)
      rows.forall(r => r(1) == r(0).asInstanceOf[Long] * 2) shouldBe true
    finally
      pool.shutdown()

    post(P.closePath(id, slug)).statusCode shouldBe 204
    FileSystem.exists(resultFolder / id) shouldBe false
    fetch(id, slug, 0).statusCode shouldBe 410
  }

  test("should run SQL text") {
    val r = submit("select 1 as a", language = "sql")
    r.statusCode shouldBe 200
    ResultArrow.decode(r.contentAsBytes.get).rows shouldBe IndexedSeq(IndexedSeq(1L))
  }

  test("should answer a statement without a table result as finished with no batches") {
    val r = submit("from [[1]] as t(a) save to native_saved")
    r.statusCode shouldBe 204
    r.header(P.BatchCountHeader) shouldBe Some("0")
  }

  test("should report a failed query with its status code") {
    val r = submit("from table_that_does_not_exist")
    r.statusCode shouldBe 400
    r.header(P.ErrorCodeHeader) shouldBe Some("TABLE_NOT_FOUND")
    r.contentAsString.get shouldContain "table_that_does_not_exist"
  }

  test("should answer a wrong slug, another user, and an unknown id alike") {
    val (id, slug) = idAndSlug(submit("from unnest(range(0, 20000)) as t(i)"))
    fetch(id, slug, 1).statusCode shouldBe 200
    val wrongSlug = fetch(id, "AAAAAAAAAAAAAAAAAAAAAA", 0)
    val otherUser = fetch(id, slug, 0, as = bob)
    val unknownId = fetch("20261214_000000_99999_xxxxx", slug, 0)
    Seq(wrongSlug, otherUser, unknownId).map(_.statusCode) shouldBe Seq(410, 410, 410)
    wrongSlug.contentAsString shouldBe
      unknownId.contentAsString.map(_.replace("20261214_000000_99999_xxxxx", id))
    post(P.cancelPath(id, slug), as = Some(bob)).statusCode shouldBe 410
    post(P.closePath(id, slug), as = Some(bob)).statusCode shouldBe 410
  }

  test("should answer readers of a cancelled query with the cancellation") {
    val (id, slug) = idAndSlug(submit("from unnest(range(0, 20000)) as t(i)"))
    engineService.cancel(id, alice)
    val r = fetch(id, slug, 1)
    r.statusCode shouldBe 400
    r.header(P.ErrorCodeHeader) shouldBe Some("QUERY_CANCELLED")
  }

  test("should cancel a running query when its client cancels it or closes its result") {
    // Runs for minutes unless it is cancelled
    val slow =
      """from unnest(range(0, 200000)) as a(i)
        |join unnest(range(0, 200000)) as b(j) on i % 1000 < j % 999
        |agg _.count as n""".stripMargin
    for path <- Seq(P.cancelPath, P.closePath) do
      val (id, slug) = idAndSlug(
        post(P.BasePath, requestCodec.toJson(StatementRequest(slow, waitMillis = Some(10L))))
      )
      engineService.statusOf(id).isFinished shouldBe false
      post(path(id, slug)).statusCode shouldBe 204
      val deadline = System.currentTimeMillis() + 30000
      while !engineService.statusOf(id).isFinished && System.currentTimeMillis() < deadline do
        Thread.sleep(10)
      engineService.statusOf(id) shouldBe QueryStatus.CANCELED
  }

  test("should refuse other methods and requests without an identity") {
    handler.answer(Request.get(P.BasePath)).statusCode shouldBe 405
    post(P.BasePath, """{"query": "select 1"}""", as = None).statusCode shouldBe 401
    post(s"${P.BasePath}/x/y/unknown").statusCode shouldBe 400
  }

  test("should return the same query and slug for a retried request id") {
    val body   = """{"query": "from [[1]] as t(a)", "requestId": "01JF0000000000000000000000"}"""
    val first  = post(P.BasePath, body)
    val second = post(P.BasePath, body)
    idAndSlug(first) shouldBe idAndSlug(second)
  }

  test("should repeat the outcome of a statement without rows for a retried request id") {
    def twice(query: String, id: String): Seq[Response] =
      val body = requestCodec.toJson(
        StatementRequest(query, requestId = Some(id), waitMillis = Some(30000L))
      )
      Seq.fill(2)(post(P.BasePath, body))
    val saved = twice("from [[1]] as t(a) save to saved_twice", "01JF0000000000000000000001")
    saved.map(_.statusCode) shouldBe Seq(204, 204)
    saved.map(_.header(P.RowCountHeader)).distinct.size shouldBe 1
    val failed = twice("from table_that_does_not_exist", "01JF0000000000000000000002")
    failed.map(_.statusCode) shouldBe Seq(400, 400)
    failed.map(_.contentAsString).distinct.size shouldBe 1
    // Reading again is safe with a new id, so no rows are kept
    twice("from [[1]] as t(a)", "01JF0000000000000000000003").map(_.statusCode) shouldBe
      Seq(200, 410)
  }

  test("should drop a result no one fetched within the idle timeout") {
    val service = newService(
      ConnectorConfig(name = "wvlet", `type` = "wvlet", default = true),
      small.withResultIdleTimeout(500.millis)
    )
    try
      val h               = StatementHandler(service)
      def ask(r: Request) = h.answer(r.withAttribute(Authenticator.identity, alice))
      val first           = ask(
        Request
          .post(P.BasePath)
          .withJsonContent(
            """{"query": "from unnest(range(0, 20000)) as t(i)", "waitMillis": 30000}"""
          )
      )
      val (id, slug) = idAndSlug(first)
      val result     = service.nativeResult(id, slug, alice).get
      val deadline   = System.currentTimeMillis() + 30000
      while !result.isDropped && System.currentTimeMillis() < deadline do
        Thread.sleep(10)
      ask(Request.post(P.batchPath(id, slug, 1))).statusCode shouldBe 410
    finally
      service.close()
  }

  private def submitWith(service: QueryService, query: String): Response = StatementHandler(service)
    .answer(
      Request
        .post(P.BasePath)
        .withJsonContent(requestCodec.toJson(StatementRequest(query, waitMillis = Some(10000L))))
        .withAttribute(Authenticator.identity, alice)
    )

  test("should fail a query that ends with a fatal error") {
    val service = newService(
      ConnectorConfig(name = "wvlet", `type` = "wvlet", default = true),
      small,
      folder = IOPath.parse(s"${workDir}/results-fatal"),
      listener =
        (e: QueryEvent) =>
          if e.eventType == QueryEventType.STARTED then
            throw NoClassDefFoundError("no driver")
    )
    try
      val r = submitWith(service, "from [[1]] as t(a)")
      r.header(P.ErrorCodeHeader).isDefined shouldBe true
      r.contentAsString.get shouldContain "no driver"
      // The reader gets the error just before the status changes
      val id       = r.header(P.QueryIdHeader).get
      val deadline = System.currentTimeMillis() + 30000
      while !service.statusOf(id).isFinished && System.currentTimeMillis() < deadline do
        Thread.sleep(20)
      service.statusOf(id) shouldBe QueryStatus.FAILED
    finally
      service.close()
  }

  test("should take a query although the result of an old one can't be deleted") {
    val folder  = IOPath.parse(s"${workDir}/results-undeletable")
    val service = newService(
      ConnectorConfig(name = "wvlet", `type` = "wvlet", default = true),
      small.withResultMemoryPerQuery(0).withFinishedQueryRetention(1.millis),
      folder = folder
    )
    val (id, slug) = idAndSlug(submitWith(service, "from unnest(range(0, 20000)) as t(i)"))
    val spilled    = java.io.File((folder / id).path)
    try
      val deadline = System.currentTimeMillis() + 30000
      while !service.statusOf(id).isFinished && System.currentTimeMillis() < deadline do
        Thread.sleep(20)
      spilled.list().nonEmpty shouldBe true
      // No effect for root, for whom this test proves nothing
      spilled.setWritable(false)
      Thread.sleep(20)
      submitWith(service, "from [[1]] as t(a)").statusCode shouldBe 200
      service.nativeResult(id, slug, alice) shouldBe None
    finally
      spilled.setWritable(true)
      service.close()
  }

  test("should cap and mark rows of a query on another engine") {
    val service = newService(
      ConnectorConfig(
        name = "duckdb",
        `type` = "duckdb",
        default = true,
        catalog = Some("memory"),
        schema = Some("main")
      ),
      small.withResultRowCap(2)
    )
    try
      val h = StatementHandler(service)
      val r = h.answer(
        Request
          .post(P.BasePath)
          .withJsonContent(
            """{"query": "select * from (values (1, 'a'), (2, 'b'), (3, 'c')) as t(id, name) order by id", "language": "sql", "waitMillis": 30000}"""
          )
          .withAttribute(Authenticator.identity, alice)
      )
      r.statusCode shouldBe 200
      r.header(P.TruncatedHeader) shouldBe Some("true")
      ResultArrow.decode(r.contentAsBytes.get).rows shouldBe
        IndexedSeq(IndexedSeq(1L, "a"), IndexedSeq(2L, "b"))
    finally
      service.close()
  }

  override def afterAll: Unit =
    engineService.close()
    FileSystem.deleteRecursively(resultFolder)

  private def withOltpHandler[A](body: StatementHandler => A): A =
    val service = newService(
      ConnectorConfig(name = "wvlet", `type` = "wvlet", default = true),
      small.withMaxRunningQueries(4),
      Seq(
        ConnectorConfig(
          name = "app",
          `type` = "oltp",
          properties = Map(
            "ddl" -> "create table accounts (id bigint primary key, balance bigint);"
          )
        )
      ),
      folder = IOPath.parse(s"${workDir}/results-oltp")
    )
    try body(StatementHandler(service))
    finally service.close()

  private def submitTo(h: StatementHandler, query: String, session: String): Response = h.answer(
    Request
      .post(P.BasePath)
      .withJsonContent(
        requestCodec.toJson(
          StatementRequest(query, sessionId = Some(session), waitMillis = Some(30000L))
        )
      )
      .withAttribute(Authenticator.identity, alice)
  )

  test("should run a whole transaction block in one request") {
    withOltpHandler { h =>
      val r = submitTo(
        h,
        """transaction {
          |  append to app.accounts { from [[1, 100], [2, 100]] as t(id, balance) }
          |  from app.accounts where id = 1 update balance = balance - 30
          |  from app.accounts where id = 2 update balance = balance + 30
          |  from app.accounts select id, balance order by id
          |}""".stripMargin,
        "s1"
      )
      r.statusCode shouldBe 200
      r.header(P.BatchCountHeader) shouldBe Some("1")
      ResultArrow.decode(r.contentAsBytes.get).rows shouldBe
        IndexedSeq(IndexedSeq(1L, 70L), IndexedSeq(2L, 130L))
      // A block without a last query answers with no batch
      submitTo(h, "transaction {\n  from app.accounts where id = 1 update balance = 0\n}", "s2")
        .statusCode shouldBe 204
      val after = submitTo(h, "from app.accounts where id = 1 select balance", "s2")
      ResultArrow.decode(after.contentAsBytes.get).rows shouldBe IndexedSeq(IndexedSeq(0L))
    }
  }

  test("should re-run the conflicting blocks of concurrent clients") {
    withOltpHandler { h =>
      submitTo(h, "append to app.accounts { from [[1, 0]] as t(id, balance) }", "s0")
      val (clients, rounds) = (4, 25)
      val pool              = Executors.newFixedThreadPool(clients)
      val codes             =
        try (1 to clients)
            .map { c =>
              pool.submit(
                (
                    () =>
                      (1 to rounds).map { _ =>
                        val r = submitTo(
                          h,
                          """transaction {
                            |  from app.accounts where id = 1 update balance = balance + 1
                            |  from app.accounts where id = 1 select balance
                            |}""".stripMargin,
                          s"c${c}"
                        )
                        r.header(P.ErrorCodeHeader).getOrElse("OK")
                      }
                ): Callable[Seq[String]]
              )
            }
            .flatMap(_.get())
        finally pool.shutdown()
      codes.toSet.diff(Set("OK", "COMMIT_CONFLICT")) shouldBe Set.empty
      val committed = codes.count(_ == "OK")
      val r         = submitTo(h, "from app.accounts where id = 1 select balance", "s0")
      ResultArrow.decode(r.contentAsBytes.get).rows shouldBe
        IndexedSeq(IndexedSeq(committed.toLong))
      // Without re-runs, about half of these blocks would fail
      (committed >= clients * rounds * 9 / 10) shouldBe true
    }
  }

  test("should answer any request that isn't one with the client's error") {
    // A valid request would run a changed query
    def isRequest(body: String): Boolean = scala.util.Try(requestCodec.fromJson(body)).isSuccess
    val body                             = requestCodec.toJson(
      StatementRequest("select 1", language = Some("sql"), waitMillis = Some(10L))
    )
    fuzzString("statement-body")
      .withSeed(1)
      .withSeeds(body) { b =>
        if !isRequest(b) then
          post(P.BasePath, b).statusCode shouldBe 400
      }
    fuzzString("statement-path")
      .withSeed(1)
      .withSeeds("/q1/s1/batch/0", "/q1/s1/cancel") { p =>
        val status = post(s"${P.BasePath}/x${p}", "{").statusCode
        (status >= 400 && status < 500) shouldBe true
      }
  }

end StatementHandlerTest
