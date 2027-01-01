package wvlet.lang.compiler.analyzer.trino

import wvlet.lang.compiler.query.QueryMetric
import wvlet.lang.api.v1.query.ResourceUsage
import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.query.QueryAudit
import wvlet.lang.compiler.query.QueryProgressMonitor
import wvlet.lang.model.DataType
import wvlet.uni.http.Http
import wvlet.uni.http.HttpClientConfig
import wvlet.uni.http.HttpSyncClient
import wvlet.uni.http.Request
import wvlet.lang.compiler.connector.QueryState
import wvlet.uni.http.Response
import wvlet.uni.json.JSON
import wvlet.uni.json.JSON.JSONObject
import wvlet.uni.test.UniTest

/**
  * Protocol-level tests for [[TrinoQueryHandle]]'s streaming `batches()` iterator, driven by a fake
  * `HttpSyncClient` serving canned Trino client-protocol pages — no server needed, so the paging
  * behavior is verified on JVM, JS, and Native.
  */
class TrinoQueryHandleTest extends UniTest:

  private val trinoConfig = TrinoConfig(host = "localhost", user = "test")

  /** Serves canned response bodies by request URI; unknown URIs return 404. */
  private class FakePagingClient(pages: Map[String, String]) extends HttpSyncClient:
    var requests: List[Request]                   = Nil
    override def config: HttpClientConfig         = Http.client
    override def send(request: Request): Response =
      requests :+= request
      pages
        .get(request.uri)
        .map(body => Response.ok.withJsonContent(body))
        .getOrElse(Response.notFound)

    override def noRetry: HttpSyncClient                              = this
    override def withMaxRetry(maxRetries: Int): HttpSyncClient        = this
    override def withConfig(config: HttpClientConfig): HttpSyncClient = this

  private def page(json: String): JSONObject = JSON.parse(json).asInstanceOf[JSONObject]

  private val firstResponse = page("""{"id":"q1","nextUri":"/p1","stats":{"state":"RUNNING"}}""")

  private val multiPage = Map(
    "/p1" ->
      """{"id":"q1","columns":[{"name":"id","type":"bigint"}],
        |"data":[[1],[2]],"nextUri":"/p2","stats":{"state":"RUNNING","processedRows":2}}"""
        .stripMargin,
    "/p2" -> """{"id":"q1","data":[[3],[4]],"nextUri":"/p3","stats":{"state":"RUNNING"}}""",
    "/p3" -> """{"id":"q1","stats":{"state":"FINISHED"}}"""
  )

  private val emptyResult = Map(
    "/p1" ->
      """{"id":"q1","columns":[{"name":"id","type":"bigint"}],"nextUri":"/p2","stats":{"state":"RUNNING"}}""",
    "/p2" -> """{"id":"q1","stats":{"state":"FINISHED"}}"""
  )

  private def newHandle(pages: Map[String, String]): TrinoQueryHandle =
    val handle =
      new TrinoQueryHandle(FakePagingClient(pages), trinoConfig, QueryProgressMonitor.noOp):
        // The best-effort DELETE would hit a real network address; not under test here
        override protected def sendCancelRequest(uri: String): Unit = ()
    handle.consume(firstResponse)
    handle

  // What each statement used, as its monitor was told
  private class UsageMonitor extends QueryProgressMonitor:
    var ended                                               = List.empty[ResourceUsage]
    override def reportProgress(metric: QueryMetric): Unit  = ()
    override def statementEnded(usage: ResourceUsage): Unit = ended :+= usage

  private def usageOf(pages: Map[String, String])(
      f: TrinoQueryHandle => Unit
  ): List[ResourceUsage] =
    val monitor = UsageMonitor()
    val handle  =
      new TrinoQueryHandle(FakePagingClient(pages), trinoConfig, monitor):
        override protected def sendCancelRequest(uri: String): Unit = ()
    handle.consume(firstResponse)
    monitor.ended shouldBe Nil
    f(handle)
    handle.close()
    monitor.ended

  private val lastStats =
    """"stats":{"state":"FINISHED","cpuTimeMillis":12,"processedRows":4,"processedBytes":40,
      |"peakMemoryBytes":1000,"spilledBytes":0}""".stripMargin

  test("should report what a query used once, when it ended") {
    val used = ResourceUsage(Some(12000000L), Some(4L), Some(40L), Some(0L), Some(1000L))
    usageOf(multiPage + ("/p3" -> s"""{"id":"q1",${lastStats}}"""))(_.await()) shouldBe List(used)
    // A server that tells nothing leaves everything unknown
    usageOf(multiPage)(_.await()) shouldBe List(ResourceUsage.unknown)
    // Cancelled after its first page
    usageOf(multiPage)(_ => ()).size shouldBe 1
  }

  test("should report what a query used when it finished before its last rows were read") {
    val page =
      s"""{"id":"q1","columns":[{"name":"id","type":"bigint"}],"data":[[1]],"nextUri":"/p2",${lastStats}}"""
    usageOf(multiPage + ("/p1" -> page))(_.batches().next()).map(_.cpuNanos) shouldBe
      List(Some(12000000L))
  }

  test("should tell a lack of memory and a time limit from other errors") {
    def failing(name: String) = Map(
      "/p1" -> s"""{"id":"q1","error":{"errorName":"${name}","message":"m"},${lastStats}}"""
    )
    List(
      "EXCEEDED_LOCAL_MEMORY_LIMIT" -> StatusCode.RESOURCE_EXHAUSTED,
      "EXCEEDED_TIME_LIMIT"         -> StatusCode.OPERATION_TIMED_OUT,
      "USER_CANCELED"               -> StatusCode.QUERY_CANCELLED,
      "ADMINISTRATIVELY_KILLED"     -> StatusCode.QUERY_CANCELLED,
      "DIVISION_BY_ZERO"            -> StatusCode.QUERY_EXECUTION_FAILURE
    ).foreach { (name, code) =>
      val used =
        usageOf(failing(name)) { h =>
          val e = intercept[WvletLangException](h.await())
          e.statusCode shouldBe code
          e.getMessage shouldContain name
        }
      used.map(_.peakMemoryBytes) shouldBe List(Some(1000L))
    }
  }

  test("should stream one batch per Trino page carrying column metadata") {
    val handle  = newHandle(multiPage)
    val batches = handle.batches().toList
    batches.size shouldBe 2
    batches.foreach(b => b.columns.map(_.name.name) shouldBe List("id"))
    batches(0).rows.map(_.values) shouldBe List(List(Some("1")), List(Some("2")))
    batches(1).rows.map(_.values) shouldBe List(List(Some("3")), List(Some("4")))
  }

  test("should materialize the same rows through await()") {
    val result = newHandle(multiPage).await()
    result.rowCount shouldBe 4
    result.rows.flatMap(_.values.flatten) shouldBe List("1", "2", "3", "4")
  }

  test("should reject await() once streaming has begun") {
    val handle = newHandle(multiPage)
    handle.batches()
    intercept[IllegalStateException] {
      handle.await()
    }
  }

  test("should reject a second batches() call — the stream is single-pass") {
    val handle = newHandle(multiPage)
    handle.batches()
    intercept[IllegalStateException] {
      handle.batches()
    }
  }

  test("should return the materialized result as a single batch after await()") {
    val handle = newHandle(multiPage)
    handle.await().rowCount shouldBe 4
    val batches = handle.batches().toList
    batches.size shouldBe 1
    batches.head.rowCount shouldBe 4
  }

  test("should yield a single zero-row batch carrying the schema for an empty result") {
    val batches = newHandle(emptyResult).batches().toList
    batches.size shouldBe 1
    batches.head.rowCount shouldBe 0
    batches.head.columns.map(_.name.name) shouldBe List("id")
  }

  test("should stop streaming at the next page boundary after cancel()") {
    val handle = newHandle(multiPage)
    val it     = handle.batches()
    it.hasNext shouldBe true
    it.next().rowCount shouldBe 2
    handle.cancel()
    it.hasNext shouldBe false
  }

  test("should stay cancelled when a page arrives after cancel()") {
    def cancelledAtPage2(pages: Map[String, String]): TrinoQueryHandle =
      var handle: TrinoQueryHandle = null
      val client                   =
        new FakePagingClient(pages):
          override def send(request: Request): Response =
            if request.uri == "/p2" then
              handle.cancel()
            super.send(request)
      handle =
        new TrinoQueryHandle(client, trinoConfig, QueryProgressMonitor.noOp):
          override protected def sendCancelRequest(uri: String): Unit = ()
      handle.consume(firstResponse)
      handle

    val handle = cancelledAtPage2(multiPage)
    handle.await().rowCount shouldBe 4
    handle.state shouldBe QueryState.Canceled

    val failed = cancelledAtPage2(
      multiPage + (
        "/p2" ->
          """{"id":"q1","error":{"errorName":"USER_CANCELED","message":"m"},"stats":{"state":"FAILED"}}"""
      )
    )
    intercept[WvletLangException](failed.await()).statusCode shouldBe StatusCode.QUERY_CANCELLED
    failed.state shouldBe QueryState.Canceled
  }

  test("should keep decimal parameters and timestamp time zones of Trino column types") {
    Trino.parseTrinoType("decimal(10,2)") shouldBe
      DataType.DecimalType(DataType.IntConstant(10), DataType.IntConstant(2))
    Trino.parseTrinoType("timestamp(3) with time zone") shouldBe
      DataType.TimestampType(DataType.TimestampField.TIMESTAMP, withTimeZone = true)
    Trino.parseTrinoType("timestamp(3)") shouldBe
      DataType.TimestampType(DataType.TimestampField.TIMESTAMP, withTimeZone = false)
    Trino.parseTrinoType("varchar(100)") shouldBe DataType.StringType
    Trino.parseTrinoType("array(array(decimal(10,2)))") shouldBe
      DataType.ArrayType(
        DataType.ArrayType(DataType.DecimalType(DataType.IntConstant(10), DataType.IntConstant(2)))
      )
    Trino.parseTrinoType("array(varchar(3))") shouldBe DataType.ArrayType(DataType.StringType)
  }

  test("should send the query's audit as client tags on every page request") {
    val client = FakePagingClient(multiPage)
    val audit  = QueryAudit("alice", "q1")
    val handle = TrinoQueryHandle(client, trinoConfig, QueryProgressMonitor.noOp, Some(audit))
    handle.consume(firstResponse)
    handle.await()
    client.requests.map(_.uri) shouldBe List("/p1", "/p2", "/p3")
    client
      .requests
      .foreach { r =>
        r.header("X-Trino-Client-Tags") shouldBe Some("wvlet:user=alice,wvlet:query_id=q1")
        r.header("X-Trino-Source") shouldBe Some(trinoConfig.source)
      }
  }

  test("should send no client tags outside a server query") {
    val req = Trino.withTrinoHeaders(Trino.startRequest("select 1"), trinoConfig)
    req.hasHeader("X-Trino-Client-Tags") shouldBe false
  }

  // The requests sent when the first response of `config`'s server names `nextUri`
  private def follow(config: TrinoConfig, nextUri: String): (Option[String], List[Request]) =
    val client = FakePagingClient(Map(nextUri -> """{"id":"q1","stats":{"state":"FINISHED"}}"""))
    val handle =
      new TrinoQueryHandle(client, config, QueryProgressMonitor.noOp):
        override protected def sendCancelRequest(uri: String): Unit = ()
    handle.consume(page(s"""{"id":"q1","nextUri":"${nextUri}","stats":{"state":"RUNNING"}}"""))
    val error =
      try
        handle.await()
        None
      catch
        case e: WvletLangException =>
          Some(e.getMessage)
    (error, client.requests)

  private val https = TrinoConfig(host = "trino.example.com", port = 443, useHttps = true)

  test("should send credentials only to the server that the query was sent to") {
    val password  = https.withUser("u").withPassword("pw")
    val token     = https.withToken("tk")
    val plain     = TrinoConfig(host = "trino.example.com", port = 8080).withToken("tk")
    val elsewhere = List(
      "https://other.example.com/v1/statement/q1/1",
      "https://trino.example.com:8443/v1/statement/q1/1",
      "https://trino.example.com.other.org/v1/statement/q1/1",
      "https://trino.example.com@other.org/v1/statement/q1/1",
      "https://other.org\\\\@trino.example.com/v1/statement/q1/1",
      "http://trino.example.com/v1/statement/q1/1",
      "http://trino.example.com:443/v1/statement/q1/1",
      "//other.example.com/v1/statement/q1/1",
      "/\\\\other.example.com/v1/statement/q1/1",
      "ftp://trino.example.com/1"
    )
    for
      config <- List(password, token, plain, https)
      uri    <- elsewhere
    do
      val (error, requests) = follow(config, uri)
      if requests.nonEmpty || !error.exists(_.contains("doesn't send credentials there")) then
        fail(s"${uri} was asked for with ${config.baseUri}: ${error}")
  }

  test("should follow the pages of the server that the query was sent to") {
    val config = https.withToken("tk")
    List(
      "https://trino.example.com/v1/statement/q1/1",
      "https://TRINO.example.com:443/v1/statement/q1/1?a=b@c",
      "/v1/statement/q1/1"
    ).foreach { uri =>
      val (error, requests) = follow(config, uri)
      error shouldBe None
      requests.map(_.uri) shouldBe List(uri)
      requests.head.header("Authorization") shouldBe Some("Bearer tk")
    }
    // Without credentials, a plain server may name another host, as before
    val open = TrinoConfig(host = "localhost", port = 8080)
    follow(open, "http://127.0.0.1:8080/v1/statement/q1/1")._2.size shouldBe 1
  }

end TrinoQueryHandleTest
