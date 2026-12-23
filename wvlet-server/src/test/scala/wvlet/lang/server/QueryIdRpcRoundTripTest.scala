package wvlet.lang.server

import wvlet.lang.api.v1.frontend.FrontendApi
import wvlet.lang.api.v1.frontend.FrontendApi.QueryCancelRequest
import wvlet.lang.api.v1.frontend.FrontendApi.QueryInfoRequest
import wvlet.lang.api.v1.frontend.FrontendApi.QueryResponse
import wvlet.lang.api.v1.frontend.FrontendRPC
import wvlet.lang.api.v1.job.JobApi
import wvlet.lang.api.v1.job.JobRetryRequest
import wvlet.lang.api.v1.query.QueryDetailRequest
import wvlet.lang.api.v1.query.QueryInfo
import wvlet.lang.api.v1.query.QueryListRequest
import wvlet.lang.api.v1.query.QueryStatus
import wvlet.lang.api.v1.query.QueryRequest
import wvlet.lang.test.WvletDITest
import wvlet.uni.http.HttpServer
import wvlet.uni.http.rpc.RPCRouter
import wvlet.uni.util.ULID
import wvlet.uni.weaver.Weaver

import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.time.Instant

/**
  * Query ids (strings) and request ids (`wvlet.uni.util.ULID`) must survive the RPC round-trip.
  *
  * Lives in a dedicated spec because `QueryService` is `AutoCloseable`; sharing a spec with
  * `WvletServerTest` would shut its thread pool down between tests under per-test session scoping.
  */
class QueryIdRpcRoundTripTest extends WvletDITest:

  initDesign:
    _.add(WvletServer.testDesign)

  test("submitQuery returns a query id and the request id over RPC") {
    val client   = dep[FrontendRPC.RPCSyncClient]
    val request  = QueryRequest(query = "select 1")
    val response = client.FrontendApi.submitQuery(request)

    response.requestId shouldBe request.requestId
    QueryIdGenerator.isQueryId(response.queryId) shouldBe true
  }

  test("getQueryInfo serves structured result rows over RPC") {
    val client   = dep[FrontendRPC.RPCSyncClient]
    val response = client
      .FrontendApi
      .submitQuery(QueryRequest(query = "select 42 as answer, 'rpc' as via"))

    val deadline        = System.currentTimeMillis() + 30000
    var info: QueryInfo = client
      .FrontendApi
      .getQueryInfo(QueryInfoRequest(response.queryId, pageToken = "0"))
    while !info.status.isFinished && System.currentTimeMillis() < deadline do
      Thread.sleep(50)
      info = client
        .FrontendApi
        .getQueryInfo(QueryInfoRequest(response.queryId, pageToken = info.pageToken))
    info.status.isFailed shouldBe false

    // The Seq[Seq[Any]] rows must survive the Weaver round-trip over the wire
    val result = info.result.getOrElse(throw new AssertionError("result was not populated"))
    result.schema.map(_.name) shouldBe List("answer", "via")
    result.rows.size shouldBe 1
    result.rows.head.map(v => Option(v).map(_.toString).orNull) shouldBe List("42", "rpc")
  }

  test("resubmitting a request id returns the same query over RPC") {
    val client  = dep[FrontendRPC.RPCSyncClient]
    val request = QueryRequest(query = "select 1")
    val first   = client.FrontendApi.submitQuery(request)
    val again   = client.FrontendApi.submitQuery(request)
    again.queryId shouldBe first.queryId
  }

  private def submitJson(request: String): QueryResponse =
    val uri =
      s"http://localhost:${dep[HttpServer].localPort}/${classOf[FrontendApi].getName}/submitQuery"
    val response = HttpClient
      .newHttpClient()
      .send(
        HttpRequest
          .newBuilder(URI(uri))
          .header("Content-Type", "application/json")
          .POST(HttpRequest.BodyPublishers.ofString(s"""{"request":{"request":${request}}}"""))
          .build(),
        HttpResponse.BodyHandlers.ofString()
      )
    response.statusCode() shouldBe 200
    Weaver.of[QueryResponse].fromJson(response.body())

  test("queries submitted without a request id are separate queries") {
    val ids = Seq("""{"query":"select 1"}""", """{"query":"select 2"}""").map(submitJson)
    ids.map(_.queryId).distinct.size shouldBe 2
    ids.map(_.requestId).distinct.size shouldBe 2
  }

  test("a null request id counts as none") {
    val request = """{"query":"select 1","requestId":null}"""
    submitJson(request).queryId shouldNotBe submitJson(request).queryId
  }

  test("a null request id under another spelling counts as none, and other nulls are kept") {
    val request = """{"query":"select 1","request_id":null}"""
    submitJson(request).queryId shouldNotBe submitJson(request).queryId
    val other = """{"request":{"request":{"query":"select null","schema":null}}}"""
    NullRequestIds.drop(other) shouldBe other
  }

  test("a request id sent under another spelling is kept") {
    val id = ULID.newULID
    submitJson(s"""{"query":"select 1","request_id":"${id}"}""").requestId shouldBe id
  }

  test("job retries sent without a request id get one each") {
    val route = RPCRouter.of[JobApi](null).routes.find(_.path.endsWith("/retryJob")).get
    val sent  = Seq("", ""","requestId":null""").flatMap(id =>
      Seq.fill(2)(NullRequestIds.drop(s"""{"request":{"request":{"jobId":"j1"${id}}}}"""))
    )
    sent
      .map(b => route.codec.decodeParams(b).head.asInstanceOf[JobRetryRequest].requestId)
      .distinct
      .size shouldBe 4
  }

  test("status reports query counts over RPC") {
    val client = dep[FrontendRPC.RPCSyncClient]
    val status = client.FrontendApi.status
    (status.runningQueries >= 0) shouldBe true
    (status.queuedQueries >= 0) shouldBe true
  }

  test("cancelQuery is exposed over RPC") {
    val client   = dep[FrontendRPC.RPCSyncClient]
    val response = client.FrontendApi.submitQuery(QueryRequest(query = "select 1"))
    val info     = client.FrontendApi.cancelQuery(QueryCancelRequest(response.queryId))
    info.status.isFinished shouldBe true
  }

  test("listQueries, getQueryDetail, and getClusterInfo round-trip over RPC") {
    val client   = dep[FrontendRPC.RPCSyncClient]
    val response = client.FrontendApi.submitQuery(QueryRequest(query = "select 7 as rpc_list"))
    val deadline = System.currentTimeMillis() + 30000
    while !client
        .FrontendApi
        .getQueryInfo(QueryInfoRequest(response.queryId, pageToken = "0"))
        .status
        .isFinished && System.currentTimeMillis() < deadline
    do
      Thread.sleep(50)

    // Instants, enums in a Seq, and options must survive the Weaver round-trip
    val list = client
      .FrontendApi
      .listQueries(
        QueryListRequest(
          statuses = Seq(QueryStatus.FINISHED),
          createdAfter = Some(Instant.EPOCH),
          text = Some("rpc_list")
        )
      )
    list.queries.map(_.queryId) shouldBe Seq(response.queryId)
    list.queries.head.createdAt.isAfter(Instant.EPOCH) shouldBe true

    val detail = client.FrontendApi.getQueryDetail(QueryDetailRequest(response.queryId))
    detail.query shouldBe "select 7 as rpc_list"
    detail.summary.status shouldBe QueryStatus.FINISHED

    val cluster = client.FrontendApi.getClusterInfo
    QueryIdGenerator.isServerId(cluster.serverId) shouldBe true
    (cluster.queries.maxRunning > 0) shouldBe true
  }

end QueryIdRpcRoundTripTest
