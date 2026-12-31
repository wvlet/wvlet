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
import wvlet.lang.api.v1.query.QueryRequest
import wvlet.lang.api.v1.query.QueryStatus
import wvlet.lang.api.v1.query.StatementProtocol
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.runner.ThreadManager
import wvlet.lang.runner.WvletScriptRunnerConfig
import wvlet.lang.runner.activity.InMemoryItemStore
import wvlet.lang.runner.activity.TaskQueue
import wvlet.lang.runner.connector.ConnectorProvider
import wvlet.lang.server.auth.Authenticator
import wvlet.uni.http.Request
import wvlet.lang.api.v1.query.QueryListRequest
import wvlet.uni.http.Response
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.json.JSON
import wvlet.uni.json.JSON.*
import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.util.concurrent.ConcurrentLinkedQueue
import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*

/** The HTTP query API over its handler, with small batches so that results span many of them */
class QueryHttpApiTest extends UniTest:

  private val workDir = "target/query-http-api-test"
  FileSystem.createDirectoryIfNotExists(IOPath.parse(workDir))
  private val workEnv = WorkEnv(path = workDir)

  private val engine = ConnectorConfig(name = "wvlet", `type` = "wvlet", default = true)
  private val duckdb = ConnectorConfig(
    name = "duckdb",
    `type` = "duckdb",
    default = true,
    catalog = Some("memory"),
    schema = Some("main")
  )

  private val small = QueryManagerConfig()
    .withResultBatchBytes(4096)
    .withResultMemoryPerQuery(16384)

  private val events = ConcurrentLinkedQueue[QueryEvent]()

  private def newService(
      name: String,
      connector: ConnectorConfig = engine,
      config: QueryManagerConfig = small
  ): QueryService =
    val sessions = ScriptRunnerSessions(
      workEnv,
      WvletScriptRunnerConfig(
        interactive = false,
        profile = Profile(name = "test", connectors = Seq(connector)),
        catalog = connector.catalog,
        schema = connector.schema
      ),
      ConnectorProvider(workEnv),
      ThreadManager(),
      TaskQueue(InMemoryItemStore()),
      ScriptRunnerSessions.DefaultIdleTimeout
    )
    QueryService(
      sessions,
      config,
      e => events.add(e),
      QueryIdGenerator(),
      resultFolder = IOPath.parse(s"${workDir}/${name}")
    )

  private class Api(val service: QueryService) extends AutoCloseable:
    private val handler = QueryHttpApi(service, (_, _) => None)

    def post(path: String, body: String, as: Principal = alice): Response = handler.answer(
      Request.post(path).withJsonContent(body).withAttribute(Authenticator.identity, as)
    )

    def json(path: String, body: String, as: Principal = alice, status: Int = 200): JSONObject =
      val r = post(path, body, as)
      if r.statusCode != status then
        fail(s"${path} answered ${r.statusCode}: ${r.contentAsString.getOrElse("")}")
      JSON.parse(r.contentAsString.get).asInstanceOf[JSONObject]

    /** Submit, and give the query's id and its first page token */
    def submit(query: String, fields: String = "", as: Principal = alice): (String, String) =
      val r = json("/v1/queries", s"""{"query":${JSONString(query).toJSON}${fields}}""", as)
      (text(r, "queryId"), text(r, "nextPageToken"))

    def page(id: String, token: String, fields: String = "", status: Int = 200): JSONObject = json(
      s"/v1/queries/${id}/results",
      s"""{"pageToken":"${token}","waitMillis":30000${fields}}""",
      status = status
    )

    def pages(id: String, token: String, fields: String = ""): Seq[JSONObject] =
      Iterator
        .iterate(Option(page(id, token, fields)))(
          _.filter(_.get("nextPageToken").isDefined)
            .map(p => page(id, text(p, "nextPageToken"), fields))
        )
        .takeWhile(_.isDefined)
        .flatten
        .toSeq

    override def close(): Unit = service.close()

  end Api

  private val alice = Principal(user = "alice@example.com")
  private val bob   = Principal(user = "bob@example.com")
  private val api   = Api(newService("results"))

  override def afterAll: Unit = api.close()

  private def text(o: JSONObject, name: String): String =
    o.get(name) match
      case Some(s: JSONString) =>
        s.v
      case other =>
        fail(s"no ${name}: ${other}")

  private def rowsOf(o: JSONObject): Seq[JSONValue] = o.get("rows").get.asInstanceOf[JSONArray].v

  private def errorOf(o: JSONObject): JSONObject = o.get("error").get.asInstanceOf[JSONObject]

  private def codeOf(o: JSONObject): String = text(errorOf(o), "code")

  test("run a query, and read its only page") {
    val (id, token) = api.submit("from [[1, 'a'], [2, null]] as t(id, name)")
    val p           = api.page(id, token)
    p.toJSON shouldBe
      s"""{"queryId":"${id}","status":"FINISHED","columns":[{"name":"id","type":"int"},{"name":"name","type":"string"}],"rows":[[1,"a"],[2,null]],"rowCount":2}"""
    // The rows can be read again
    api.page(id, token).toJSON shouldBe p.toJSON
  }

  test("page through many batches without losing or repeating a row") {
    val (id, token) = api.submit("from unnest(range(0, 20000)) as t(i) select i order by i")
    val all         = api.pages(id, token, ""","maxRows":300""")
    all.map(rowsOf(_).size).max shouldBe 300
    all.flatMap(rowsOf).map(_.toJSON) shouldBe (0 until 20000).map(i => s"[${i}]")
    all.last.get("rowCount").map(_.toJSON) shouldBe Some("20000")
    // The last page with rows is known to be the last one
    rowsOf(all.last).nonEmpty shouldBe true
  }

  test("keep every digit, and write what JSON has no number for as strings") {
    val (id, token) = api.submit(
      """select 9223372036854775807 as l, cast('12345678901234567890.12' as decimal(38,2)) as d,
        |  cast('NaN' as double) as nan, cast('-Infinity' as double) as inf, 0.5e0 as f,
        |  true as b, date '2026-01-31' as day, 'q"\' as s, array[1, null] as xs""".stripMargin,
      ""","language":"sql""""
    )
    rowsOf(api.page(id, token)).map(_.toJSON) shouldBe
      Seq(
        """[9223372036854775807,"12345678901234567890.12","NaN","-Infinity",0.5,true,"2026-01-31","q\"\\",[1,null]]"""
      )
  }

  test("write CSV with one header, and tell null from an empty string") {
    val (id, token) = api.submit("from [[1, 'a,b'], [2, ''], [3, null]] as t(id, name) order by id")
    def csv(t: String) = api.post(
      s"/v1/queries/${id}/results",
      s"""{"pageToken":"${t}","format":"csv","maxRows":2,"waitMillis":30000}"""
    )
    val first = csv(token)
    first.header("Content-Type") shouldBe Some("text/csv; charset=utf-8")
    first.contentAsString shouldBe Some("id,name\n1,\"a,b\"\n2,\"\"\n")
    val second = csv(first.header(QueryHttpApi.NextPageTokenHeader).get)
    second.contentAsString shouldBe Some("3,\n")
    second.header(QueryHttpApi.NextPageTokenHeader) shouldBe None
    second.header(QueryHttpApi.RowCountHeader) shouldBe Some("3")
  }

  test("answer a statement without rows, and keep its schema for a query with none") {
    val (saved, t1) = api.submit("from [[1]] as t(a) save to http_saved")
    val p           = api.page(saved, t1)
    rowsOf(p) shouldBe Nil
    p.get("columns") shouldBe None
    p.get("nextPageToken") shouldBe None
    val (none, t2) = api.submit("from [[1]] as t(a) where a > 1")
    val q          = api.page(none, t2)
    rowsOf(q) shouldBe Nil
    q.get("columns").get.toJSON shouldBe """[{"name":"a","type":"int"}]"""
  }

  test("report a failed query with its code and position, also to a reader that waits") {
    // The reader arrives before the query fails about as often as after it
    (1 to 10).foreach { i =>
      val (id, token) = api.submit(s"-- a comment\nfrom no_such_table_${i}")
      val e           = errorOf(api.page(id, token, status = 400))
      text(e, "code") shouldBe "TABLE_NOT_FOUND"
      text(e, "message") shouldContain s"no_such_table_${i}"
      (e.get("line"), e.get("column")) shouldBe (Some(JSONLong(2)), Some(JSONLong(6)))
      val s = api.json(s"/v1/queries/${id}/status", "")
      text(s, "status") shouldBe "FAILED"
      errorOf(s).toJSON shouldBe e.toJSON
    }
  }

  test("wait for the end in the submit and in the status") {
    val r = api.json("/v1/queries", """{"query":"from [[1]] as t(a)","waitMillis":30000}""")
    text(r, "status") shouldBe "FINISHED"
    val s = api.json(s"/v1/queries/${text(r, "queryId")}/status", """{"waitMillis":30000}""")
    s.v.map(_._1) shouldBe
      Seq("queryId", "status", "createdAt", "startedAt", "completedAt", "runMillis", "rowCount")
  }

  test("answer the same query for a request id sent again, and refuse it for another request") {
    // Any text is an id, not only a ULID
    Seq("job-42", "01JF0000000000000000000000", "6f1c0c1e-5b2f-4c59-9f0e-1d3b7a0c9a11").foreach {
      requestId =>
        val field = s""","requestId":"${requestId}""""
        val first = api.submit("from [[1]] as t(a)", field)
        api.submit("from [[1]] as t(a)", field) shouldBe first
        Seq(
          s"""{"query":"from [[2]] as t(a)"${field}}""",
          s"""{"query":"from [[1]] as t(a)","sessionId":"s2"${field}}""",
          s"""{"query":"from [[1]] as t(a)","language":"auto"${field}}"""
        ).foreach { body =>
          val e = api.json("/v1/queries", body, status = 400)
          text(errorOf(e), "message") shouldContain "used for another request"
        }
        // Another user's ids are their own
        (api.submit("from [[1]] as t(a)", field, bob)._1 == first._1) shouldBe false
    }
  }

  private def submitted(query: String, params: String, fields: String = ""): JSONObject = api.json(
    "/v1/queries",
    s"""{"query":${JSONString(query).toJSON},"params":${params},"waitMillis":30000${fields}}"""
  )

  test("bind parameters of every type as values") {
    def valueOf(param: String, language: String): String =
      val r = submitted("select ? as v", s"[${param}]", s""","language":"${language}"""")
      rowsOf(api.page(text(r, "queryId"), text(r, "nextPageToken"))).map(_.toJSON).mkString
    for language <- Seq("wvlet", "sql", "auto") do
      Seq(
        """"pear""""                                               -> """["pear"]""",
        """"x' or '1'='1""""                                       -> """["x' or '1'='1"]""",
        """"?""""                                                  -> """["?"]""",
        "3"                                                        -> "[3]",
        "-9007199254740993"                                        -> "[-9007199254740993]",
        "true"                                                     -> "[true]",
        "null"                                                     -> "[null]",
        """{"type":"date","value":"2026-01-31"}"""                 -> """["2026-01-31"]""",
        """{"type":"decimal","value":"12345678901234567890.12"}""" ->
          """["12345678901234567890.12"]"""
      ).foreach((param, row) =>
        (language, param, valueOf(param, language)) shouldBe (language, param, row)
      )
  }

  test("never run a query whose parameters don't fit") {
    val query = "from [[1]] as t(a) where a = ? save to params_refused"
    Seq(
      "[]"                                -> "1 parameter (?), but 0 values",
      "[1,2]"                             -> "2 values",
      "[[1]]"                             -> "Parameter 1",
      """[{"type":"date"}]"""             -> "Parameter 1",
      """[{"type":"blob","value":"x"}]""" -> "unknown type",
      """{"a":1}"""                       -> "params must be an array"
    ).foreach { (params, message) =>
      val body = s"""{"query":${JSONString(query).toJSON},"params":${params}}"""
      val e    = errorOf(api.json("/v1/queries", body, status = 400))
      text(e, "code") shouldBe "INVALID_ARGUMENT"
      text(e, "message") shouldContain message
    }
    val r = api.json("/v1/queries", """{"query":"from params_refused","waitMillis":30000}""")
    text(errorOf(r), "code") shouldBe "TABLE_NOT_FOUND"
  }

  test("tell a request id with other values from the same request") {
    val query = "from [[1], [2]] as t(a) where a = ?"
    val id    = ""","requestId":"with-params""""
    val first = text(submitted(query, "[1]", id), "queryId")
    text(submitted(query, "[1]", id), "queryId") shouldBe first
    Seq(""","params":[2]""", "").foreach { params =>
      val body = s"""{"query":"${query}"${params}${id}}"""
      text(errorOf(api.json("/v1/queries", body, status = 400)), "message") shouldContain
        "used for another request"
    }
  }

  test("report the place of an error in the text that was sent") {
    val query = "from [[1]] as t(a)\nwhere a = ? and no_such_column = ?"
    val e     = errorOf(submitted(query, """[1234567,"a long value"]"""))
    (e.get("line"), e.get("column")) shouldBe (Some(JSONLong(2)), Some(JSONLong(17)))
    text(e, "message") shouldNotContain "a long value"
  }

  test("show the text with its ? and no value to others") {
    val value = "zz-confidential"
    // The value is in the SQL, the plan, and the message of the failed cast
    val queries = Seq(
      "from [['a']] as t(a) where a != ?"             -> "FINISHED",
      "from [[1]] as t(a) select cast(? as int) as b" -> "FAILED"
    )
    queries.foreach { (query, status) =>
      val r  = submitted(query, s"""["${value}"]""")
      val id = text(r, "queryId")
      text(r, "status") shouldBe status
      r.toJSON shouldNotContain value
      val detail = api.service.detail(id, alice)
      detail.query shouldBe query
      detail.toString shouldNotContain value
      val listed = api.service.list(QueryListRequest(), alice)
      listed.toString shouldNotContain value
      listed.queries.find(_.queryId == id).map(_.queryHead) shouldBe Some(query)
    }
    events.asScala.map(_.toString).filter(_.contains(value)) shouldBe Nil
    events.asScala.flatMap(_.query).toSet.contains(queries.head._1) shouldBe true
  }

  test("keep the values out of the server's log, also those of a kept model") {
    val value   = "xx-confidential"
    val session = ""","sessionId":"kept""""
    val file    = Files.createTempDirectory("params-log").resolve("captured.log")
    val log     =
      CapturedLog.of(file) {
        for language <- Seq("wvlet", "sql", "auto") do
          val fields = s""","language":"${language}""""
          Seq("select ? as a", "select cast(? as int) as a", "select no_such_column + ? as a")
            .foreach(q => submitted(q, s"""["${value}"]""", fields))
        val model = "model kept_m = { from [['a']] as t(a) where a != ? }"
        text(submitted(model, s"""["${value}"]""", session), "status") shouldBe "FINISHED"
        val r = submitted("from kept_m where a != 'in-the-text'", "[]", session)
        text(r, "status") shouldBe "FINISHED"
        val detail = api.service.detail(text(r, "queryId"), alice)
        detail.enginePlans.mkString shouldContain "***"
        detail.toString shouldNotContain value
      }
    // The control: queries are in this log
    log shouldContain "in-the-text"
    log.linesIterator.filter(_.contains(value)).map(_.take(300)).toSeq shouldBe Nil
  }

  test("leave the next queries of the session as they are") {
    val session = ""","sessionId":"next""""
    submitted("from [[10]] as t(n) where n = ?", "[10]", session)
    val r     = submitted("from [[10]] as t(n) where n = 10", "[]", session)
    val plans = api.service.detail(text(r, "queryId"), alice).enginePlans.mkString
    plans shouldContain "10"
    plans shouldNotContain "***"
  }

  test("hide a value that an error quotes in part") {
    val a     = Api(newService("params-duckdb", duckdb))
    val value = s"first line\\nsecond-${"y" * 200}-line"
    val query = "from [[1]] as t(a) select cast(? as int) as b"
    val body  = s"""{"query":"${query}","params":["${value}"],"waitMillis":30000}"""
    try
      val r = a.json("/v1/queries", body)
      text(r, "status") shouldBe "FAILED"
      val detail = a.service.detail(text(r, "queryId"), alice).toString
      Seq("first line", "second-", "yyyy").filter(detail.contains(_)) shouldBe Nil
    finally
      a.close()
  }

  test("take an empty list of parameters as none") {
    val id    = ""","requestId":"no-params""""
    val query = "from [[1]] as t(a)"
    text(submitted(query, "[]", id), "queryId") shouldBe api.submit(query, id)._1
  }

  test("answer another user, a wrong token, and an unknown id alike") {
    val (id, token) = api.submit("from [[1]] as t(a)")
    val unknown     = "20261214_000000_99999_xxxxx"
    val wrong       = "AAAAAAAAAAAAAAAAAAAAAA.0.0"
    def ask(id: String, call: String, as: Principal, t: String = token): String =
      val body =
        if call == "results" then
          s"""{"pageToken":"${t}"}"""
        else
          ""
      api.json(s"/v1/queries/${id}/${call}", body, as, status = 404).toJSON.replace(id, "<id>")
    val answers =
      Seq("results", "status", "cancel").flatMap(c =>
        Seq(ask(id, c, bob), ask(unknown, c, alice))
      ) :+ ask(id, "results", alice, wrong)
    answers.distinct shouldBe
      Seq("""{"error":{"code":"QUERY_NOT_FOUND","message":"Query not found: <id>"}}""")
    // The control: its own user reads it, and the others didn't cancel it
    rowsOf(api.page(id, token)).size shouldBe 1
  }

  test("don't let the id alone read rows of the native protocol") {
    val (id, _) = api.service.enqueueNative(QueryRequest(query = "from [[1]] as t(a)"), alice)
    text(
      errorOf(api.json(s"/v1/queries/${id}/results", "{}", status = 400)),
      "message"
    ) shouldContain "pageToken"
    text(api.json(s"/v1/queries/${id}/status", """{"waitMillis":30000}"""), "status") shouldBe
      "FINISHED"
  }

  test("never run a request that it refuses") {
    def kept   = api.service.list(QueryListRequest()).queries.size
    val before = kept
    Seq("60001", "\"1\"", "-1").foreach { wait =>
      api.json("/v1/queries", s"""{"query":"select 1","waitMillis":${wait}}""", status = 400)
    }
    kept shouldBe before
    // The control
    api.submit("select 1 as a")
    kept shouldBe before + 1
  }

  test("answer with stored rows at once while the query runs on") {
    val (id, token) = api.submit(trickle)
    api.page(id, token, ""","maxRows":1""")
    val start = System.nanoTime()
    api.page(id, token, ""","maxRows":1""").get("nextPageToken").isDefined shouldBe true
    (System.nanoTime() - start) / 1000000L < 10000L shouldBe true
    api.service.statusOf(id) shouldBe QueryStatus.RUNNING
    api.json(s"/v1/queries/${id}/cancel", "")
  }

  test("cancel a running query, and tell its reader") {
    val (id, token) = api.submit(trickle)
    text(api.json(s"/v1/queries/${id}/cancel", ""), "status") shouldBe "CANCELED"
    codeOf(api.page(id, token, status = 400)) shouldBe "QUERY_CANCELLED"
  }

  test("keep the rows of a finished query that is cancelled") {
    val (id, token) = api.submit("from [[1]] as t(a)")
    text(api.json(s"/v1/queries/${id}/status", """{"waitMillis":30000}"""), "status") shouldBe
      "FINISHED"
    text(api.json(s"/v1/queries/${id}/cancel", ""), "status") shouldBe "FINISHED"
    api.page(id, token).get("rows").get.toJSON shouldBe "[[1]]"
  }

  test("refuse requests it doesn't understand") {
    def refused(body: String, path: String = "/v1/queries"): String = text(
      errorOf(api.json(path, body, status = 400)),
      "message"
    )
    refused("""{"query":"select 1","requestID":"a"}""") shouldContain "Unknown field: requestID"
    refused("""{"query":"select ?","parameters":[1]}""") shouldContain "Unknown field: parameters"
    refused("{}") shouldContain "needs a query"
    refused("""{"query":1}""") shouldContain "query must be a string"
    refused("[]") shouldContain "must be a JSON object"
    refused("{") shouldContain "isn't valid JSON"
    refused("""{"query":"select 1","language":"python"}""") shouldContain "Unknown language"
    refused("""{"query":"select 1","waitMillis":60001}""") shouldContain "from 0 to 60000"
    refused(s"""{"query":"select 1","requestId":"${"x" * 129}"}""") shouldContain "128 characters"
    // As deep as a body can be
    refused("""{"query":""" + "[" * 60000) shouldContain "The request"
    val (id, token) = api.submit("from [[1]] as t(a)")
    val results     = s"/v1/queries/${id}/results"
    refused(s"""{"pageToken":"${token}","format":"xml"}""", results) shouldContain "json or csv"
    refused(s"""{"pageToken":"${token}","maxRows":0}""", results) shouldContain "maxRows"
    refused(s"""{"pageToken":"x"}""", results) shouldContain "Invalid pageToken"
    val slug = token.takeWhile(_ != '.')
    api.page(id, token)
    refused(s"""{"pageToken":"${slug}.0.2"}""", results) shouldContain "Invalid pageToken"
    refused(s"""{"pageToken":"${slug}.7.0"}""", results) shouldContain "Invalid pageToken"
    refused("""{"force":true}""", s"/v1/queries/${id}/cancel") shouldContain "takes no fields"
    api.post(s"/v1/queries/${id}/unknown", "").statusCode shouldBe 404
  }

  test("refuse other methods and requests without an identity") {
    val handler = QueryHttpApi(api.service, (_, _) => None)
    handler.answer(Request.get("/v1/queries")).statusCode shouldBe 405
    handler.answer(Request.get("/v1/queries/x/status")).statusCode shouldBe 405
    handler
      .answer(Request.post("/v1/queries").withJsonContent("""{"query":"select 1"}"""))
      .statusCode shouldBe 401
  }

  test("say when rows of another engine are cut") {
    val a = Api(newService("results-duckdb", duckdb, small.withResultRowCap(2)))
    try
      val (id, token) = a.submit(
        "select * from (values (1), (2), (3)) as t(id) order by id",
        ""","language":"sql""""
      )
      val p = a.page(id, token)
      rowsOf(p).size shouldBe 2
      p.get("truncated").map(_.toJSON) shouldBe Some("true")
      val s = a.json(s"/v1/queries/${id}/status", "")
      s.get("truncated").map(_.toJSON) shouldBe Some("true")
    finally
      a.close()
  }

  test("drop unread rows after the idle timeout, and stop a query that has some") {
    val a = Api(newService("results-idle", config = small.withResultIdleTimeout(500.millis)))
    try
      val (id, token) = a.submit("from [[1]] as t(a)")
      a.page(id, token)
      val (big, bigToken) = a.submit(trickle)
      // One sweep drops both, in any order. Asking for a page would keep its result for longer
      val results = Seq(id -> token, big -> bigToken).map((q, t) =>
        a.service.nativeResult(q, t.takeWhile(_ != '.'), alice).get
      )
      // Both the time without a reader and the sweep's period
      val deadline = System.nanoTime() + 20.seconds.toNanos
      while !results.forall(_.isDropped) && System.nanoTime() < deadline do
        Thread.sleep(50)
      a.service.statusOf(big) shouldBe QueryStatus.CANCELED
      codeOf(a.page(id, token, status = 410)) shouldBe "RESULT_EXPIRED"
      text(a.json(s"/v1/queries/${id}/status", ""), "status") shouldBe "FINISHED"
      codeOf(a.page(big, bigToken, status = 400)) shouldBe "QUERY_CANCELLED"
    finally
      a.close()
  }

  test("let a query without rows run on although nobody asks") {
    // The timeout passes many times while the query waits for its slot
    val a = Api(
      newService(
        "results-unread",
        config = small.withResultIdleTimeout(200.millis).withMaxRunningQueries(1)
      )
    )
    try
      val (blocker, _) = a.submit(slow, as = bob)
      val (waiting, _) = a.submit("from [[1]] as t(a) save to unread_saved")
      val (native, _)  = a.service.enqueueNative(QueryRequest(query = "from [[1]] as t(a)"), alice)
      // The control: a reader of the native protocol has to come
      val deadline = System.nanoTime() + 30.seconds.toNanos
      while a.service.statusOf(native) != QueryStatus.CANCELED && System.nanoTime() < deadline do
        Thread.sleep(20)
      a.service.statusOf(native) shouldBe QueryStatus.CANCELED
      a.service.statusOf(waiting) shouldBe QueryStatus.QUEUED
      a.service.statusOf(blocker) shouldBe QueryStatus.RUNNING
      a.service.cancel(blocker, bob)
      text(a.json(s"/v1/queries/${waiting}/status", """{"waitMillis":30000}"""), "status") shouldBe
        "FINISHED"
    finally
      a.close()
  }

  // Has rows early, and many minutes of work left
  private val trickle =
    """from unnest(range(0, 200000)) as a(i)
      |join unnest(range(0, 200000)) as b(j) on (i + j) % 100000 = 99999 and i % 7 < j % 11
      |select i, j""".stripMargin

  // Runs for minutes before its first row unless it is cancelled
  private val slow =
    """from unnest(range(0, 200000)) as a(i)
      |join unnest(range(0, 200000)) as b(j) on i % 1000 < j % 999
      |agg _.count as n""".stripMargin

  test("quote text of every kind") {
    val b = StringBuilder()
    QueryHttpApi.appendJson(b, Seq("a\n\"\u0000日本", Map("k\"" -> Seq(1L, Double.NaN)), None))
    JSON.parse(b.toString).toJSON shouldBe b.toString
    b.toString shouldContain "日本"
  }

end QueryHttpApiTest
