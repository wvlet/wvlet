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

import wvlet.lang.test.WvletDITest
import wvlet.uni.http.HttpServer
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.json.JSON
import wvlet.uni.json.JSON.*

import java.io.IOException
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.nio.file.Files
import java.nio.file.Path
import java.util.concurrent.TimeUnit
import scala.jdk.CollectionConverters.*
import scala.util.Failure
import scala.util.Success
import scala.util.Try

/**
  * The HTTP query API of a server with users, as programs meet it: its OpenAPI file against real
  * answers, a client generated from that file, and the commands of the docs
  */
class WvletServerQueryApiTest extends WvletDITest:
  import WvletServerIdentityTest.*

  initDesign:
    _.add(
      WvletServer.testDesign(
        WvletServerConfig(apiKeys = Some(apiKeyFile), accessPolicy = Some(policyFile))
      )
    )

  private def url: String = s"http://127.0.0.1:${dep[HttpServer].localPort}"

  private val http = HttpClient.newHttpClient()

  private def post(
      path: String,
      body: String,
      key: Option[String] = Some(aliceKey),
      headers: Map[String, String] = Map.empty
  ): HttpResponse[String] =
    val r = HttpRequest
      .newBuilder(URI.create(url + path))
      .header("Content-Type", "application/json")
      .POST(HttpRequest.BodyPublishers.ofString(body))
    key.foreach(k => r.header("Authorization", s"Bearer ${k}"))
    headers.foreach((k, v) => r.header(k, v))
    http.send(r.build(), HttpResponse.BodyHandlers.ofString())

  private def json(r: HttpResponse[String]): JSONObject = JSON
    .parse(r.body())
    .asInstanceOf[JSONObject]

  private def text(r: HttpResponse[String], names: String*): String =
    names.foldLeft[JSONValue](json(r))((v, n) => v.asInstanceOf[JSONObject].get(n).get) match
      case JSONString(s) =>
        s
      case other =>
        other.toJSON

  private def submit(query: String, key: String = aliceKey): (String, String) =
    val r = post("/v1/queries", s"""{"query":${JSONString(query).toJSON}}""", Some(key))
    (text(r, "queryId"), text(r, "nextPageToken"))

  private val spec = OpenApiCheck(
    JSON
      .parse(FileSystem.readString(IOPath.parse("website/static/openapi.json")))
      .asInstanceOf[JSONObject]
  )

  test("answer as the OpenAPI file says") {
    val seen = scala.collection.mutable.Set.empty[(String, Int)]

    def check(
        template: String,
        id: String,
        body: String,
        status: Int,
        key: Option[String] = Some(aliceKey),
        isValid: Boolean = true
    ): HttpResponse[String] =
      val r = post(template.replace("{queryId}", id), body, key)
      if r.statusCode() != status then
        fail(s"${template} answered ${r.statusCode()}, not ${status}: ${r.body()}")
      spec.problemsOfResponse(template, status, r.body()) shouldBe Nil
      if body.nonEmpty then
        spec.problemsOfRequest(template, body).isEmpty shouldBe isValid
      seen += template -> status
      r

    val queries = "/v1/queries"
    val status  = "/v1/queries/{queryId}/status"
    val results = "/v1/queries/{queryId}/results"
    val cancel  = "/v1/queries/{queryId}/cancel"

    // Every field of the submit but `profile`, which is for admins
    val all = check(
      queries,
      "",
      """{"query":"select 1 as a, null as b","language":"sql","sessionId":"s1","requestId":"r-1",
        |"waitMillis":30000,"queue":"default","clientTag":"t","source":"test"}""".stripMargin,
      200
    )
    check(
      queries,
      "",
      """{"query":"select ? as a, ? as b, ? as c, ? as d, ? as e",
        |"params":["x",1.5,true,null,{"type":"date","value":"2026-01-31"}]}""".stripMargin,
      200
    )
    check(queries, "", """{"query":"select ?","params":[{"type":"date"}]}""", 400)
    text(all, "status") shouldBe "FINISHED"
    val (id, token) = (text(all, "queryId"), text(all, "nextPageToken"))
    check(status, id, """{"waitMillis":1000}""", 200)
    val page = check(
      results,
      id,
      s"""{"pageToken":"${token}","maxRows":10,"format":"json","waitMillis":1000}""",
      200
    )
    text(page, "rows") shouldBe "[[1,null]]"
    check(cancel, id, "", 200)
    val csv = post(s"/v1/queries/${id}/results", s"""{"pageToken":"${token}","format":"csv"}""")
    if csv.statusCode() != 200 then
      fail(s"No CSV: ${csv.statusCode()} ${csv.body()}")
    csv.headers().firstValue("Content-Type").get shouldBe "text/csv; charset=utf-8"
    csv.body() shouldBe "a,b\n1,\n"

    // A failed query: 200 for its state, and an error for its rows
    val failed  = check(queries, "", """{"query":"from no_such_table","waitMillis":30000}""", 200)
    val badId   = text(failed, "queryId")
    val badPage = s"""{"pageToken":"${text(failed, "nextPageToken")}"}"""
    text(failed, "error", "line") shouldBe "1"
    check(status, badId, "", 200)
    text(check(results, badId, badPage, 400), "error", "code") shouldBe "TABLE_NOT_FOUND"

    // Requests that aren't valid, without a token, and for queries of nobody
    check(queries, "", """{"sql":"select 1"}""", 400, isValid = false)
    check(status, id, """{"waitMillis":"1"}""", 400, isValid = false)
    check(cancel, "x", "", 404)
    check(status, "x", "{}", 404)
    check(results, "x", s"""{"pageToken":"${token}"}""", 404)
    Seq(queries, status, results, cancel).foreach { p =>
      check(p, id, "", 401, key = None)
      check(p, id, "", 401, key = Some("wrong"))
    }

    val paths = spec.paths.filter(QueryHttpApi.handles)
    paths.toSet shouldBe Set(queries, status, results, cancel)
    // The rest needs a server that is full, slow, or broken, or takes other checks
    val unseen =
      for
        p <- paths
        s <-
          spec.statusesOf(p) --
            seen.collect { case (`p`, s) =>
              s
            }
      yield s
    unseen.toSet.subsetOf(Set(400, 403, 410, 413, 429, 500)) shouldBe true
    spec.requestFields(queries) shouldBe QueryHttpApi.SubmitFields.toSet
    spec.requestFields(status) shouldBe QueryHttpApi.StatusFields.toSet
    spec.requestFields(results) shouldBe QueryHttpApi.ResultFields.toSet
    for path <- Seq(queries, status, results) do
      val wait = spec.requestLimits(path, "waitMillis")
      (wait - "default") shouldBe Map("minimum" -> 0L, "maximum" -> QueryHttpApi.MaxWaitMillis)
    spec.requestLimits(queries, "requestId") shouldBe
      Map("minLength" -> 1L, "maxLength" -> QueryHttpApi.MaxRequestIdLength.toLong)
    spec.requestLimits(results, "maxRows") shouldBe
      Map(
        "minimum" -> 1L,
        "maximum" -> QueryHttpApi.MaxPageRows,
        "default" -> QueryHttpApi.DefaultPageRows
      )
  }

  test("answer other users like for an unknown query, and never hand out rows by the id") {
    val (id, token) = submit("from [[42]] as t(a)")
    val asks = Seq("status" -> "", "cancel" -> "", "results" -> s"""{"pageToken":"${token}"}""")
    // dave is in another org, and bob in the same one
    for
      key          <- Seq(bobKey, daveKey)
      (call, body) <- asks
    do
      val r       = post(s"/v1/queries/${id}/${call}", body, Some(key))
      val unknown = post(s"/v1/queries/20261214_000000_99999_xxxxx/${call}", body, Some(key))
      r.statusCode() shouldBe 404
      r.body().replace(id, "<id>") shouldBe
        unknown.body().replace("20261214_000000_99999_xxxxx", "<id>")
    // The org's admin sees the state, but has no token for the rows
    post(s"/v1/queries/${id}/status", "", Some(carolKey)).statusCode() shouldBe 200
    val byId = post(s"/v1/queries/${id}/results", "{}", Some(carolKey))
    byId.statusCode() shouldBe 400
    byId.body().contains("42") shouldBe false
    // The control
    text(post(s"/v1/queries/${id}/results", s"""{"pageToken":"${token}"}"""), "rows") shouldBe
      "[[42]]"
  }

  test("refuse web pages of other sites and other methods, in the API's shape of an error") {
    val body    = """{"query":"from [[1]] as t(a)"}"""
    val headers = Seq(
      Map("Sec-Fetch-Site" -> "cross-site"),
      Map("Origin"         -> "https://evil.example.com")
    )
    headers.foreach { h =>
      val r = post("/v1/queries", body, headers = h)
      r.statusCode() shouldBe 403
      text(r, "error", "code") shouldBe "PERMISSION_DENIED"
      spec.problemsOfResponse("/v1/queries", 403, r.body()) shouldBe Nil
    }
    // The control: the server's own pages
    post("/v1/queries", body, headers = Map("Sec-Fetch-Site" -> "same-origin"))
      .statusCode() shouldBe 200
    Seq("/v1/queries", "/v1/queries/x/status", "/v1/queries/x/results").foreach { p =>
      val get = http.send(
        HttpRequest.newBuilder(URI.create(url + p)).GET().build(),
        HttpResponse.BodyHandlers.ofString()
      )
      get.statusCode() shouldBe 405
      text(get, "error", "code") shouldBe "INVALID_ARGUMENT"
    }
    val noToken = post("/v1/queries", body, key = None)
    noToken.headers().firstValue("WWW-Authenticate").isPresent shouldBe true
    text(noToken, "error", "code") shouldBe "UNAUTHENTICATED"
    // Never the web UI
    post("/v1/queries/x/y/z", "").statusCode() shouldBe 404
    text(post("/v1/queries/x/y/z", ""), "error", "code") shouldBe "INVALID_ARGUMENT"
  }

  test("refuse a request over the limit, as the docs say") {
    def sized(n: Int) = post("/v1/queries", s"""{"query":"select 1 -- ${"x" * n}"}""")
    sized(60 * 1024).statusCode() shouldBe 200
    // The server answers and closes the connection before it read the whole body, so a client that
    // still writes can lose the answer
    val tooLarge = Iterator
      .continually(Try(sized(70 * 1024)))
      .take(10)
      .collectFirst {
        case Success(r) =>
          r
        case Failure(e) if !e.isInstanceOf[IOException] =>
          throw e
      }
      .getOrElse(fail("The server never answered"))
    tooLarge.statusCode() shouldBe 413
    tooLarge.body().contains("\"error\"") shouldBe false
    spec.paths.foreach(p => spec.statusesOf(p) shouldContain 413)
  }

  test("keep secrets of the query out of its answers") {
    val (id, token) = submit("from 's3://user:hunter2@no-such/x.parquet?X-Amz-Signature=abc123'")
    val s           = post(s"/v1/queries/${id}/status", """{"waitMillis":30000}""")
    val r           = post(s"/v1/queries/${id}/results", s"""{"pageToken":"${token}"}""")
    text(s, "status") shouldBe "FAILED"
    Seq(s, r).foreach { x =>
      x.body().contains("hunter2") shouldBe false
      x.body().contains("abc123") shouldBe false
    }
  }

  test("run a query with a client generated from the OpenAPI file") {
    val generator = String(
      getClass.getResourceAsStream("/openapi-generator.path").readAllBytes(),
      "UTF-8"
    )
    val dir                  = Files.createTempDirectory("wvlet-openapi-client")
    val jdk                  = Path.of(sys.props("java.home"), "bin")
    def sources: Seq[String] =
      Files.walk(dir).iterator().asScala.map(_.toString).filter(_.endsWith(".java")).toSeq
    try
      run(
        dir,
        jdk.resolve("java").toString,
        "-jar",
        generator,
        "generate",
        "-g",
        "java",
        "--library",
        "native",
        "-i",
        Path.of("website/static/openapi.json").toAbsolutePath.toString,
        "-o",
        dir.resolve("client").toString,
        "--global-property",
        "models,apis,supportingFiles,modelDocs=false,apiDocs=false,modelTests=false,apiTests=false",
        "--additional-properties",
        "openApiNullable=false,apiPackage=client.api,modelPackage=client.model,invokerPackage=client"
      )
      // An annotation that the JDK doesn't have any more
      Files.createDirectories(dir.resolve("stub/javax/annotation"))
      Files.writeString(
        dir.resolve("stub/javax/annotation/Generated.java"),
        "package javax.annotation; public @interface Generated { String[] value(); String date() default \"\"; String comments() default \"\"; }"
      )
      Files.writeString(dir.resolve("Main.java"), generatedClientMain)
      run(
        dir,
        (
          Seq(
            jdk.resolve("javac").toString,
            "-proc:none",
            "-nowarn",
            "-cp",
            generator,
            "-d",
            dir.resolve("classes").toString
          ) ++ sources.filterNot(_.contains("/src/test/"))
        )*
      )
      val out = run(
        dir,
        jdk.resolve("java").toString,
        "-cp",
        s"${dir.resolve("classes")}${java.io.File.pathSeparator}${generator}",
        "Main",
        url,
        aliceKey
      )
      out.linesIterator.filter(_.startsWith("> ")).toSeq shouldBe
        Seq("> id:int,name:string", "> [1, a]", "> [2, null]", "> TABLE_NOT_FOUND 1:6")
    finally
      FileSystem.deleteRecursively(IOPath.parse(dir.toString))
    end try
  }

  private def generatedClientMain =
    """import client.*;
      |import client.api.QueriesApi;
      |import client.model.*;
      |import java.util.stream.Collectors;
      |
      |public class Main {
      |  public static void main(String[] args) throws Exception {
      |    ApiClient c = new ApiClient();
      |    c.updateBaseUri(args[0]);
      |    c.setRequestInterceptor(r -> r.header("Authorization", "Bearer " + args[1]));
      |    QueriesApi api = new QueriesApi(c);
      |    SubmitResponse q = api.submitQuery(
      |        new SubmitRequest().query("from [[1, 'a'], [2, null]] as t(id, name) order by id"));
      |    String page = q.getNextPageToken();
      |    while (page != null) {
      |      ResultPage p = api.getQueryResults(q.getQueryId(), new ResultsRequest().pageToken(page));
      |      if (p.getColumns() != null) {
      |        System.out.println("> " + p.getColumns().stream()
      |            .map(x -> x.getName() + ":" + x.getType()).collect(Collectors.joining(",")));
      |      }
      |      p.getRows().forEach(r -> System.out.println("> " + r));
      |      page = p.getNextPageToken();
      |    }
      |    SubmitResponse bad = api.submitQuery(
      |        new SubmitRequest().query("from no_such_table").waitMillis(30000L));
      |    System.out.println("> " + bad.getError().getCode() + " "
      |        + bad.getError().getLine() + ":" + bad.getError().getColumn());
      |  }
      |}
      |""".stripMargin

  test("run the commands of the docs") {
    val page    = FileSystem.readString(IOPath.parse("website/docs/usage/http-api.md"))
    val section = page.substring(page.indexOf("{#walkthrough}"), page.indexOf("\n## Calls"))
    val blocks  = """(?s)```(\w+)([^\n]*)\n(.*?)```""".r.findAllMatchIn(section).toSeq
    // The first block sets the reader's own values
    val commands = blocks.filter(_.group(1) == "bash").drop(1).map(_.group(3))
    val outputs  = blocks.filter(_.group(2).contains("Output")).map(_.group(3))
    commands.size shouldBe 7
    val dir = Files.createTempDirectory("wvlet-http-docs")
    try
      val out = run(
        dir,
        Map("WVLET_URL" -> url, "WVLET_API_TOKEN" -> rootKey),
        "bash",
        "-euo",
        "pipefail",
        "-c",
        commands.mkString("\n")
      )
      out shouldBe outputs.mkString
    finally
      FileSystem.deleteRecursively(IOPath.parse(dir.toString))
  }

  private def run(dir: Path, command: String*): String = run(
    dir,
    Map.empty[String, String],
    command*
  )

  private def run(dir: Path, env: Map[String, String], command: String*): String =
    val out = dir.resolve("out.txt")
    val b   = ProcessBuilder(command*)
      .directory(dir.toFile)
      .redirectErrorStream(true)
      .redirectOutput(out.toFile)
    b.environment().putAll(env.asJava)
    val p = b.start()
    try
      if !p.waitFor(120, TimeUnit.SECONDS) then
        fail(s"${command.take(3).mkString(" ")} didn't end: ${Files.readString(out)}")
    finally p.destroyForcibly()
    val text = Files.readString(out)
    if p.exitValue() != 0 then
      fail(s"${command.take(3).mkString(" ")} failed: ${text}")
    text

end WvletServerQueryApiTest
