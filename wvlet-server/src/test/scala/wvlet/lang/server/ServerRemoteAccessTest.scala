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

import com.sun.net.httpserver.HttpServer
import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.api.v1.frontend.FrontendApi.QueryInfoRequest
import wvlet.lang.api.v1.query.QueryDetailRequest
import wvlet.lang.api.v1.query.QueryInfo
import wvlet.lang.api.v1.query.QueryListRequest
import wvlet.lang.api.v1.query.QueryRequest
import wvlet.lang.api.v1.query.QueryStatus
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.remote.RemoteAccess
import wvlet.lang.compiler.remote.RemoteAccessPolicy
import wvlet.lang.engine.catalog.lstore.LogDatabases
import wvlet.lang.engine.exec.MemoryPool
import wvlet.lang.lstore.MemoryObjectStore
import wvlet.lang.runner.WebhookTargets
import wvlet.lang.runner.ThreadManager
import wvlet.lang.runner.WvletScriptRunnerConfig
import wvlet.lang.runner.activity.InMemoryItemStore
import wvlet.lang.runner.activity.TaskQueue
import wvlet.lang.runner.connector.ConnectorProvider
import wvlet.lang.server.job.JobStore
import wvlet.lang.server.job.JobStoreConfig
import wvlet.uni.io.FileSystem
import wvlet.uni.test.UniTest
import wvlet.uni.cli.launcher.Launcher

import java.net.InetSocketAddress
import java.nio.file.Files
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.AtomicInteger

/** What a server's queries may read remotely (`wvlet server --allow-remote`) */
class ServerRemoteAccessTest extends UniTest:
  private val workDir = new java.io.File("target/server-remote-test")
  workDir.mkdirs()
  private val workEnv       = WorkEnv(path = workDir.getPath)
  private val provider      = ConnectorProvider(workEnv)
  private val threadManager = ThreadManager()
  private val events        = ConcurrentLinkedQueue[QueryEvent]()
  private val policyBefore  = RemoteAccess.policy

  // Any request to it is a hole, unless a test allows it
  private val requests = AtomicInteger(0)
  private val http     = HttpServer.create(InetSocketAddress("127.0.0.1", 0), 0)
  http.createContext(
    "/",
    x =>
      requests.incrementAndGet()
      x.sendResponseHeaders(404, -1)
      x.close()
  )

  http.start()
  private val url = s"http://localhost:${http.getAddress.getPort}"

  private def sessionsOf(engine: ConnectorConfig): ScriptRunnerSessions = ScriptRunnerSessions(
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

  private val listener: QueryEventListener = (e: QueryEvent) => events.add(e)

  private val s3 = Map[String, Any](
    "s3Endpoint"  -> url,
    "s3Region"    -> "us-east-1",
    "s3PathStyle" -> true,
    "s3Anonymous" -> true
  )

  private val engineSessions = sessionsOf(
    ConnectorConfig(name = "wvlet", `type` = "wvlet", default = true, properties = s3)
  )

  private val duckdbSessions = sessionsOf(
    ConnectorConfig(
      name = "duckdb",
      `type` = "duckdb",
      default = true,
      catalog = Some("memory"),
      schema = Some("main")
    )
  )

  private val engine = QueryService(
    engineSessions,
    QueryManagerConfig(),
    listener,
    QueryIdGenerator(),
    MemoryPool()
  )

  private val duckdb = QueryService(
    duckdbSessions,
    QueryManagerConfig(),
    listener,
    QueryIdGenerator(),
    MemoryPool()
  )

  override def afterAll: Unit =
    engine.close()
    duckdb.close()
    engineSessions.close()
    duckdbSessions.close()
    threadManager.close()
    provider.close()
    http.stop(0)
    RemoteAccess.setProcessPolicy(policyBefore)

  private def run(service: QueryService, q: String): (String, QueryInfo) =
    val id       = service.enqueue(QueryRequest(query = q)).queryId
    def info     = service.fetchNext(QueryInfoRequest(id, "0"))
    val deadline = System.currentTimeMillis() + 30000
    while !info.status.isFinished && System.currentTimeMillis() < deadline do
      Thread.sleep(20)
    (id, info)

  private val remote = Seq(
    "https://example.invalid/x.parquet",
    s"${url}/x.parquet",
    "s3://bucket/x.parquet",
    "s3://bucket/*.parquet",
    "s3://bucket/t/metadata/v1.metadata.json",
    "gs://bucket/*.parquet",
    "http://169.254.169.254/latest/x.parquet",
    s"${url}/x.csv",
    s"${url}/x.json",
    s"${url}/t/metadata/v1.metadata.json",
    s"${url}/t",
    "s3://bucket/t",
    "file:///etc/x.parquet"
  )

  // Every place of a query that reads a file
  private def queriesOf(path: String): Seq[String] = Seq(
    s"from '${path}'",
    s"from '${path}' as t agg _.count as c",
    s"from [[1]] as x(i) where i in (from '${path}' select id)",
    s"with t as {from '${path}'} from t",
    s"from '${path}' save to copied"
  )

  for (name, service) <- Seq("the wvlet engine" -> engine, "DuckDB" -> duckdb) do
    test(s"should run the queries that the tests below refuse on ${name}") {
      RemoteAccess.setProcessPolicy(RemoteAccessPolicy.Open)
      val file = Files.createTempDirectory("remote-access").resolve("x.json")
      Files.writeString(file, """{"id": 1}""")
      queriesOf(file.toString).foreach { q =>
        val (_, info) = run(service, q)
        if info.status != QueryStatus.FINISHED then
          fail(s"${q}: ${info.errors.map(_.message)}")
      }
    }

  for
    (name, service) <- Seq("the wvlet engine" -> engine, "DuckDB" -> duckdb)
    path            <- remote
  do
    test(s"should read nothing remote by default on ${name}: ${path}") {
      RemoteAccess.setProcessPolicy(WvletServerConfig().remoteAccessPolicy)
      requests.set(0)
      queriesOf(path).foreach { q =>
        val (_, info) = run(service, q)
        info.status shouldBe QueryStatus.FAILED
        val error = info.errors.head
        if !Set(StatusCode.PERMISSION_DENIED, StatusCode.INVALID_ARGUMENT).contains(
            error.statusCode
          )
        then
          fail(s"${q}: ${error}")
      }
      // The name of a table
      run(service, s"""from "${path}" """)._2.status shouldBe QueryStatus.FAILED
      requests.get shouldBe 0
    }

  test("should read under an allowed prefix only") {
    RemoteAccess.setProcessPolicy(
      WvletServerConfig(allowRemote = Seq(s"${url}/open/", "s3://open/")).remoteAccessPolicy
    )
    requests.set(0)
    Seq(
      s"from '${url}/open/x.parquet'",
      "from 's3://open/x.parquet'",
      s"from '${url}/open/t/metadata/v1.metadata.json'"
    ).foreach { q =>
      run(engine, q)._2.errors.head.statusCode shouldBe StatusCode.FILE_NOT_FOUND
    }
    requests.get > 0 shouldBe true
    requests.set(0)
    Seq(
      s"from '${url}/openx/x.parquet'",
      "from 's3://open2/x.parquet'",
      s"from '${url}/openx/t'",
      "from 's3://open2/t'"
    ).foreach { q =>
      run(engine, q)._2.errors.head.statusCode shouldBe StatusCode.PERMISSION_DENIED
    }
    requests.get shouldBe 0
  }

  test("should keep queries out of the job log that the server itself writes") {
    RemoteAccess.setProcessPolicy(WvletServerConfig().remoteAccessPolicy)
    val objects = MemoryObjectStore()
    LogDatabases.setStore("s3://job-log-access", objects)
    val dir  = FileSystem.createTempDirectory("job-log-access").toString
    val jobs = JobStore.open(JobStoreConfig(dir).withLog("s3://job-log-access/jobs"))
    try
      objects.keys.nonEmpty shouldBe true
      objects.resetRequests()
      Seq("from 's3://job-log-access/jobs/v1/format.json'", "from 's3://job-log-access/jobs/v1'")
        .foreach { q =>
          run(engine, q)._2.errors.head.statusCode shouldBe StatusCode.PERMISSION_DENIED
        }
      intercept[WvletLangException](LogDatabases.storage("s3://job-log-access/jobs/v1"))
        .statusCode shouldBe StatusCode.PERMISSION_DENIED
      objects.requests shouldBe Map.empty
    finally
      jobs.close()
  }

  test("should refuse a connector whose tables are remote and not allowed") {
    RemoteAccess.setProcessPolicy(WvletServerConfig().remoteAccessPolicy)
    requests.set(0)
    val sessions = sessionsOf(
      ConnectorConfig(
        name = "wvlet",
        `type` = "wvlet",
        default = true,
        properties = s3 + ("tables" -> Map("t" -> "s3://bucket/x.parquet"))
      )
    )
    val service = QueryService(
      sessions,
      QueryManagerConfig(),
      listener,
      QueryIdGenerator(),
      MemoryPool()
    )
    try
      run(service, "from t")._2.status shouldBe QueryStatus.FAILED
    finally
      service.close()
      sessions.close()
    requests.get shouldBe 0
  }

  test("should not write to a remote path") {
    RemoteAccess.setProcessPolicy(
      RemoteAccessPolicy.allowPrefixes(Seq("s3://open/", s"${url}/open/"))
    )
    requests.set(0)
    Seq("s3://open/x.parquet", s"${url}/open/x.csv", "s3://open/t/").foreach { p =>
      run(engine, s"from [[1]] as t(a) save to '${p}'")._2.status shouldBe QueryStatus.FAILED
      run(engine, s"from [[1]] as t(a) append to '${p}'")._2.status shouldBe QueryStatus.FAILED
    }
    requests.get shouldBe 0
  }

  test("should not let DuckDB write to a remote path") {
    RemoteAccess.setProcessPolicy(RemoteAccessPolicy.allowPrefixes(Seq(s"${url}/open/")))
    requests.set(0)
    Seq("s3://open/x.parquet", s"${url}/open/x.csv").foreach { p =>
      run(duckdb, s"from [[1]] as t(a) save to '${p}'")._2.errors.head.statusCode shouldBe
        StatusCode.PERMISSION_DENIED
      run(duckdb, s"from [[1]] as t(a) append to '${p}'")._2.status shouldBe QueryStatus.FAILED
    }
    requests.get shouldBe 0
  }

  test("should print no secret of a bad s3Endpoint") {
    RemoteAccess.setProcessPolicy(RemoteAccessPolicy.Open)
    Seq("http://key:secret@localhost/", "http://localhost/?k=secret", "key:secret").foreach { e =>
      intercept[WvletLangException] {
        wvlet
          .lang
          .runner
          .engine
          .WvletEngineSession(
            ConnectorConfig(name = "w", `type` = "wvlet", properties = Map("s3Endpoint" -> e)),
            "."
          )
      }.getMessage.contains("secret") shouldBe false
    }
  }

  test("should show no query string or user info of a URL") {
    RemoteAccess.setProcessPolicy(RemoteAccessPolicy.allowPrefixes(Seq(s"${url}/")))
    val urls = Seq(
      s"${url}/x.parquet?X-Amz-Signature=secret",
      s"http://user:secret@localhost/x.parquet",
      s"${url}/x.parquet?a=b c&sig=secret"
    )
    for
      u <- urls
      q <- Seq(
        s"from '${u}'",
        s"from '${u}' select )",
        s"from '${u}' where a = ",
        s"from '${u}' save to t"
      )
      service <- Seq(engine, duckdb)
    do
      events.clear()
      val (id, info) = run(service, q)
      info.status shouldBe QueryStatus.FAILED
      val detail = service.detail(id)
      val shown  =
        Seq(info.toString, detail.toString, events.toString) ++
          service.list(QueryListRequest()).queries.map(_.toString) ++ info.errors.map(_.message)
      shown.foreach { s =>
        if s.contains("secret") then
          fail(s"The secret of ${q} is shown in ${s}")
      }
    end for
    events.isEmpty shouldBe false
  }

  test("should parse repeated --allow-remote options") {
    val launcher = Launcher.of[ServerRemoteAccessTest.Cmd]
    launcher.execute("run --allow-remote s3://a/ --port 1 --allow-remote https://b.com/")
    ServerRemoteAccessTest.parsed.map(_.allowRemote) shouldBe Some(Seq("s3://a/", "https://b.com/"))
    ServerRemoteAccessTest.parsed.flatMap(_.port) shouldBe Some(1)
    launcher.execute("run --port 2")
    ServerRemoteAccessTest.parsed.map(_.allowRemote) shouldBe Some(Nil)
  }

  test("should refuse to start with a bad prefix, and restrict the process when it starts") {
    Seq("s3://bucket/sales", "http://example.com/", "*").foreach { p =>
      intercept[WvletLangException] {
        WvletServer.design(WvletServerConfig(port = 0, allowRemote = Seq(p)))
      }.statusCode shouldBe StatusCode.INVALID_ARGUMENT
    }
    val webhooksBefore = WebhookTargets.process
    try
      RemoteAccess.setProcessPolicy(RemoteAccessPolicy.Open)
      WebhookTargets.setProcess(WebhookTargets.Open)
      WvletServer.design(WvletServerConfig(port = 0))
      intercept[WvletLangException](RemoteAccess.check("s3://bucket/x.parquet")).statusCode shouldBe
        StatusCode.PERMISSION_DENIED
      intercept[WvletLangException](WebhookTargets.process.check("https://example.com/hook"))
        .statusCode shouldBe StatusCode.PERMISSION_DENIED
    finally
      WebhookTargets.setProcess(webhooksBefore)
  }

end ServerRemoteAccessTest

object ServerRemoteAccessTest:
  import wvlet.uni.cli.launcher.command
  var parsed: Option[WvletServerOptions] = None

  class Cmd:
    @command(description = "run")
    def run(c: WvletServerOptions): Unit = parsed = Some(c)
