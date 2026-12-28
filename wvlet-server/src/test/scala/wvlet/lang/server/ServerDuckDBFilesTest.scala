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
import wvlet.lang.api.v1.frontend.FrontendApi.QueryInfoRequest
import wvlet.lang.api.v1.query.QueryInfo
import wvlet.lang.api.v1.query.QueryRequest
import wvlet.lang.api.v1.query.QueryStatus
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.analyzer.duckdb.DuckDB
import wvlet.lang.compiler.remote.DuckDBFileAccess
import wvlet.lang.compiler.remote.RemoteAccess
import wvlet.lang.engine.exec.MemoryPool
import wvlet.lang.runner.ThreadManager
import wvlet.lang.runner.WvletScriptRunnerConfig
import wvlet.lang.runner.activity.InMemoryItemStore
import wvlet.lang.runner.activity.TaskQueue
import wvlet.lang.runner.connector.ConnectorProvider
import wvlet.uni.test.UniTest

import java.net.InetSocketAddress
import java.nio.file.Files
import java.nio.file.Path
import java.util.concurrent.atomic.AtomicInteger

/** What a server's queries may open through DuckDB (`wvlet server --duckdb-external-access`) */
class ServerDuckDBFilesTest extends UniTest:
  private val dir           = Files.createTempDirectory("server-duckdb-files").toRealPath()
  private val allowedBefore = DuckDBFileAccess.isAllowed
  private val policyBefore  = RemoteAccess.policy
  private val threadManager = ThreadManager()

  private val csv: Path = Files.writeString(dir.resolve("x.csv"), "a\n1\n")

  // Nothing may request it unless DuckDB may open files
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
  private val url = s"http://127.0.0.1:${http.getAddress.getPort}"

  override def afterAll: Unit =
    DuckDBFileAccess.setProcessAllowed(allowedBefore)
    RemoteAccess.setProcessPolicy(policyBefore)
    threadManager.close()
    http.stop(0)

  // Runs `body` with a function that runs a query on a DuckDB connector of a server
  private def withServer(config: WvletServerConfig, properties: Map[String, Any] = Map.empty)(
      body: (String => QueryInfo) => Unit
  ): Unit =
    // Sets the policies of the process, as starting the server does
    WvletServer.design(config)
    val workEnv  = WorkEnv(path = dir.toString)
    val provider = ConnectorProvider(workEnv)
    val duckdb   = ConnectorConfig(
      name = "duckdb",
      `type` = "duckdb",
      default = true,
      catalog = Some("memory"),
      schema = Some("main"),
      properties = properties
    )
    val sessions = ScriptRunnerSessions(
      workEnv,
      WvletScriptRunnerConfig(
        interactive = false,
        profile = Profile(name = "test", connectors = Seq(duckdb)),
        catalog = duckdb.catalog,
        schema = duckdb.schema
      ),
      provider,
      threadManager,
      TaskQueue(InMemoryItemStore()),
      ScriptRunnerSessions.DefaultIdleTimeout
    )
    val service = QueryService(
      sessions,
      QueryManagerConfig(),
      (_: QueryEvent) => (),
      QueryIdGenerator(),
      MemoryPool()
    )
    try
      body { q =>
        val id       = service.enqueue(QueryRequest(query = q)).queryId
        def info     = service.fetchNext(QueryInfoRequest(id, "0"))
        val deadline = System.currentTimeMillis() + 30000
        while !info.status.isFinished && System.currentTimeMillis() < deadline do
          Thread.sleep(20)
        info
      }
    finally
      service.close()
      sessions.close()
      provider.close()

  end withServer

  private def sql(q: String): String = s"from sql\"\"\"${q}\"\"\""

  test("should open no file through DuckDB by default") {
    // Also under an allowed prefix: DuckDB would follow its redirects anywhere
    withServer(WvletServerConfig(port = 0, allowRemote = Seq(s"http://localhost/"))) { run =>
      requests.set(0)
      val out = dir.resolve("out.csv")
      Seq(
        sql(s"select * from read_csv('${csv}')"),
        sql(s"select * from '${csv}'"),
        sql(s"select * from read_text('${csv}')"),
        // Functions that open files outside the readers, as sniff_csv once did in DuckDB itself
        sql(s"select * from sniff_csv('${csv}')"),
        sql(s"select * from read_blob('${csv}')"),
        sql(s"select * from read_json('${csv}')"),
        sql(s"select * from parquet_metadata('${csv}')"),
        sql(s"select * from parquet_schema('${csv}')"),
        sql(s"select * from glob('${dir}/*')"),
        sql(s"select * from read_csv('${url}/x.csv')"),
        s"from read_csv('${csv}')",
        // DuckDB's default temp directory, which it keeps open unless it is cleared
        sql("select * from glob('.tmp/*')"),
        "execute sql\"\"\"copy (select 1) to '.tmp/x.csv'\"\"\"",
        "execute sql\"\"\"attach '.tmp/x.db' as y\"\"\"",
        "execute sql\"\"\"set temp_directory = '.tmp'\"\"\"",
        s"from '${csv}'",
        s"execute sql\"\"\"copy (select 1) to '${out}'\"\"\"",
        s"execute sql\"\"\"attach '${dir}/x.db' as x\"\"\"",
        s"execute sql\"\"\"install httpfs\"\"\"",
        s"execute sql\"\"\"set enable_external_access = true\"\"\"",
        s"execute sql\"\"\"reset enable_external_access\"\"\"",
        s"execute sql\"\"\"set lock_configuration = false\"\"\"",
        s"from [[1]] as t(a) save to '${out}'"
      ).foreach { q =>
        val info = run(q)
        if info.errors.headOption.map(_.statusCode) != Some(StatusCode.PERMISSION_DENIED) then
          fail(s"${q} is ${info.status}: ${info.errors.map(_.message)}")
      }
      // A path with 403 in it isn't an HTTP 403
      Seq(csv, dir.resolve("403.csv")).foreach { path =>
        run(sql(s"select * from read_csv('${path}')")).errors.head.message shouldContain
          "--duckdb-external-access"
      }
      Files.exists(out) shouldBe false
      Files.exists(dir.resolve("x.db")) shouldBe false
      requests.get shouldBe 0
    }
  }

  test("should run other queries on a locked DuckDB, with its demo tables") {
    withServer(WvletServerConfig(port = 0), Map("prepareTPCH" -> true)) { run =>
      Seq(
        "from [[1]] as t(a) save to saved",
        "from saved",
        "from nation agg _.count as c",
        sql("select date_trunc('day', now()) as d, '{\"a\":1}'::json->'a' as j")
      ).foreach { q =>
        val info = run(q)
        if info.status != QueryStatus.FINISHED then
          fail(s"${q} is ${info.status}: ${info.errors.map(_.message)}")
      }
      run(sql(s"select * from read_csv('${csv}')")).errors.head.statusCode shouldBe
        StatusCode.PERMISSION_DENIED
    }
  }

  test("should lock the DuckDB sessions opened without a connector") {
    WvletServer.design(WvletServerConfig(port = 0))
    val q = s"select * from read_csv('${csv}')"
    intercept[java.sql.SQLException](DuckDB.execute(q))
    val session = DuckDB.newSession()
    try
      intercept[java.sql.SQLException](session.execute(q))
      session
        .execute("select current_setting('allowed_directories')::varchar")
        .rows
        .map(_.values) shouldBe List(List(Some("[]")))
    finally
      session.close()
    // The compiler still reads the schema of a local file
    DuckDB.schemaOf(csv.toString).fields.map(_.name.name) shouldBe Seq("a")
  }

  test("should open files with --duckdb-external-access") {
    withServer(WvletServerConfig(port = 0, duckdbExternalAccess = true)) { run =>
      Seq(sql(s"select * from read_csv('${csv}')"), s"from '${csv}'").foreach { q =>
        run(q).status shouldBe QueryStatus.FINISHED
      }
    }
  }

end ServerDuckDBFilesTest
