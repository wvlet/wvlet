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
import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.api.v1.query.QueryDetail
import wvlet.lang.api.v1.frontend.FrontendApi.QueryInfoRequest
import wvlet.lang.api.v1.query.QueryRequest
import wvlet.lang.api.v1.query.QuerySelection
import wvlet.lang.api.v1.query.QueryStatus
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.catalog.Profile
import wvlet.lang.server.job.JobStore
import wvlet.uni.test.UniTest

import com.sun.net.httpserver.HttpExchange
import com.sun.net.httpserver.HttpServer

import java.io.File
import java.net.InetSocketAddress
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.Files
import java.time.LocalDate
import java.time.ZoneOffset
import java.util.concurrent.Executors
import java.util.concurrent.atomic.AtomicInteger

/** The limits of the input of queries and orgs, on whole servers */
class QueryInputLimitTest extends UniTest:
  import QueryInputLimitTest.*

  private val lineitem = File("spec/tpch/data/lineitem.parquet").getAbsolutePath
  private val nation   = File("spec/tpch/data/nation.parquet").getAbsolutePath
  private val large    = s"from '${lineitem}' agg l_quantity.sum as q"
  private val small    = s"from '${nation}' agg n_nationkey.sum as q"

  private val alice = Principal("alice", org = Some("acme"))
  private val bob   = Principal("bob", org = Some("acme"))
  private val dave  = Principal("dave", org = Some("globex"))

  private def withServer[A](config: WvletServerConfig)(f: QueryService => A): A = WvletServer
    .testDesign(config)
    .withSession(s => f(s.build[QueryService]))

  private def config(): WvletServerConfig = WvletServerConfig(workDir = newProjectDir())

  private def run(
      service: QueryService,
      query: String,
      as: Principal = alice,
      language: Option[String] = None
  ): QueryDetail =
    val finished = service.stats.finished
    val id       =
      service
        .enqueue(
          QueryRequest(query = query, querySelection = QuerySelection.All, language = language),
          as
        )
        .queryId
    val deadline = System.currentTimeMillis() + 60000
    // The status changes before the usage is counted, and this number after it
    while service.stats.finished == finished do
      if System.currentTimeMillis() > deadline then
        fail(s"Timed out: ${query}")
      Thread.sleep(10)
    service.detail(id)

  private def errorOf(d: QueryDetail): String =
    d.summary.status shouldBe QueryStatus.FAILED
    d.errors.map(_.statusCode).distinct shouldBe List(StatusCode.RESOURCE_EXHAUSTED)
    d.errors.head.message

  test("fail a query over the limit, and write nothing") {
    withServer(config().copy(maxQueryInput = Some("10KB"))) { service =>
      errorOf(run(service, large)) shouldContain "10KB of input (maxQueryInput"
      val out = s"${service.config.hashCode}-out.parquet"
      val dir = Files.createTempDirectory("wvlet-input-limit-out")
      errorOf(run(service, s"from '${lineitem}'\nsave to '${dir}/${out}'"))
      Files.exists(dir.resolve(out)) shouldBe false
      // The control
      run(service, small).errors shouldBe Nil
      run(service, s"from '${nation}'\nsave to '${dir}/${out}'").errors shouldBe Nil
      Files.exists(dir.resolve(out)) shouldBe true
    }
  }

  test("stop an org at its limit of the day, also after a restart") {
    val c = config().copy(
      maxOrgInputPerDay = Some("10KB"),
      jobsDir = Some(Files.createTempDirectory("wvlet-input-limit-jobs").toString)
    )
    withServer(c) { service =>
      run(service, small, bob).errors shouldBe Nil
      errorOf(run(service, large)) shouldContain "maxOrgInputPerDay"
      val e = intercept[WvletLangException](run(service, small, bob))
      e.statusCode shouldBe StatusCode.RESOURCE_EXHAUSTED
      e.getMessage shouldContain "Org 'acme'"
      run(service, small, dave).errors shouldBe Nil
    }
    withServer(c) { service =>
      intercept[WvletLangException](run(service, small, bob)).statusCode shouldBe
        StatusCode.RESOURCE_EXHAUSTED
      run(service, small, dave).errors shouldBe Nil
      val today = LocalDate.now(ZoneOffset.UTC)
      val used  =
        service
          .usage
          .usage(today.minusDays(1), today)
          .groupMapReduce(_._2.user)(_._3.queries)(_ + _)
      // Without those that were refused
      used shouldBe Map("alice" -> 1L, "bob" -> 1L, "dave" -> 2L)
    }
    // The table for admins, with the query of the docs. A limit would count what this reads
    withServer(c.copy(maxOrgInputPerDay = None)) { service =>
      val root = Principal("root", isAdmin = true)
      val d    = run(
        service,
        s"""import database '${c.resolvedJobsDir}/wvlet_server' as wvlet_server
           |
           |from wvlet_server.query_usage
           |where ended_at >= current_date() - '30 days':duration
           |group by org, user
           |agg input_bytes.sum as input_bytes, _.count as queries
           |order by input_bytes desc""".stripMargin,
        root
      )
      d.errors shouldBe Nil
      val page = service.fetchNext(QueryInfoRequest(d.summary.queryId, "0"), root)
      val rows = page.result.toSeq.flatMap(_.rows).map(_.toSeq.map(String.valueOf))
      rows.map(r => (r(0), r(1), r(3))).toSet shouldBe
        Set(("acme", "alice", "1"), ("acme", "bob", "1"), ("globex", "dave", "2"))
      // The most first
      rows.head(1) shouldBe "alice"
      rows.head(2).toLong > 10000 shouldBe true
    }
  }

  // A Trino server whose statements read 1 MB each, told as they end or while they run
  private def withTrino[A](f: (Profile, AtomicInteger) => A): A =
    val server  = HttpServer.create(InetSocketAddress("127.0.0.1", 0), 0)
    val url     = s"http://127.0.0.1:${server.getAddress.getPort}"
    val deleted = AtomicInteger()
    def page(state: String, bytes: Long, next: Option[String]): String =
      val nextUri = next.map(n => s""""nextUri":"${url}/v1/statement/${n}",""").getOrElse("")
      s"""{"id":"q1","infoUri":"${url}/q1",${nextUri}
         |"columns":[{"name":"rows","type":"bigint",
         |"typeSignature":{"rawType":"bigint","arguments":[]}}],
         |"stats":{"state":"${state}","queued":false,"scheduled":true,"nodes":1,"totalSplits":1,
         |"queuedSplits":0,"runningSplits":0,"completedSplits":1,"cpuTimeMillis":1,
         |"wallTimeMillis":1,"queuedTimeMillis":0,"elapsedTimeMillis":1,"processedRows":1,
         |"processedBytes":${bytes},"physicalInputBytes":${bytes},"peakMemoryBytes":1,
         |"spilledBytes":0},"warnings":[]}""".stripMargin
    server.createContext(
      "/",
      { (x: HttpExchange) =>
        val sql  = String(x.getRequestBody.readAllBytes(), UTF_8)
        val path = x.getRequestURI.getPath
        val body =
          if x.getRequestMethod == "DELETE" then
            deleted.incrementAndGet()
            ""
          else if path.endsWith("/end") then
            page("FINISHED", 1 << 20, None)
          else if path.endsWith("/run") then
            Thread.sleep(20)
            page("RUNNING", 1 << 20, Some("run"))
          else if sql.contains("endless") then
            page("RUNNING", 0, Some("run"))
          else if sql.contains("create table") then
            page("RUNNING", 0, Some("end"))
          else
            page("FINISHED", 0, None)
        val bytes = body.getBytes(UTF_8)
        x.getResponseHeaders.add("Content-Type", "application/json")
        if bytes.isEmpty then
          x.sendResponseHeaders(204, -1)
        else
          x.sendResponseHeaders(200, bytes.length)
          x.getResponseBody.write(bytes)
        x.close()
      }
    )
    server.setExecutor(Executors.newCachedThreadPool())
    server.start()
    try f(
        Profile(
          name = "test",
          connectors = Seq(
            ConnectorConfig(
              name = "trino",
              `type` = "trino",
              default = true,
              host = Some("127.0.0.1"),
              port = Some(server.getAddress.getPort),
              user = Some("test"),
              catalog = Some("memory"),
              schema = Some("main"),
              properties = Map("useSSL" -> "false")
            )
          )
        ),
        deleted
      )
    finally server.stop(0)

  end withTrino

  test("not fail a write that passed the limit as it ended, but stop a running statement") {
    withTrino { (trino, deleted) =>
      WvletServer
        .testDesign(config().copy(maxQueryInput = Some("10KB")))
        .bindInstance[Profile](trino)
        .withSession { session =>
          val service                     = session.build[QueryService]
          def sql(q: String): QueryDetail = run(service, q, language = Some("sql"))
          // The query is stopped from another thread, which must not come before its end
          (1 to 100).foreach { i =>
            val write = sql(s"create table t${i} as select 1 as one")
            write.errors shouldBe Nil
            write.summary.status shouldBe QueryStatus.FINISHED
          }
          errorOf(sql("create table endless as select 1 as one")) shouldContain "maxQueryInput"
          deleted.get() > 0 shouldBe true
        }
    }
  }

end QueryInputLimitTest

object QueryInputLimitTest:
  /** A folder of a project, so that the server keeps its query event log there */
  def newProjectDir(): String =
    val dir = Files.createTempDirectory("wvlet-input-limit")
    Files.writeString(dir.resolve("a.wv"), "")
    dir.toString
