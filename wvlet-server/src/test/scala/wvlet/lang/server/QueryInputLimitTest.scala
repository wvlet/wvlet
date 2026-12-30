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
import wvlet.lang.api.v1.query.QueryRequest
import wvlet.lang.api.v1.query.QuerySelection
import wvlet.lang.api.v1.query.QueryStatus
import wvlet.lang.server.job.JobStore
import wvlet.uni.test.UniTest

import java.io.File
import java.nio.file.Files
import java.time.LocalDate
import java.time.ZoneOffset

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

  private def run(service: QueryService, query: String, as: Principal = alice): QueryDetail =
    val id =
      service.enqueue(QueryRequest(query = query, querySelection = QuerySelection.All), as).queryId
    val deadline = System.currentTimeMillis() + 60000
    while !service.detail(id).summary.status.isFinished do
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
    val c = config().copy(maxOrgInputPerDay = Some("10KB"))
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
  }

end QueryInputLimitTest

object QueryInputLimitTest:
  /** A folder of a project, so that the server keeps its query event log there */
  def newProjectDir(): String =
    val dir = Files.createTempDirectory("wvlet-input-limit")
    Files.writeString(dir.resolve("a.wv"), "")
    dir.toString
