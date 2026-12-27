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

import wvlet.lang.api.v1.query.QueryDetail
import wvlet.lang.api.v1.query.QueryRequest
import wvlet.lang.api.v1.query.QuerySelection
import wvlet.lang.catalog.Profile
import wvlet.lang.engine.distributed.ClusterOptions
import wvlet.lang.engine.distributed.ClusterToken
import wvlet.lang.engine.distributed.ClusterWorkerConfig
import wvlet.lang.engine.distributed.ExecutionMode
import wvlet.lang.engine.distributed.WorkerLauncher
import wvlet.uni.test.UniTest

import java.io.File
import java.nio.file.Files
import java.nio.file.Path

/** Large queries that run alone on a cluster worker with a small heap and default settings */
class ClusterQueryMemoryTest extends UniTest:
  private val logDir = File("target/cluster-query-memory")

  private def eventually(what: String)(cond: => Boolean): Unit =
    val deadline = System.currentTimeMillis() + 120_000
    while !cond && System.currentTimeMillis() < deadline do
      Thread.sleep(20)
    if !cond then
      fail(s"Timed out waiting for ${what}")

  private def run(service: QueryService, q: String, language: Option[String] = None): QueryDetail =
    val id =
      service
        .enqueue(QueryRequest(query = q, querySelection = QuerySelection.All, language = language))
        .queryId
    eventually(q)(service.detail(id).summary.status.isFinished)
    service.detail(id)

  test("should fail a query over the default limit before a worker's heap runs out") {
    val data = Files.createTempDirectory("cluster-query-memory").toRealPath()
    try runLargeQueries(data)
    finally Files.walk(data).sorted(java.util.Comparator.reverseOrder()).forEach(Files.delete(_))
  }

  private def runLargeQueries(data: Path): Unit =
    val token  = "cluster-query-memory-token"
    val config = ServerClusterConfig(
      "127.0.0.1",
      0,
      ClusterToken(token),
      Some(ExecutionMode.Distributed),
      ClusterOptions().withLiveSizing(true).withNoWorkerMillis(300)
    )
    // Written without the cluster
    WvletServer
      .testDesign
      .bindInstance[Profile](Profile.defaultWvletProfile)
      .withSession { session =>
        val service = session.build[QueryService]
        Seq("lineitem" -> "l_orderkey", "orders" -> "o_orderkey").foreach { (t, key) =>
          val dir = Files.createDirectory(data.resolve(t))
          // Four times the rows. Nothing counts what a scan decodes, so each row group is small
          for i <- 0 until 8 do
            val q = s"from tpch.sf1.${t} where ${key} % 8 = ${i} save to '${dir}/p${i}.parquet'"
            run(service, q).errors shouldBe Nil
          val files = dir.toFile.listFiles.filter(_.getName.endsWith(".parquet"))
          files.length shouldBe 8
          for
            f <- files
            i <- 1 to 3
          do
            Files.copy(f.toPath, f.toPath.resolveSibling(s"c${i}-${f.getName}"))
        }
      }
    WvletServer
      .testDesign
      .bindInstance[Profile](Profile.defaultWvletProfile)
      .bindInstance[ServerCluster](ServerCluster(Some(config)))
      .onShutdown(_.close())
      .withSession { session =>
        val cluster = session.build[ServerCluster]
        cluster.start()
        val service = session.build[QueryService]
        val http    = cluster.cluster.get
        val worker  = WorkerLauncher
          .LocalProcess(jvmOptions = Seq("-Xmx1g", "-XX:ActiveProcessorCount=4"))
          .launch(
            ClusterWorkerConfig(s"http://127.0.0.1:${http.boundPort}")
              .withId("small")
              .withHost("127.0.0.1")
              .withAdvertisedHost("127.0.0.1")
              .withSlots(2)
              .withSpoolDir(File(logDir, "spool").getAbsolutePath),
            token,
            File(logDir, "worker.log")
          )
        try
          eventually("the worker")(http.coordinator.liveWorkers == 1)
          def sql(q: String): QueryDetail =
            val onFiles =
              Seq("lineitem", "orders").foldLeft(q)((s, t) =>
                s.replace(s"tpch.sf1.${t}", s"'${data}/${t}'")
              )
            run(service, onFiles, Some("sql"))
          // Each keeps far more than the limit in an operator that can't spill
          QueryMemoryProbe
            .queries
            .filter((name, _) => Set("list", "text", "as-of join").contains(name))
            .foreach { (name, q) =>
              val message = sql(q).errors.map(_.message).mkString(" ")
              if !message.contains("that one query has on a cluster worker") then
                fail(s"${name}: ${message}")
            }
          sql("select count(*), max(length(l_comment)) from tpch.sf1.lineitem").errors shouldBe Nil
          http.coordinator.stats.lostWorkers.get() shouldBe 0L
        finally
          worker.stop()
        end try
      }

  end runLargeQueries

end ClusterQueryMemoryTest
