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

import wvlet.lang.api.v1.flow.FlowApi.*
import wvlet.lang.api.v1.frontend.FrontendRPC
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.catalog.Profile
import wvlet.lang.runner.connector.WvletServerClient
import wvlet.lang.server.job.MachineConfig
import wvlet.lang.server.job.QuerierLaunchers
import wvlet.uni.http.HttpServer

import java.nio.file.Path

/**
  * Runs flows of the folder `<dir>/work` on a server whose pool is that of `<dir>/machines.jsonc`,
  * and prints a line for each run and stage. `scripts/bench/flow-pool.py` starts it
  */
object FlowPoolBench:
  private val Token = "bench-token"

  /** `<dir> <port> <L-Store URI> <S3 endpoint> <flow>...` */
  def main(args: Array[String]): Unit =
    val Array(folder, portText, uri, endpoint) = args.take(4): @unchecked
    val dir                                    = Path.of(folder)
    val port                                   = portText.toInt
    val session                                =
      WvletServer
        .design(
          WvletServerConfig(
            port = port,
            workDir = dir.resolve("work").toString,
            jobsDir = Some(dir.resolve("jobs").toString),
            authToken = Some(Token),
            machines = Some(dir.resolve("machines.jsonc").toString),
            queues = Some(dir.resolve("queues.jsonc").toString),
            allowRemote = Seq(uri.take(uri.lastIndexOf("/") + 1))
          )
        )
        .bindInstance[Profile](
          Profile(
            "bench",
            Seq(
              ConnectorConfig(
                "db",
                "wvlet",
                default = true,
                properties = Map(
                  "lstore"      -> uri,
                  "s3Endpoint"  -> endpoint,
                  "s3PathStyle" -> true,
                  "s3Region"    -> "us-east-1"
                )
              )
            )
          )
        )
        // The queriers of a benchmark run under its own account, which a real server refuses
        .bindProvider((machines: MachineConfig) =>
          QuerierLaunchers.of(
            machines,
            s"http://localhost:${port}",
            dir.resolve("jobs").toString,
            ownAccount = ""
          )
        )
        .newSession
    try
      session.start
      session.build[HttpServer]
      val client = WvletServerClient.newRPCClient(s"http://localhost:${port}", Some(Token))
      try args.drop(4).foreach(run(client, _))
      finally client.close()
    finally
      session.shutdown

  end main

  private def run(client: FrontendRPC.RPCSyncClient, flow: String): Unit =
    val id     = client.FlowApi.startRun(FlowStartRequest(flow)).runId
    var detail = client.FlowApi.getRun(FlowRunRequest(id))
    while !Set("success", "failed", "cancelled").contains(detail.run.state) do
      Thread.sleep(50)
      detail = client.FlowApi.getRun(FlowRunRequest(id))
    val r = detail.run
    println(
      Seq("RUN", flow, r.state, r.startedAtMillis, r.finishedAtMillis.getOrElse(0L)).mkString("\t")
    )
    detail
      .stages
      .foreach { s =>
        println(
          Seq("STAGE", flow, s.name, s.state, s.rows.getOrElse(-1L), s.error.getOrElse(""))
            .mkString("\t")
        )
      }

end FlowPoolBench
