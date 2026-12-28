package wvlet.lang.server

import wvlet.lang.api.v1.flow.FlowApi.FlowRunRequest
import wvlet.lang.api.v1.flow.FlowApi.FlowStartRequest
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.catalog.Profile
import wvlet.lang.runner.FlowRunRecord
import wvlet.lang.runner.connector.WvletServerClient
import wvlet.uni.http.HttpServer
import wvlet.uni.test.UniTest

import java.nio.file.Files
import scala.util.Try

class FlowStatementLimitTest extends UniTest:
  private val duckdb = Profile(
    name = "test",
    connectors = Seq(
      ConnectorConfig(
        name = "duckdb",
        `type` = "duckdb",
        default = true,
        catalog = Some("memory"),
        schema = Some("main")
      )
    )
  )

  test("should stop a stage's statement after maxQueryRunTime in a flow that the server starts") {
    val dir = Files.createTempDirectory("flow-statement-limit")
    // Hours of work
    Files.writeString(
      dir.resolve("f.wv"),
      """flow long = {
        |  stage a = from sql"select max(x.range * y.range) as m from range(1000000) x, range(1000000) y"
        |}""".stripMargin
    )
    WvletServer
      .testDesign(WvletServerConfig(workDir = dir.toString, maxQueryRunTime = Some("1s")))
      .bindInstance[Profile](duckdb)
      .withSession { session =>
        val rpc = WvletServerClient.newRPCClient(
          s"http://localhost:${session.build[HttpServer].localPort}",
          None
        )
        try
          val id      = rpc.FlowApi.startRun(FlowStartRequest("long")).runId
          def ended() = Try(rpc.FlowApi.getRun(FlowRunRequest(id)))
            .toOption
            .filter(_.run.state == FlowRunRecord.STATE_FAILED)
          val until = System.currentTimeMillis() + 60000
          var run   = ended()
          while run.isEmpty && System.currentTimeMillis() < until do
            Thread.sleep(50)
            run = ended()
          run.getOrElse(fail("The run didn't fail")).toString shouldContain "maxQueryRunTime"
        finally
          rpc.close()
      }
  }

end FlowStatementLimitTest
