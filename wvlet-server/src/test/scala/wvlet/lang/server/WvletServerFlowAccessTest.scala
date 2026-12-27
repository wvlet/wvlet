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
import wvlet.lang.compiler.WvletProject
import wvlet.lang.runner.connector.ProjectClient
import wvlet.lang.runner.connector.WvletServerClient
import wvlet.lang.server.auth.ApiKeyAuthenticator
import wvlet.lang.test.WvletDITest
import wvlet.uni.http.HttpServer
import wvlet.uni.io.{FileSystem, IOPath}

/**
  * Flow runs of deployed projects over HTTP for signed-in users: each sees and controls only the
  * runs of projects it holds grants on (or administers the org of), and the server's own work
  * folder stays with server admins
  */
class WvletServerFlowAccessTest extends WvletDITest:
  import WvletServerFlowAccessTest.*

  initDesign:
    _.add(
      WvletServer.testDesign(
        WvletServerConfig(
          apiKeys = Some(apiKeyFile),
          accessPolicy = Some(policyFile),
          projectsDir = Some(dir.resolve("projects").toString)
        )
      )
    )

  private def url = s"http://localhost:${dep[HttpServer].localPort}"

  private def withRpc[U](key: String)(body: FrontendRPC.RPCSyncClient => U): U =
    val rpc = WvletServerClient.newRPCClient(url, Some(key))
    try body(rpc)
    finally rpc.close()

  private def runIds(key: String): Set[String] =
    withRpc(key)(_.FlowApi.listRuns(FlowRunListRequest()).map(_.runId).toSet)

  // Alice owns the project as its first deployer, and starts one run of it
  private lazy val runId: String =
    val root = dir.resolve("src")
    FileSystem.writeString(root.resolve("wvlet.json"), """{ "name": "acme_etl" }""")
    FileSystem.writeString(
      root.resolve("daily.wv"),
      "val t(a) = [[1]]\nflow daily = {\n  stage s = from t\n}\n"
    )
    val client = ProjectClient(url, Some(aliceKey))
    try
      client.deploy(WvletProject.of(root.toString))
      val id       = client.startRun("acme_etl", "daily").runId
      val deadline = System.currentTimeMillis() + 60000
      while !runIds(aliceKey).contains(id) && System.currentTimeMillis() < deadline do
        Thread.sleep(50)
      id
    finally
      client.close()

  private def statusOf(body: => Any): String = intercept[Exception](body).getMessage.toLowerCase

  test("show a project's runs to its owner, grantees, org admins, and server admins") {
    val id = runId
    Seq(aliceKey, carolKey, daveKey, frankKey, rootKey).foreach { key =>
      runIds(key) shouldContain id
      withRpc(key) { rpc =>
        rpc.FlowApi.getRun(FlowRunRequest(id)).run.project shouldBe Some("acme_etl")
        rpc.FlowApi.getFlowGraph(FlowGraphRequest(Some("acme_etl"))).flows.map(_.name) shouldBe
          List("daily")
      }
    }
  }

  test("hide a project's runs from users without a grant, as not found") {
    val id = runId
    Seq(bobKey, eveKey).foreach { key =>
      runIds(key) shouldBe Set.empty
      withRpc(key) { rpc =>
        statusOf(rpc.FlowApi.getRun(FlowRunRequest(id))) shouldContain "not found"
        statusOf(rpc.FlowApi.cancelRun(FlowRunRequest(id))) shouldContain "not found"
        statusOf(rpc.FlowApi.resumeRun(FlowRunRequest(id))) shouldContain "not found"
        statusOf(rpc.FlowApi.getFlowGraph(FlowGraphRequest(Some("acme_etl")))) shouldContain
          "not found"
      }
    }
  }

  test("start runs with trigger on the project or as an admin of its org") {
    runId
    // Carol administers the org that deployed the project and holds no grant on it
    Seq(daveKey, carolKey).foreach { key =>
      withRpc(key)(
        _.FlowApi.startRun(FlowStartRequest("daily", Some("acme_etl"))).accepted shouldBe true
      )
    }
    // Eve administers another org
    Seq(bobKey, eveKey).foreach { key =>
      withRpc(key) { rpc =>
        statusOf(rpc.FlowApi.startRun(FlowStartRequest("daily", Some("acme_etl")))) shouldContain
          "trigger"
      }
    }
  }

  test("let an org admin resume and cancel its org's runs") {
    val id = runId
    withRpc(carolKey) { rpc =>
      rpc.FlowApi.cancelRun(FlowRunRequest(id)).runId shouldBe id
      // A running run can't be resumed, so wait for the cancel or the run to finish
      val deadline = System.currentTimeMillis() + 60000
      while rpc.FlowApi.getRun(FlowRunRequest(id)).run.state == "running" &&
        System.currentTimeMillis() < deadline
      do
        Thread.sleep(50)
      rpc.FlowApi.resumeRun(FlowRunRequest(id)).runId shouldBe id
    }
  }

  test("let usage on a project see its runs but not start, resume, or cancel them") {
    val id = runId
    withRpc(frankKey) { rpc =>
      statusOf(rpc.FlowApi.startRun(FlowStartRequest("daily", Some("acme_etl")))) shouldContain
        "trigger"
      statusOf(rpc.FlowApi.cancelRun(FlowRunRequest(id))) shouldContain "trigger"
      statusOf(rpc.FlowApi.resumeRun(FlowRunRequest(id))) shouldContain "trigger"
    }
  }

  test("keep the server's work-folder flows to server admins") {
    withRpc(aliceKey) { rpc =>
      statusOf(rpc.FlowApi.getFlowGraph(FlowGraphRequest())) shouldContain "server admins"
      statusOf(rpc.FlowApi.startRun(FlowStartRequest("daily"))) shouldContain "server admins"
    }
    withRpc(rootKey)(_.FlowApi.getFlowGraph(FlowGraphRequest()))
  }

end WvletServerFlowAccessTest

object WvletServerFlowAccessTest:
  val aliceKey = "alice-key-0123456789"
  val bobKey   = "bob-key-0123456789"
  val carolKey = "carol-key-0123456789"
  val daveKey  = "dave-key-0123456789"
  val eveKey   = "eve-key-0123456789"
  val frankKey = "frank-key-0123456789"
  val rootKey  = "root-key-0123456789"

  val dir: IOPath = IOPath.parse(FileSystem.createTempDirectory("wvlet-flow-access-test").toString)

  private def write(name: String, content: String): String =
    val path = dir.resolve(name)
    FileSystem.writeString(path, content)
    path.toString

  private def key(k: String, user: String, org: String, admin: Boolean = false): String =
    s"""{"sha256": "${ApiKeyAuthenticator.sha256Hex(
        k
      )}", "user": "${user}", "org": "${org}", "admin": ${admin}}"""

  val apiKeyFile: String = write(
    "api-keys.json",
    Seq(
      key(aliceKey, "alice@example.com", "acme"),
      key(bobKey, "bob@example.com", "acme"),
      key(carolKey, "carol@example.com", "acme"),
      key(daveKey, "dave@example.com", "globex"),
      key(eveKey, "eve@example.com", "globex"),
      key(frankKey, "frank@example.com", "acme"),
      key(rootKey, "root", "acme", admin = true)
    ).mkString("""{"keys": [""", ",\n", "]}")
  )

  // Carol administers acme; Dave of another org may trigger the project; Frank may only see it
  val policyFile: String = write(
    "access.json",
    """{"orgAdmins": {"acme": ["carol@example.com"], "globex": ["eve@example.com"]}, "grants": [
      {"privilege": "run_job", "on": "org acme", "to": "org acme"},
      {"privilege": "create", "on": "org acme", "to": "user alice@example.com"},
      {"privilege": "trigger", "on": "project acme_etl", "to": "user dave@example.com"},
      {"privilege": "usage", "on": "project acme_etl", "to": "user frank@example.com"}
    ]}"""
  )

end WvletServerFlowAccessTest
