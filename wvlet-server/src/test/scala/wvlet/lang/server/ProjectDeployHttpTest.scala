package wvlet.lang.server

import wvlet.lang.access.Principal
import wvlet.lang.server.auth.Authenticator
import wvlet.uni.http.RequestAttributes
import wvlet.lang.compiler.WvletProject
import wvlet.lang.runner.connector.DeployOptions
import wvlet.lang.runner.connector.ProjectClient
import wvlet.lang.test.WvletDITest
import wvlet.uni.http.HttpServer
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath

import java.nio.file.Files

/**
  * `wvlet deploy` end to end: the client reads a project folder and uploads it over the server's
  * RPC API, behind the bearer token, in chunks under the request size limit
  */
class ProjectDeployHttpTest extends WvletDITest:
  private val token       = "deploy-test-token"
  private val projectsDir = Files.createTempDirectory("wvlet-projects").toString

  initDesign:
    _.add(
      WvletServer.testDesign(
        WvletServerConfig(authToken = Some(token), projectsDir = Some(projectsDir))
      )
    )

  private def write(root: String, path: String, content: String): Unit = FileSystem.writeString(
    IOPath.of(root, path),
    content
  )

  private def newProject: String =
    val root = Files.createTempDirectory("wvlet-deploy-src").toString
    write(root, "wvlet.json", """{ "name": "finance_etl", "runAs": "svc" }""")
    write(root, "models/marts/daily.wv", "model daily = { from [[1]] as t(a) }")
    write(root, "q.sql", "select 1")
    // Larger than the server's 64 KiB request limit: sent in several chunks
    write(root, "big.wv", "-- " + "x" * (100 * 1024))
    write(root, "spec/t.wv", "from t")
    write(root, "target/out.wv", "from t")
    write(root, ".git/x.wv", "from t")
    write(root, "models/.wip.wv", "from t")
    write(root, "data.csv", "a\n1\n")
    root

  private def withClient[U](body: ProjectClient => U): U =
    val client = ProjectClient(s"http://localhost:${dep[HttpServer].localPort}", Some(token))
    try body(client)
    finally client.close()

  test("list only the source files a deploy uploads") {
    ProjectClient.listFiles(newProject).map(_.path) shouldBe
      List("big.wv", "models/marts/daily.wv", "q.sql")
  }

  test("deploy a project, list its revisions, and roll back") {
    val project = WvletProject.of(newProject)
    withClient { client =>
      val r1 = client.deploy(project, DeployOptions().withGitCommit("abc").withDeployer("ci"))
      r1.project shouldBe "finance_etl"
      r1.revision shouldBe 1
      r1.fileCount shouldBe 3
      r1.runAs shouldBe Some("svc")
      r1.gitCommit shouldBe Some("abc")
      val r2 = client.deploy(project, DeployOptions().withActivate(false))
      r2.active shouldBe false
      client.listRevisions("finance_etl").map(r => (r.revision, r.active)) shouldBe
        List((2, false), (1, true))
      client.activate("finance_etl", 2).active shouldBe true
      client.activate("finance_etl", 1).active shouldBe true
      client.listProjects.map(p => (p.name, p.activeRevision)) shouldBe
        List(("finance_etl", Some(1)))
    }
    FileSystem
      .readString(IOPath.of(projectsDir, "finance_etl", "revisions", "1", "big.wv"))
      .length shouldBe 3 + 100 * 1024
  }

  test("start a run of a deployed project's flow") {
    val root = Files.createTempDirectory("wvlet-deploy-run").toString
    write(root, "wvlet.json", """{ "name": "run_etl" }""")
    write(root, "daily.wv", "val t(a) = [[1]]\nflow daily = {\n  stage s = from t\n}\n")
    withClient { client =>
      client.deploy(WvletProject.of(root))
      val started = client.startRun("run_etl", "daily")
      started.accepted shouldBe true
      started.message shouldContain "run_etl revision 1: daily run"
      // The in-process engine runs it, with the project's own L-Store
      val api      = dep[wvlet.lang.api.v1.flow.FlowApi]
      val deadline = System.currentTimeMillis() + 60000
      def state    = api
        .listRuns(
          wvlet.lang.api.v1.flow.FlowApi.FlowRunListRequest(project = Some("run_etl")),
          RequestAttributes.empty.updated(Authenticator.identity, Principal.admin)
        )
        .find(_.runId == started.runId)
        .map(_.state)
      while !state.exists(_ != "running") && System.currentTimeMillis() < deadline do
        Thread.sleep(50)
      state shouldBe Some("success")
      intercept[Exception](client.startRun("run_etl", "nightly")).getMessage shouldContain "nightly"
    }
  }

  test("reject deploys without the bearer token") {
    val client = ProjectClient(s"http://localhost:${dep[HttpServer].localPort}", None)
    try
      val e = intercept[Exception](client.listProjects)
      e.getMessage shouldContain "bearer token"
    finally
      client.close()
  }

  test("require a name in wvlet.json to deploy") {
    val root = Files.createTempDirectory("wvlet-deploy-noname").toString
    write(root, "wvlet.json", "{}")
    write(root, "a.wv", "from t")
    withClient { client =>
      val e = intercept[Exception](client.deploy(WvletProject.of(root)))
      e.getMessage shouldContain "name"
    }
  }

end ProjectDeployHttpTest
