package wvlet.lang.server

import wvlet.lang.api.v1.flow.FlowApi.*
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.runner.FlowRunRecord
import wvlet.lang.runner.ThreadManager
import wvlet.lang.runner.activity.InMemoryItemStore
import wvlet.lang.runner.activity.TaskQueue
import wvlet.uni.http.ServiceException
import wvlet.uni.http.ServiceStatus
import wvlet.uni.test.UniTest

import java.nio.file.Files
import scala.collection.mutable

/** Runs and schedules of deployed projects' flows, from the revisions they compile */
class ProjectFlowRunsTest extends UniTest:

  private val orders = "val orders(id, amount) = [[1, 10], [2, 20]]\n"

  private def flowFile(name: String, schedule: Option[String] = None): String =
    val config = schedule.map(c => s" with { schedule: '${c}' }").getOrElse("")
    s"""flow ${name}${config} = {
       |  stage raw = from orders
       |  stage total = from raw | agg _.count
       |}
       |""".stripMargin

  private class RecordingAuthorizer extends ProjectAuthorizer:
    val asked                                           = mutable.ListBuffer.empty[ProjectAccess]
    override def authorize(access: ProjectAccess): Unit = synchronized {
      asked += access
    }

  private case class Env(
      projects: ProjectStore,
      runs: ProjectFlowRuns,
      api: FlowApiImpl,
      authorizer: RecordingAuthorizer
  ):
    def close(): Unit =
      api.close()
      runs.close()

  private def withEnv[U](body: Env => U): U =
    val work = Files.createTempDirectory("wvlet-project-runs-work")
    // A .wv file keeps the work folder's target/ in the temp folder
    Files.writeString(work.resolve("local.wv"), orders + flowFile("local_flow"))
    val workEnv    = WorkEnv(work.toString)
    val authorizer = RecordingAuthorizer()
    val projects   = ProjectStore(work.resolve(".wvlet/projects").toString, authorizer)
    val profile    = Profile.defaultDuckDBProfile
    val threads    = ThreadManager()
    val queue      = TaskQueue(InMemoryItemStore())
    val runs       = ProjectFlowRuns(projects, authorizer, workEnv, profile, threads, queue)
    val env = Env(projects, runs, FlowApiImpl(workEnv, profile, threads, queue, runs), authorizer)
    try
      body(env)
    finally
      env.close()
      threads.close()

  private def deploy(
      env: Env,
      files: Map[String, String],
      manifest: String = """{ "name": "sales" }"""
  ) = ProjectTestDeploy.deploy(env.projects, manifest, files)

  private def awaitTerminal(env: Env, runId: String): FlowRunDetail =
    val deadline = System.currentTimeMillis() + 60000
    var detail   = Option.empty[FlowRunDetail]
    while detail.forall(d => d.run.state == FlowRunRecord.STATE_RUNNING) &&
      System.currentTimeMillis() < deadline
    do
      detail =
        try
          Some(env.api.getRun(FlowRunRequest(runId)))
        catch
          case _: ServiceException =>
            None
      Thread.sleep(50)
    detail.getOrElse(fail(s"Run ${runId} was not recorded"))

  private def awaitCondition(cond: => Boolean): Unit =
    val deadline = System.currentTimeMillis() + 60000
    while !cond && System.currentTimeMillis() < deadline do
      Thread.sleep(50)
    cond shouldBe true

  test("start a flow of the active revision and record the project and revision") {
    withEnv { env =>
      deploy(env, Map("orders.wv" -> (orders + flowFile("daily"))))
      deploy(env, Map("orders.wv" -> (orders + flowFile("daily") + flowFile("weekly"))))
      val started = env.api.startRun(FlowStartRequest("daily", Some("sales")))
      started.accepted shouldBe true
      started.message shouldContain "sales revision 2"
      val detail = awaitTerminal(env, started.runId)
      detail.run.state shouldBe FlowRunRecord.STATE_SUCCESS
      detail.run.project shouldBe Some("sales")
      detail.run.revision shouldBe Some(2)
      env.api.listRuns(FlowRunListRequest(project = Some("sales"))).map(_.runId) shouldBe
        List(started.runId)
      env.authorizer.asked.map(_.action) shouldContain ProjectAction.Trigger
    }
  }

  test("reject unknown flows and projects before starting a run") {
    withEnv { env =>
      deploy(env, Map("orders.wv" -> (orders + flowFile("daily"))))
      def statusOf(body: => Any): ServiceStatus = intercept[ServiceException](body).status
      statusOf(env.api.startRun(FlowStartRequest("nightly", Some("sales")))) shouldBe
        ServiceStatus.INVALID_REQUEST_U1
      statusOf(env.api.startRun(FlowStartRequest("daily", Some("missing")))) shouldBe
        ServiceStatus.NOT_FOUND_U5
      statusOf(env.api.startRun(FlowStartRequest("daily", Some("../x")))) shouldBe
        ServiceStatus.INVALID_REQUEST_U1
    }
  }

  test("start a flow of the server's work folder without a project") {
    withEnv { env =>
      val started = env.api.startRun(FlowStartRequest("local_flow"))
      val detail  = awaitTerminal(env, started.runId)
      detail.run.state shouldBe FlowRunRecord.STATE_SUCCESS
      detail.run.project shouldBe None
    }
  }

  test("resume a run with the revision it recorded, not the active one") {
    withEnv { env =>
      deploy(env, Map("orders.wv" -> (orders + flowFile("old_flow"))))
      deploy(env, Map("orders.wv" -> (orders + flowFile("daily"))))
      // A failed run of revision 1, whose flow revision 2 no longer has
      env
        .runs
        .store
        .save(
          FlowRunRecord(
            runId = "01failedrun",
            flowName = "old_flow",
            state = FlowRunRecord.STATE_FAILED,
            startedAtMillis = 100L,
            finishedAtMillis = Some(200L),
            project = Some("sales"),
            revision = Some(1)
          )
        )
      val resumed = env.api.resumeRun(FlowRunRequest("01failedrun"))
      resumed.accepted shouldBe true
      resumed.message shouldContain "sales revision 1"
      awaitCondition(
        env.runs.store.get("01failedrun").exists(_.state == FlowRunRecord.STATE_SUCCESS)
      )
      env.runs.store.get("01failedrun").get.revision shouldBe Some(1)
    }
  }

  test("show the flow graph of a project's active revision") {
    withEnv { env =>
      deploy(env, Map("orders.wv" -> (orders + flowFile("daily", Some("0 2 * * *")))))
      val graph = env.api.getFlowGraph(FlowGraphRequest(Some("sales")))
      graph.errors shouldBe Nil
      graph.project shouldBe Some("sales")
      graph.revision shouldBe Some(1)
      graph.flows.map(_.name) shouldBe List("daily")
      graph.flows.head.config.get("schedule") shouldBe Some("0 2 * * *")
      env.api.getFlowGraph(FlowGraphRequest()).flows.map(_.name) shouldBe List("local_flow")
    }
  }

  test("apply the manifest's target catalog and schema to a project's runs") {
    withEnv { env =>
      deploy(
        env,
        Map("orders.wv" -> (orders + flowFile("daily"))),
        """{ "name": "sales", "target": { "catalog": "memory", "schema": "marts" } }"""
      )
      val engine = env.runs.compile("sales").profile.defaultEngine
      engine.catalog shouldBe Some("memory")
      engine.schema shouldBe Some("marts")
    }
  }

  test("schedule the active revision's flows and follow deploys and rollbacks") {
    withEnv { env =>
      deploy(env, Map("orders.wv" -> (orders + flowFile("daily", Some("0 2 * * *")))))
      env.runs.start()
      awaitCondition(env.runs.scheduledFlows.get("sales").contains(List("daily")))
      deploy(
        env,
        Map("orders.wv" -> (orders + flowFile("hourly", Some("0 * * * *")) + flowFile("daily")))
      )
      awaitCondition(env.runs.scheduledFlows.get("sales").contains(List("hourly")))
      env.projects.activateRevision("sales", 1)
      awaitCondition(env.runs.scheduledFlows.get("sales").contains(List("daily")))
      // A revision that doesn't compile schedules nothing
      deploy(env, Map("orders.wv" -> "flow broken = {"))
      awaitCondition(env.runs.scheduledFlows.get("sales").contains(Nil))
    }
  }

end ProjectFlowRunsTest
