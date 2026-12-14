package wvlet.lang.server

import wvlet.lang.access.*
import wvlet.lang.api.v1.flow.FlowApi.*
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.runner.FlowRunRecord
import wvlet.lang.runner.ThreadManager
import wvlet.lang.runner.activity.InMemoryItemStore
import wvlet.lang.runner.activity.TaskQueue
import wvlet.lang.server.auth.Authenticator
import wvlet.uni.http.RequestAttributes
import wvlet.uni.http.ServiceException
import wvlet.uni.http.ServiceStatus
import wvlet.uni.test.UniTest

import java.nio.file.Files
import scala.collection.mutable

/** Runs and schedules of deployed projects' flows, from the revisions they compile */
class ProjectFlowRunsTest extends UniTest:

  private val admin = RequestAttributes.empty.updated(Authenticator.identity, Principal.admin)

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

  private def withEnv[U](body: Env => U): U = withPolicyEnv(AccessControl.allowAll)(body)

  private def withPolicyEnv[U](access: AccessControl)(body: Env => U): U =
    val work = Files.createTempDirectory("wvlet-project-runs-work")
    // A .wv file keeps the work folder's target/ in the temp folder
    Files.writeString(work.resolve("local.wv"), orders + flowFile("local_flow"))
    val workEnv    = WorkEnv(work.toString)
    val authorizer = RecordingAuthorizer()
    val projects   = ProjectStore(
      work.resolve(".wvlet/projects").toString,
      if access.isAllowAll then
        authorizer
      else
        // Policy projects get their owner from the authorizer, as on a server
        new ProjectAuthorizer:
          private val grants                                    = GrantProjectAuthorizer(access)
          override def authorize(a: ProjectAccess)              = grants.authorize(a)
          override def projectCreated(p: String, by: Principal) = grants.projectCreated(p, by)
    )
    val profile = Profile.defaultDuckDBProfile
    val threads = ThreadManager()
    val queue   = TaskQueue(InMemoryItemStore())
    val runs    = ProjectFlowRuns(projects, authorizer, workEnv, profile, threads, queue, access)
    val env     = Env(
      projects,
      runs,
      FlowApiImpl(workEnv, profile, threads, queue, runs, access),
      authorizer
    )
    try
      body(env)
    finally
      env.close()
      threads.close()

  end withPolicyEnv

  private def deploy(
      env: Env,
      files: Map[String, String],
      manifest: String = """{ "name": "sales" }""",
      principal: Principal = Principal.admin
  ) = ProjectTestDeploy.deploy(env.projects, manifest, files, principal = principal)

  private def awaitTerminal(env: Env, runId: String): FlowRunDetail =
    val deadline = System.currentTimeMillis() + 60000
    var detail   = Option.empty[FlowRunDetail]
    while detail.forall(d => d.run.state == FlowRunRecord.STATE_RUNNING) &&
      System.currentTimeMillis() < deadline
    do
      detail =
        try
          Some(env.api.getRun(FlowRunRequest(runId), admin))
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
      val started = env.api.startRun(FlowStartRequest("daily", Some("sales")), admin)
      started.accepted shouldBe true
      started.message shouldContain "sales revision 2"
      val detail = awaitTerminal(env, started.runId)
      detail.run.state shouldBe FlowRunRecord.STATE_SUCCESS
      detail.run.project shouldBe Some("sales")
      detail.run.revision shouldBe Some(2)
      env.api.listRuns(FlowRunListRequest(project = Some("sales")), admin).map(_.runId) shouldBe
        List(started.runId)
      env.authorizer.asked.map(_.action) shouldContain ProjectAction.Trigger
    }
  }

  test("reject unknown flows and projects before starting a run") {
    withEnv { env =>
      deploy(env, Map("orders.wv" -> (orders + flowFile("daily"))))
      def statusOf(body: => Any): ServiceStatus = intercept[ServiceException](body).status
      statusOf(env.api.startRun(FlowStartRequest("nightly", Some("sales")), admin)) shouldBe
        ServiceStatus.INVALID_REQUEST_U1
      statusOf(env.api.startRun(FlowStartRequest("daily", Some("missing")), admin)) shouldBe
        ServiceStatus.NOT_FOUND_U5
      statusOf(env.api.startRun(FlowStartRequest("daily", Some("../x")), admin)) shouldBe
        ServiceStatus.INVALID_REQUEST_U1
    }
  }

  test("start a flow of the server's work folder without a project") {
    withEnv { env =>
      val started = env.api.startRun(FlowStartRequest("local_flow"), admin)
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
      val resumed = env.api.resumeRun(FlowRunRequest("01failedrun"), admin)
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
      val graph = env.api.getFlowGraph(FlowGraphRequest(Some("sales")), admin)
      graph.errors shouldBe Nil
      graph.project shouldBe Some("sales")
      graph.revision shouldBe Some(1)
      graph.flows.map(_.name) shouldBe List("daily")
      graph.flows.head.config.get("schedule") shouldBe Some("0 2 * * *")
      env.api.getFlowGraph(FlowGraphRequest(), admin).flows.map(_.name) shouldBe List("local_flow")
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

  private val alice = Principal("alice", org = Some("acme"))
  private val carol = Principal("carol", org = Some("acme"))

  // alice administers acme, carol may create its projects, and acme's members may run jobs
  private def acmePolicy: InMemoryAccessControl = InMemoryAccessControl(
    AccessPolicy(
      orgAdmins = Map("acme" -> Set("alice")),
      grants = Seq(
        Grant(Privilege.create, SecurableObject.org("acme"), Grantee.User("alice")),
        Grant(Privilege.create, SecurableObject.org("acme"), Grantee.User("carol")),
        Grant(Privilege.run_job, SecurableObject.org("acme"), Grantee.Org("acme"))
      )
    )
  )

  private def stageErrors(detail: FlowRunDetail): String = detail
    .stages
    .flatMap(_.error)
    .mkString("\n")

  test("run a project's flows as its owner, and stop the next run once run_job is revoked") {
    val access = acmePolicy
    withPolicyEnv(access) { env =>
      deploy(env, Map("orders.wv" -> (orders + flowFile("daily"))), principal = carol)
      env.runs.runAsOf("sales", 1) shouldBe carol
      val first = env.api.startRun(FlowStartRequest("daily", Some("sales")), admin)
      awaitTerminal(env, first.runId).run.state shouldBe FlowRunRecord.STATE_SUCCESS

      access.revoke(Grant(Privilege.run_job, SecurableObject.org("acme"), Grantee.Org("acme")))
      val second = env.api.startRun(FlowStartRequest("daily", Some("sales")), admin)
      val denied = awaitTerminal(env, second.runId)
      denied.run.state shouldBe FlowRunRecord.STATE_FAILED
      stageErrors(denied) shouldContain "user carol may not start jobs"
      // A denial is not retried
      denied.stages.map(_.attempts).max shouldBe 1
    }
  }

  test("check a stage's save against the grants of the revision's runAs") {
    val access = acmePolicy
    withPolicyEnv(access) { env =>
      val flow =
        s"""flow export = {
                    |  stage saved = from orders | save to sales_export
                    |}
                    |""".stripMargin
      deploy(
        env,
        Map("orders.wv" -> (orders + flow)),
        """{ "name": "sales", "runAs": "bob" }""",
        principal = alice
      )
      env.runs.runAsOf("sales", 1) shouldBe Principal("bob", org = Some("acme"))
      val denied = awaitTerminal(
        env,
        env.api.startRun(FlowStartRequest("export", Some("sales")), admin).runId
      )
      denied.run.state shouldBe FlowRunRecord.STATE_FAILED
      stageErrors(denied) shouldContain "user bob"

      access.grantAll(
        Seq(
          Grant(Privilege.usage, SecurableObject.catalog("memory"), Grantee.User("bob")),
          Grant(Privilege.create, SecurableObject.schema("memory", "main"), Grantee.User("bob"))
        )
      )
      val saved = awaitTerminal(
        env,
        env.api.startRun(FlowStartRequest("export", Some("sales")), admin).runId
      )
      stageErrors(saved) shouldBe ""
      saved.run.state shouldBe FlowRunRecord.STATE_SUCCESS
    }
  }

  test(
    "deny an activation to a file before the stage runs unless the run-as principal is an admin"
  ) {
    withPolicyEnv(acmePolicy) { env =>
      val out  = Files.createTempDirectory("wvlet-project-sink").resolve("out.csv")
      val flow =
        s"""flow export = {
                    |  stage out = from orders | activate('file', path: '${out}')
                    |}
                    |""".stripMargin
      deploy(env, Map("orders.wv" -> (orders + flow)), principal = carol)
      val denied = awaitTerminal(
        env,
        env.api.startRun(FlowStartRequest("export", Some("sales")), admin).runId
      )
      denied.run.state shouldBe FlowRunRecord.STATE_FAILED
      stageErrors(denied) shouldContain s"user carol may not write ${out}"
      Files.exists(out) shouldBe false
    }
  }

end ProjectFlowRunsTest
