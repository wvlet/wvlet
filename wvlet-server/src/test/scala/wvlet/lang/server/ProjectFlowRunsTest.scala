package wvlet.lang.server

import wvlet.lang.access.*
import wvlet.lang.api.v1.flow.FlowApi.*
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.runner.FlowRunRecord
import wvlet.lang.runner.ThreadManager
import wvlet.lang.runner.activity.InMemoryItemStore
import wvlet.lang.runner.activity.TaskQueue
import wvlet.lang.runner.connector.ConnectorProvider
import wvlet.lang.server.auth.Authenticator
import com.sun.net.httpserver.HttpServer
import wvlet.lang.runner.WebhookTargets
import wvlet.uni.control.Control
import wvlet.uni.http.RequestAttributes
import wvlet.uni.http.ServiceException
import wvlet.lang.access.AccessAudit
import wvlet.lang.api.WvletLangException
import wvlet.lang.api.v1.job.JobInfo
import wvlet.lang.api.v1.job.JobKind
import wvlet.lang.api.v1.job.JobListRequest
import wvlet.lang.api.v1.job.JobRequest
import wvlet.lang.api.v1.job.JobRetryRequest
import wvlet.lang.api.v1.job.JobSpec
import wvlet.lang.api.v1.job.JobState
import wvlet.lang.server.job.FlowJobs
import wvlet.lang.server.job.JobAdmission
import wvlet.lang.server.job.JobApiImpl
import wvlet.lang.server.job.JobStore
import wvlet.lang.server.job.JobStoreConfig
import wvlet.lang.server.job.JobWrite
import wvlet.lang.server.job.MachineConfig
import wvlet.lang.server.job.MachineTasks
import wvlet.lang.server.job.QueueConfig
import wvlet.lang.server.job.QueueLimits
import wvlet.lang.server.job.QueuePath
import wvlet.lang.test.Eventually
import wvlet.uni.http.ServiceStatus
import wvlet.uni.test.UniTest

import java.net.InetSocketAddress
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.Files
import java.nio.file.Path
import java.time.Instant
import java.time.ZonedDateTime
import java.util.concurrent.ConcurrentLinkedQueue
import scala.collection.mutable
import scala.jdk.CollectionConverters.*

/** Runs and schedules of deployed projects' flows, from the revisions they compile */
class ProjectFlowRunsTest extends UniTest with Eventually:

  private val admin = RequestAttributes.empty.updated(Authenticator.identity, Principal.admin)

  private val orders = "val orders(id, amount) = [[1, 10], [2, 20]]\n"

  private def flowFile(name: String, schedule: Option[String] = None): String =
    val config = schedule.map(c => s" with { schedule: '${c}' }").getOrElse("")
    s"""flow ${name}${config} = {
       |  stage raw = from orders
       |  stage total = from raw | agg _.count
       |}
       |""".stripMargin

  private class RecordingAuthorizer(grants: Option[ProjectAuthorizer]) extends ProjectAuthorizer:
    val asked                                           = mutable.ListBuffer.empty[ProjectAccess]
    override def authorize(access: ProjectAccess): Unit =
      synchronized(asked += access)
      grants.foreach(_.authorize(access))

    // Policy projects get their owner from the authorizer, as on a server
    override def projectCreated(p: String, by: Principal): () => Unit = grants
      .map(_.projectCreated(p, by))
      .getOrElse(() => ())

  private case class Env(
      workEnv: WorkEnv,
      projects: ProjectStore,
      runs: ProjectFlowRuns,
      api: FlowApiImpl,
      authorizer: RecordingAuthorizer,
      store: JobStore,
      admission: JobAdmission,
      jobs: FlowJobs,
      jobApi: JobApiImpl
  ):
    def close(): Unit =
      api.close()
      runs.close()
      jobs.close()

    /** Takes a slot of a queue until the returned function is called */
    def occupy(queue: String): () => Unit =
      val id = s"other-${queue}"
      admission.submit(id, QueuePath.parse(queue), id)(() => ()) shouldBe None
      admission.ready(id)
      () => admission.finish(id)

    def state(runId: String): String = api.getRun(FlowRunRequest(runId), admin).run.state

    def job(jobId: String): JobInfo = jobApi.getJob(JobRequest(jobId), admin)

  private def withEnv[U](body: Env => U): U = withPolicyEnv(AccessControl.allowAll)(body)

  // Flow runs wait in `batch`, which runs one job and lets two wait
  private def withQueues[U](body: Env => U): U =
    withPolicyEnv(
      AccessControl.allowAll,
      QueueConfig.parse("""{"queues": {"batch": {"maxRunning": 1, "maxQueued": 2}},
          |  "selectors": [{"kind": "flow_run", "queue": "batch"}]}""".stripMargin)
    )(body)

  private def withPolicyEnv[U](
      access: AccessControl,
      queues: QueueConfig = QueueConfig.default,
      work: Path = Files.createTempDirectory("wvlet-project-runs-work"),
      profile: Profile = Profile.defaultDuckDBProfile,
      records: Option[ProjectRecords] = None
  )(body: Env => U): U =
    // A .wv file keeps the work folder's target/ in the temp folder
    Files.writeString(work.resolve("local.wv"), orders + flowFile("local_flow"))
    val workEnv    = WorkEnv(work.toString)
    val authorizer = RecordingAuthorizer(
      if access.isAllowAll then
        None
      else
        Some(
          GrantProjectAuthorizer(
            access,
            Map("bob" -> Set(Option("acme"))).withDefaultValue(Set.empty)
          )
        )
    )
    val projects = ProjectStore(
      work.resolve(".wvlet/projects").toString,
      authorizer,
      storage = records
    )
    val threads = ThreadManager()
    val queue   = TaskQueue(InMemoryItemStore())
    val store   = JobStore.open(JobStoreConfig(work.resolve(".wvlet/jobs").toString))
    store.recover(Instant.now())
    val admission = JobAdmission(QueueLimits(Some(4), Some(100)), queues)
    val jobs      = FlowJobs(store, admission, access, threads)
    val runs      = ProjectFlowRuns(
      projects,
      authorizer,
      workEnv,
      profile,
      queue,
      access,
      jobs,
      retryMillis = 100L
    )
    val workFolder = WorkFolderFlowRuns(workEnv, profile, queue, jobs)
    val api        = FlowApiImpl(workEnv, workFolder, runs, jobs, access)
    jobs.recover(j =>
      if j.spec.project.isDefined then
        runs.bodyOf(j.spec)
      else
        workFolder.bodyOf(j.spec)
    )
    val env = Env(
      workEnv,
      projects,
      runs,
      api,
      authorizer,
      store,
      admission,
      jobs,
      JobApiImpl(
        store,
        access,
        queries = null,
        flows = api,
        admission,
        MachineTasks(store, MachineConfig.none, access, AccessAudit.none)
      )
    )
    try
      body(env)
    finally
      env.close()
      threads.close()
      store.close()

  end withPolicyEnv

  private def deploy(
      env: Env,
      files: Map[String, String],
      manifest: String = """{ "name": "sales" }""",
      principal: Principal = Principal.admin
  ) = ProjectTestDeploy.deploy(env.projects, manifest, files, principal = principal)

  private def awaitTerminal(env: Env, runId: String): FlowRunDetail =
    eventuallyFound(s"the end of run ${runId}") {
      try
        Some(env.api.getRun(FlowRunRequest(runId), admin)).filter(
          _.run.state != FlowRunRecord.STATE_RUNNING
        )
      catch
        case _: ServiceException =>
          None
    }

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
      eventually("the resumed run")(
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
      eventually("the schedule")(env.runs.scheduledFlows.get("sales").contains(List("daily")))
      deploy(
        env,
        Map("orders.wv" -> (orders + flowFile("hourly", Some("0 * * * *")) + flowFile("daily")))
      )
      eventually("the schedule")(env.runs.scheduledFlows.get("sales").contains(List("hourly")))
      env.projects.activateRevision("sales", 1)
      eventually("the schedule")(env.runs.scheduledFlows.get("sales").contains(List("daily")))
      // A revision that doesn't compile schedules nothing
      deploy(env, Map("orders.wv" -> "flow broken = {"))
      eventually("the schedule")(env.runs.scheduledFlows.get("sales").contains(Nil))
    }
  }

  test("schedule a project once its storage is back, and keep its schedules until then") {
    val records = FailingProjectRecords(
      Files.createTempDirectory("wvlet-project-runs-records").toString
    )
    withPolicyEnv(AccessControl.allowAll, records = Some(records)) { env =>
      def scheduled = env.runs.scheduledFlows.get("sales")
      deploy(env, Map("orders.wv" -> (orders + flowFile("daily", Some("0 2 * * *")))))
      records.listsToFail.set(1)
      records.foldersToFail.set(2)
      env.runs.start()
      eventually("the schedule")(scheduled.contains(List("daily")))
      records.foldersToFail.get() shouldBe 0
      // The same revision again
      records.foldersToFail.set(Int.MaxValue)
      env.runs.reloadNow("sales")
      scheduled shouldBe Some(List("daily"))
      // Not even known to be the same
      records.activesToFail.set(1)
      env.runs.reloadNow("sales")
      scheduled shouldBe Some(List("daily"))
      records.activesToFail.set(0)
      // Not the schedules of another revision
      deploy(env, Map("orders.wv" -> (orders + flowFile("hourly", Some("0 * * * *")))))
      eventually("the schedule")(scheduled.contains(Nil))
      records.foldersToFail.set(0)
      eventually("the schedule")(scheduled.contains(List("hourly")))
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

  test("run a project's flows as its deployer, and stop the next run once run_job is revoked") {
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

  test("post webhooks of a non-admin's flow only to the URLs that the operator lists") {
    val received = ConcurrentLinkedQueue[(String, String)]()
    val listener = HttpServer.create(InetSocketAddress("127.0.0.1", 0), 0)
    val url      = s"http://127.0.0.1:${listener.getAddress.getPort}"
    listener.createContext(
      "/",
      exchange =>
        val path   = exchange.getRequestURI.getPath
        received.add(path -> String(exchange.getRequestBody.readAllBytes(), UTF_8))
        val status =
          if path == "/open/moved" then
            exchange.getResponseHeaders.add("Location", s"${url}/private/hook")
            307
          else
            200
        exchange.sendResponseHeaders(status, -1)
        exchange.close()
    )
    listener.start()
    val before = WebhookTargets.process

    def run(env: Env, flow: String): FlowRunDetail =
      val started = env.api.startRun(FlowStartRequest(flow, Some("sales")), admin)
      val detail  = awaitTerminal(env, started.runId)
      // The job ends after the hooks of its run
      eventually("the end of the run")(env.job(started.runId).state.isFinished)
      detail
    try
      withPolicyEnv(acmePolicy) { env =>
        def flow(name: String, path: String): String =
          s"""flow ${name} = {
             |  stage send = from orders | activate('webhook', url = '${url}${path}')
             |}
             |""".stripMargin
        val hooked =
          s"""flow hooked with { on_success: activate('webhook', url = '${url}/open/done') } = {
             |  stage total = from orders | agg _.count
             |}
             |""".stripMargin
        val flows =
          flow("sends", "/open/hook") + flow("strays", "/private/hook") +
            flow("moves", "/open/moved") + hooked
        deploy(env, Map("orders.wv" -> (orders + flows)), principal = carol)

        WebhookTargets.setProcess(WvletServerConfig().webhookTargets)
        val refused = run(env, "sends")
        refused.run.state shouldBe FlowRunRecord.STATE_FAILED
        stageErrors(refused) shouldContain "allowWebhooks"
        // A denial is not retried, and a denied hook doesn't change the run
        refused.stages.map(_.attempts).max shouldBe 1
        run(env, "hooked").run.state shouldBe FlowRunRecord.STATE_SUCCESS
        received.asScala.toList shouldBe Nil

        WebhookTargets.setProcess(
          WvletServerConfig(allowWebhooks = Seq(s"${url}/open/")).webhookTargets
        )
        run(env, "sends").run.state shouldBe FlowRunRecord.STATE_SUCCESS
        received.asScala.map(_._1).toList shouldBe List("/open/hook")
        received.peek()._2 shouldContain "\"amount\":20"
        stageErrors(run(env, "strays")) shouldContain "allowWebhooks"
        stageErrors(run(env, "moves")) shouldContain "status 307"
        run(env, "hooked").run.state shouldBe FlowRunRecord.STATE_SUCCESS
        received.asScala.exists(_._1 == "/open/done") shouldBe true
        received.asScala.exists(_._1.startsWith("/private")) shouldBe false
      }
    finally
      WebhookTargets.setProcess(before)
      listener.stop(0)
    end try
  }

  test("keep running a project's flows as its deployer after its ownership moves to an admin") {
    val access = InMemoryAccessControl(acmePolicy.currentPolicy.copy(admins = Set("root")))
    withPolicyEnv(access) { env =>
      deploy(env, Map("orders.wv" -> (orders + flowFile("daily"))), principal = carol)
      val sales                                         = SecurableObject.project("sales")
      def on(privilege: Privilege, user: String): Grant = Grant(
        privilege,
        sales,
        Grantee.User(user)
      )
      access.grant(on(Privilege.deploy, "carol"))
      access.grant(on(Privilege.ownership, "root"))
      access.revoke(on(Privilege.ownership, "carol"))

      env.runs.authorizeTrigger("sales", carol)
      intercept[ServiceException](env.runs.authorizeTrigger("sales", Principal("mallory")))
        .status shouldBe ServiceStatus.PERMISSION_DENIED_U14
      env.runs.runAsOf("sales", 1) shouldBe carol
      env.runs.compile("sales").principal shouldBe carol
    }
  }

  test("run each revision as the user who deployed it, also when another user owns the project") {
    val access = acmePolicy
    withPolicyEnv(access) { env =>
      val files = Map("orders.wv" -> (orders + flowFile("daily")))
      deploy(env, files, principal = carol)
      access.grant(Grant(Privilege.deploy, SecurableObject.project("sales"), Grantee.User("alice")))
      deploy(env, files, principal = alice)
      env.runs.runAsOf("sales", 1) shouldBe carol
      env.runs.runAsOf("sales", 2) shouldBe alice

      // A resumed run keeps the identity of the revision it recorded
      env
        .runs
        .store
        .save(
          FlowRunRecord(
            runId = "01failedrun",
            flowName = "daily",
            state = FlowRunRecord.STATE_FAILED,
            startedAtMillis = 100L,
            finishedAtMillis = Some(200L),
            project = Some("sales"),
            revision = Some(1)
          )
        )
      env.api.resumeRun(FlowRunRequest("01failedrun"), admin).accepted shouldBe true
      awaitJob(env, "01failedrun").spec.runAsUser shouldBe "carol"

      // A scheduled fire uses that of the active revision
      env.runs.reloadNow("sales")
      env.runs.fire("sales", "daily", ZonedDateTime.now())
      eventually("the job of the resumed run")(
        env
          .store
          .list(JobListRequest(), _ => true)
          .jobs
          .exists(j => j.jobId != "01failedrun" && j.spec.runAsUser == "alice")
      )
    }
  }

  test("resume a run of an identity the project has dropped only for who may set it again") {
    val access = acmePolicy
    withPolicyEnv(access) { env =>
      val files                    = Map("orders.wv" -> (orders + flowFile("daily")))
      def manifest(runAs: String)  = s"""{ "name": "sales", "runAs": "${runAs}" }"""
      def as(principal: Principal) = RequestAttributes
        .empty
        .updated(Authenticator.identity, principal)
      def failedRun(runId: String, revision: Int): Unit = env
        .runs
        .store
        .save(
          FlowRunRecord(
            runId = runId,
            flowName = "daily",
            state = FlowRunRecord.STATE_FAILED,
            startedAtMillis = 100L,
            finishedAtMillis = Some(200L),
            project = Some("sales"),
            revision = Some(revision)
          )
        )
      deploy(env, files, manifest("bob"), principal = alice)
      deploy(env, files, manifest("alice"), principal = alice)
      access.grant(
        Grant(Privilege.trigger, SecurableObject.project("sales"), Grantee.User("carol"))
      )
      failedRun("01dropped", 1)
      failedRun("01current", 2)

      intercept[ServiceException](env.api.resumeRun(FlowRunRequest("01dropped"), as(carol)))
        .status shouldBe ServiceStatus.PERMISSION_DENIED_U14
      env.api.resumeRun(FlowRunRequest("01current"), as(carol)).accepted shouldBe true
      env.api.resumeRun(FlowRunRequest("01dropped"), as(alice)).accepted shouldBe true
      awaitJob(env, "01current").spec.runAsUser shouldBe "alice"
      awaitJob(env, "01dropped").spec.runAsUser shouldBe "bob"
    }
  }

  test("refuse to run a revision without runAs and deployer, whoever owns the project") {
    val access = acmePolicy
    withPolicyEnv(access) { env =>
      // The static-token admin's client may leave out who deploys
      ProjectTestDeploy.deploy(
        env.projects,
        """{ "name": "sales" }""",
        Map("orders.wv" -> (orders + flowFile("daily"))),
        deployer = None
      )
      access.grant(
        Grant(Privilege.ownership, SecurableObject.project("sales"), Grantee.User("carol"))
      )
      env.projects.readRevision("sales", 1).deployer shouldBe None
      intercept[ServiceException](env.runs.runAsOf("sales", 1)).status shouldBe
        ServiceStatus.PERMISSION_DENIED_U14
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

  test("need write or append on a table that an earlier run of the project saved") {
    val work = Files.createTempDirectory("wvlet-project-runs-work")
    for engine <- Seq(
        // Without storage of its own, the project gets databases in its folder
        ConnectorConfig("wvlet", "wvlet", default = true),
        ConnectorConfig(
          "wvlet",
          "wvlet",
          default = true,
          properties = Map("lstore" -> work.resolve("lstore").toString)
        ),
        ConnectorConfig(
          "duck",
          "duckdb",
          default = true,
          properties = Map("path" -> work.resolve("flows.db").toString)
        )
      )
    do
      val access                                   = acmePolicy
      def grant(p: Privilege, on: SecurableObject) = access.grant(
        Grant(p, on, Grantee.User("carol"))
      )
      withPolicyEnv(access, profile = Profile("p", Seq(engine))) { env =>
        deploy(
          env,
          Map("f.wv" -> """flow replace = { stage a = from [[1]] as t(id) | save to kept }
                |flow add = { stage a = from [[2]] as t(id) | append to kept }""".stripMargin),
          principal = carol
        )
        def run(flow: String): FlowRunDetail = awaitTerminal(
          env,
          env.api.startRun(FlowStartRequest(flow, Some("sales")), admin).runId
        )
        grant(Privilege.usage, SecurableObject.catalog("memory"))
        grant(Privilege.create, SecurableObject.schema("memory", "main"))
        stageErrors(run("replace")) shouldBe ""
        val table = "on table memory.main.kept"
        stageErrors(run("replace")) shouldContain s"has no write privilege ${table}"
        stageErrors(run("add")) shouldContain s"has no append privilege ${table}"
        grant(Privilege.write, SecurableObject.table("memory", "main", "kept"))
        stageErrors(run("replace")) shouldBe ""
      }
    end for
  }

  test("read a table of another connector with the grants of the project's principal") {
    val work = Files.createTempDirectory("wvlet-project-runs-work")
    val shop = ConnectorConfig(
      name = "shop",
      `type` = "duckdb",
      properties = Map("path" -> work.resolve("shop.db").toString)
    )
    val engine = ConnectorConfig(name = "wvlet", `type` = "wvlet", default = true)
    Control.withResource(ConnectorProvider(WorkEnv(work.toString))) {
      _.getDBConnector(shop).execute("create table items as select 1 as id")
    }
    val access = acmePolicy
    withPolicyEnv(access, work = work, profile = Profile("shops", Seq(engine, shop))) { env =>
      deploy(
        env,
        Map("f.wv" -> "flow read = { stage a = from shop.main.items }"),
        principal = carol
      )
      def run() = awaitTerminal(
        env,
        env.api.startRun(FlowStartRequest("read", Some("sales")), admin).runId
      )
      run().run.state shouldBe FlowRunRecord.STATE_FAILED
      access.grantAll(
        Seq(
          Grant(Privilege.usage, SecurableObject.connection("shop"), Grantee.User("carol")),
          Grant(Privilege.usage, SecurableObject.catalog("shop"), Grantee.User("carol")),
          Grant(Privilege.usage, SecurableObject.schema("shop", "main"), Grantee.User("carol")),
          Grant(
            Privilege.read,
            SecurableObject.table("shop", "main", "items"),
            Grantee.User("carol")
          )
        )
      )
      val granted = run()
      stageErrors(granted) shouldBe ""
      granted.run.state shouldBe FlowRunRecord.STATE_SUCCESS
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

  private def awaitJob(env: Env, jobId: String): JobInfo =
    eventually(s"the end of job ${jobId}")(env.job(jobId).state.isFinished)
    env.job(jobId)

  test("record a run as a job that starts at once without a queues file") {
    withEnv { env =>
      val flow =
        """flow daily(segment: string = 'x', days: int = -1, since: date = '2026-01-01'::date) with {
          |  concurrency: 1
          |} = {
          |  stage raw = from orders | add segment as s, days as d, since as f
          |}
          |""".stripMargin
      deploy(env, Map("orders.wv" -> (orders + flow)))
      val started = env
        .api
        .startRun(FlowStartRequest("daily(segment = 'a', days = -5)", Some("sales")), admin)
      started.message shouldContain "Started sales revision 1"
      started.jobId shouldBe Some(started.runId)
      val job = awaitJob(env, started.runId)
      job.state shouldBe JobState.FINISHED
      job.kind shouldBe JobKind.FLOW_RUN
      job.spec.project shouldBe Some("sales")
      job.spec.revision shouldBe Some(1)
      job.spec.flowArgs shouldBe
        Map("segment" -> "'a'", "days" -> "-5", "since" -> "'2026-01-01'::date")
      val run = env.api.getRun(FlowRunRequest(started.runId), admin).run
      (run.state, run.jobId, run.queue) shouldBe
        (FlowRunRecord.STATE_SUCCESS, Some(started.runId), Some("default"))

      // Over the flow's limit a run is still skipped
      env.runs.store.save(runningRecord("other-run"))
      val skipped = env.api.startRun(FlowStartRequest("daily", Some("sales")), admin)
      awaitJob(env, skipped.runId).error.getOrElse("") shouldContain "Skipped"
      env.state(skipped.runId) shouldBe FlowRunRecord.STATE_SKIPPED
    }
  }

  private def runningRecord(runId: String) = FlowRunRecord(
    runId,
    "daily",
    FlowRunRecord.STATE_RUNNING,
    System.currentTimeMillis(),
    leaseExpiresAtMillis = Some(System.currentTimeMillis() + 600000),
    project = Some("sales"),
    revision = Some(1)
  )

  private def sales(concurrency: String = "") = Map(
    "orders.wv" ->
      (orders + flowFile("daily").replace("flow daily =", s"flow daily${concurrency} ="))
  )

  test("let runs wait in their queue, and cancel, resume, and retry a waiting one") {
    withQueues { env =>
      deploy(env, sales())
      val free            = env.occupy("batch")
      def start()         = env.api.startRun(FlowStartRequest("daily", Some("sales")), admin)
      val (first, second) = (start(), start())
      first.message shouldContain "in 'batch'"
      env.state(first.runId) shouldBe FlowJobs.StateQueued
      env.job(first.runId).waitingReason shouldBe Some("queue 'batch' is at 1/1 running")
      env.api.listRuns(FlowRunListRequest(), admin).map(_.state).distinct shouldBe
        List(FlowJobs.StateQueued)
      intercept[WvletLangException](start()).getMessage shouldContain "queue 'batch'"

      val e = intercept[ServiceException](env.api.resumeRun(FlowRunRequest(second.runId), admin))
      e.getMessage shouldContain "already waiting"
      env.jobApi.cancelJob(JobRequest(second.runId), admin).state shouldBe JobState.CANCELED
      env.state(second.runId) shouldBe FlowRunRecord.STATE_CANCELLED

      val request = JobRetryRequest(second.runId)
      val retried = env.jobApi.retryJob(request, admin)
      env.jobApi.retryJob(request, admin) shouldBe retried
      (retried.jobId == second.runId) shouldBe false
      env.state(second.runId) shouldBe FlowJobs.StateQueued

      free()
      awaitJob(env, first.runId).state shouldBe JobState.FINISHED
      awaitJob(env, retried.jobId).state shouldBe JobState.FINISHED
      env.state(second.runId) shouldBe FlowRunRecord.STATE_SUCCESS
      env.job(second.runId).state shouldBe JobState.CANCELED
      env.api.getRun(FlowRunRequest(second.runId), admin).run.jobId shouldBe Some(retried.jobId)
    }
  }

  test("wait at a flow's concurrency limit with a queues file, whoever holds its slot") {
    withQueues { env =>
      deploy(env, sales(" with { concurrency: 1 }"))
      // A run of another process
      env.runs.store.save(runningRecord("elsewhere"))
      val first  = env.api.startRun(FlowStartRequest("daily", Some("sales")), admin)
      val second = env.api.startRun(FlowStartRequest("daily", Some("sales")), admin)
      eventually("the start of the run")(env.job(first.runId).state == JobState.RUNNING)
      val log = Path.of(env.workEnv.logFile)
      eventually("the wait for a slot")(
        Files.exists(log) && Files.readString(log).contains(s"Run ${first.runId} waits: flow daily")
      )
      env.runs.store.get(first.runId) shouldBe None
      env.api.cancelRun(FlowRunRequest(first.runId), admin).accepted shouldBe true
      awaitJob(env, first.runId).state shouldBe JobState.CANCELED
      env.state(first.runId) shouldBe FlowRunRecord.STATE_CANCELLED
      // It never held a slot, so it waits for one again
      val resumed = env.api.resumeRun(FlowRunRequest(first.runId), admin).jobId.get

      env.runs.store.save(runningRecord("elsewhere").copy(state = FlowRunRecord.STATE_SUCCESS))
      awaitJob(env, second.runId).state shouldBe JobState.FINISHED
      awaitJob(env, resumed).state shouldBe JobState.FINISHED
      env.state(first.runId) shouldBe FlowRunRecord.STATE_SUCCESS
    }
  }

  test("run a flow's parallel stages one after another in a queue with one slot") {
    withQueues { env =>
      deploy(
        env,
        Map("orders.wv" -> (orders + """flow wide = {
                |  stage a = from orders
                |  stage b = from orders
                |  stage c = from orders
                |  stage d = merge a, b, c
                |}
                |""".stripMargin))
      )
      val run = env.api.startRun(FlowStartRequest("wide", Some("sales")), admin)
      val job = awaitJob(env, run.runId)
      (job.state, job.error) shouldBe (JobState.FINISHED, None)
      env.admission.stageUsage.get(QueuePath.parse("batch")) shouldBe None
    }
  }

  test("show and resume a run that ended before it had a record") {
    withQueues { env =>
      deploy(env, sales())
      val spec = JobSpec(
        project = Some("sales"),
        revision = Some(1),
        flow = Some("daily"),
        flowRunId = Some("lost-run")
      )
      val lost = JobInfo(
        "lost-run",
        JobKind.FLOW_RUN,
        JobState.QUEUED,
        queue = "batch",
        target = "local",
        attemptId = "a1",
        ownerUser = "alice",
        spec = spec,
        createdAt = Instant.now()
      )
      env
        .store
        .write(
          Seq(
            JobWrite.Create(lost),
            JobWrite.Start("lost-run", "a1", Instant.now()),
            JobWrite.Finish("lost-run", "a1", JobState.LOST, Instant.now())
          )
        )
      env.state("lost-run") shouldBe FlowRunRecord.STATE_FAILED
      val retried = env.jobApi.retryJob(JobRetryRequest("lost-run"), admin)
      awaitJob(env, retried.jobId).state shouldBe JobState.FINISHED
      env.state("lost-run") shouldBe FlowRunRecord.STATE_SUCCESS

      // A fatal error ends the job, and a run without a record gets one
      val broken =
        env
          .jobs
          .submit(Principal.admin, spec.copy(flowRunId = Some("broken")))((_, _) =>
            throw StackOverflowError()
          )
      awaitJob(env, broken.jobId).state shouldBe JobState.FAILED
      env.state("broken") shouldBe FlowRunRecord.STATE_FAILED
    }
  }

  test("skip a scheduled run when its queue is full, and keep its fire time when it waits") {
    withQueues { env =>
      deploy(env, Map("orders.wv" -> (orders + flowFile("daily", Some("0 2 * * *")))))
      env.runs.reloadNow("sales")
      val free     = env.occupy("batch")
      val fireTime = ZonedDateTime.parse("2026-12-01T02:00:00Z")
      (0 until 3).foreach(i => env.runs.fire("sales", "daily", fireTime.plusDays(i)))
      val runs = env.api.listRuns(FlowRunListRequest(), admin)
      runs.map(_.state).sorted shouldBe
        List(FlowJobs.StateQueued, FlowJobs.StateQueued, FlowRunRecord.STATE_SKIPPED)
      free()
      val ran = runs.filter(_.state == FlowJobs.StateQueued)
      ran.foreach(r => awaitJob(env, r.runId).state shouldBe JobState.FINISHED)
      ran.map(r => env.runs.store.get(r.runId).get.runTimeMillis.get).toSet shouldBe
        Set(0, 1).map(i => fireTime.plusDays(i).toInstant.toEpochMilli)
    }
  }

  test("run the waiting runs of a stopped server once, in their order") {
    val work   = Files.createTempDirectory("wvlet-project-runs-restart")
    val queues = QueueConfig.parse("""{"queues": {"batch": {"maxRunning": 1}},
        |  "selectors": [{"kind": "flow_run", "queue": "batch"}]}""".stripMargin)
    val runIds =
      withPolicyEnv(AccessControl.allowAll, queues, work) { env =>
        deploy(env, sales())
        env.occupy("batch")
        val project = env.api.startRun(FlowStartRequest("daily", Some("sales")), admin)
        val local   = env.api.startRun(FlowStartRequest("local_flow"), admin)
        List(project.runId, local.runId)
      }
    withPolicyEnv(AccessControl.allowAll, queues, work) { env =>
      val jobs = runIds.map(awaitJob(env, _))
      jobs.map(_.state).distinct shouldBe List(JobState.FINISHED)
      jobs.map(_.startedAt.get.toEpochMilli).sorted shouldBe jobs.map(_.startedAt.get.toEpochMilli)
      runIds.foreach(env.state(_) shouldBe FlowRunRecord.STATE_SUCCESS)
      env.store.events(runIds.head).map(_.state) shouldBe
        Seq(JobState.QUEUED, JobState.QUEUED, JobState.RUNNING, JobState.FINISHED)
    }
  }

  test("give a secret argument to a run that waited across a restart, and to a resumed one") {
    val work   = Files.createTempDirectory("wvlet-project-runs-arguments")
    val queues = QueueConfig.parse("""{"queues": {"batch": {"maxRunning": 1}},
        |  "selectors": [{"kind": "flow_run", "queue": "batch"}]}""".stripMargin)
    val flow =
      """flow daily(token: string) = {
        |  stage raw = from [["a"]] as t(x) where token = 'kept-Value'
        |}
        |""".stripMargin
    val runIds =
      withPolicyEnv(AccessControl.allowAll, queues, work) { env =>
        deploy(env, Map("f.wv" -> flow))
        env.occupy("batch")
        def start() =
          env
            .api
            .startRun(FlowStartRequest("daily(token = 'kept-Value')", Some("sales")), admin)
            .runId
        val waiting  = start()
        val canceled = start()
        env.api.cancelRun(FlowRunRequest(canceled), admin).accepted shouldBe true
        env.api.getRun(FlowRunRequest(waiting), admin).run.flowCall shouldBe "daily(token = ***)"
        List(waiting, canceled)
      }
    withPolicyEnv(AccessControl.allowAll, queues, work) { env =>
      val resumed = env.api.resumeRun(FlowRunRequest(runIds(1)), admin).jobId.get
      List(runIds.head, resumed).foreach(awaitJob(env, _).state shouldBe JobState.FINISHED)
      runIds.foreach { id =>
        val run = env.api.getRun(FlowRunRequest(id), admin)
        run.run.flowCall shouldBe "daily(token = ***)"
        // The stage has a row only with the real value
        run.stages.map(_.rows) shouldBe List(Some(1L))
      }
    }
  }

end ProjectFlowRunsTest
