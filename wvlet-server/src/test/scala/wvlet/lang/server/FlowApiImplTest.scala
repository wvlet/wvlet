package wvlet.lang.server

import wvlet.lang.access.AccessControl
import wvlet.lang.runner.activity.InMemoryItemStore
import wvlet.lang.runner.activity.TaskQueue
import wvlet.lang.api.v1.flow.FlowApi
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.runner.FlowRunRecord
import wvlet.lang.runner.FlowRunRegistry
import wvlet.lang.runner.StageRunRecord
import wvlet.lang.test.WvletDITest
import wvlet.lang.access.Principal
import wvlet.lang.server.auth.Authenticator
import wvlet.lang.server.job.JobAdmission
import wvlet.lang.server.job.JobStore
import wvlet.lang.server.job.JobStoreConfig
import wvlet.lang.server.job.QueueConfig
import wvlet.lang.server.job.QueueLimits
import wvlet.uni.http.RequestAttributes
import wvlet.uni.http.ServiceException
import wvlet.uni.http.ServiceStatus

import java.nio.file.Files

class FlowApiImplTest extends WvletDITest:

  private val admin = RequestAttributes.empty.updated(Authenticator.identity, Principal.admin)

  private def refused(status: ServiceStatus, text: String)(call: => Any): Unit =
    val e = intercept[ServiceException](call)
    e.status shouldBe status
    e.getMessage shouldContain text

  private lazy val workDir: String =
    val dir = Files.createTempDirectory("wvlet-flow-api-test")
    // A .wv file makes the folder a wvlet workspace, so targetFolder stays under this temp dir
    Files.writeString(dir.resolve("dummy.wv"), "")
    Files.writeString(
      dir.resolve("orders.wv"),
      """val orders(id, amount) = [[1, 10], [2, 20]]
        |
        |flow orders_flow with { schedule: '0 2 * * *' } = {
        |  stage raw = from orders
        |  stage daily = from raw | select id, amount
        |  stage notify = depends on daily
        |}
        |""".stripMargin
    )
    val registry = FlowRunRegistry.forWorkEnv(WorkEnv(dir.toString))
    registry.save(
      FlowRunRecord(
        runId = "run1",
        flowName = "FlowA",
        state = FlowRunRecord.STATE_SUCCESS,
        startedAtMillis = 100L,
        finishedAtMillis = Some(150L),
        stages = List(
          StageRunRecord(
            "src",
            "success",
            1,
            None,
            Some("__wv_flow_run1_src"),
            startedAtMillis = Some(105L),
            finishedAtMillis = Some(130L),
            rows = Some(42L)
          ),
          StageRunRecord("out", "success", 1, None, Some("__wv_flow_run1_out"))
        ),
        args = Map("segment" -> "'a'"),
        runTimeMillis = Some(90L)
      )
    )
    registry.save(
      FlowRunRecord(
        runId = "run2",
        flowName = "FlowB",
        state = FlowRunRecord.STATE_FAILED,
        startedAtMillis = 200L,
        finishedAtMillis = Some(260L),
        stages = List(StageRunRecord("broken", "failed", 3, Some("boom"), None))
      )
    )
    registry.save(
      FlowRunRecord(
        runId = "run3",
        flowName = "FlowC",
        state = FlowRunRecord.STATE_RUNNING,
        startedAtMillis = 300L,
        finishedAtMillis = None,
        leaseExpiresAtMillis = Some(Long.MaxValue),
        stages = List(
          StageRunRecord(
            "gate",
            "running",
            1,
            waitingSinceMillis = Some(310L),
            lastPollAtMillis = Some(320L)
          )
        )
      )
    )
    registry.save(
      FlowRunRecord(
        runId = "run4",
        flowName = "FlowD",
        state = FlowRunRecord.STATE_SKIPPED,
        startedAtMillis = 400L,
        finishedAtMillis = Some(400L),
        stages = Nil
      )
    )
    dir.toString

  end workDir

  initDesign:
    _.bindImpl[FlowApi, FlowApiImpl]
      .bindInstance[WorkEnv](WorkEnv(workDir))
      .bindInstance[Profile](Profile.defaultDuckDBProfile)
      .bindInstance[TaskQueue](TaskQueue(InMemoryItemStore()))
      .bindInstance[ProjectStore](ProjectStore(s"${workDir}/.wvlet/projects"))
      .bindInstance[ProjectAuthorizer](ProjectAuthorizer.allowAll)
      .bindInstance[AccessControl](AccessControl.allowAll)
      .bindInstance[JobAdmission](JobAdmission(QueueLimits(), QueueConfig.default))
      .bindProvider((_: WorkEnv) => JobStore.open(JobStoreConfig(s"${workDir}/.wvlet/jobs")))
      .onShutdown(_.close())

  test("return the stage graph of the work folder's flows") {
    val graph = dep[FlowApi].getFlowGraph(FlowApi.FlowGraphRequest(), admin)
    graph.errors shouldBe Nil
    val flow = graph.flows.find(_.name == "orders_flow").get
    flow.file shouldContain "orders.wv"
    flow.config shouldBe Map("schedule" -> "0 2 * * *")
    flow.stages.map(_.name) shouldBe List("raw", "daily", "notify")
    val Seq(raw, daily, notify) = flow.stages
    raw.inputs shouldBe List("orders")
    daily.inputs shouldBe List("raw")
    notify.dependsOn shouldBe List("daily")
  }

  test("list recorded runs most recent first") {
    val api  = dep[FlowApi]
    val runs = api.listRuns(FlowApi.FlowRunListRequest(), admin)
    runs.map(_.runId) shouldBe List("run4", "run3", "run2", "run1")
    val r1 = runs.last
    r1.flowName shouldBe "FlowA"
    r1.flowCall shouldBe "FlowA(segment = 'a')"
    r1.state shouldBe FlowRunRecord.STATE_SUCCESS
    r1.startedAtMillis shouldBe 100L
    r1.finishedAtMillis shouldBe Some(150L)
    r1.runTimeMillis shouldBe Some(90L)
  }

  test("filter runs by flow name and bound the list size") {
    val api = dep[FlowApi]
    api.listRuns(FlowApi.FlowRunListRequest(flowName = Some("FlowA")), admin).map(_.runId) shouldBe
      List("run1")
    api.listRuns(FlowApi.FlowRunListRequest(limit = 1), admin).map(_.runId) shouldBe List("run4")
    api.listRuns(FlowApi.FlowRunListRequest(flowName = Some("NoSuchFlow")), admin) shouldBe Nil
  }

  test("return per-stage details of a run") {
    val api    = dep[FlowApi]
    val detail = api.getRun(FlowApi.FlowRunRequest("run2"), admin)
    detail.run.runId shouldBe "run2"
    detail.run.state shouldBe FlowRunRecord.STATE_FAILED
    detail.stages.size shouldBe 1
    val stage = detail.stages.head
    stage.name shouldBe "broken"
    stage.state shouldBe "failed"
    stage.attempts shouldBe 3
    stage.error shouldBe Some("boom")
  }

  test("expose stage timings and row counts, absent in older records") {
    val stages = dep[FlowApi].getRun(FlowApi.FlowRunRequest("run1"), admin).stages
    stages.head.startedAtMillis shouldBe Some(105L)
    stages.head.finishedAtMillis shouldBe Some(130L)
    stages.head.rows shouldBe Some(42L)
    stages.head.elapsedMillis(1000L) shouldBe Some(25L)
    stages.last.elapsedMillis(1000L) shouldBe None
  }

  test("list stages only for the requested number of runs per flow") {
    val api = dep[FlowApi]
    api.listRuns(FlowApi.FlowRunListRequest(), admin).flatMap(_.stages) shouldBe Nil
    // Older runs of FlowA
    val store = FlowRunRegistry.forWorkEnv(dep[WorkEnv])
    val old   = store.get("run1").get.copy(runId = "run0", startedAtMillis = 50L)
    store.save(old)
    try
      api
        .listRuns(FlowApi.FlowRunListRequest(flowName = Some("FlowA"), stageRunsPerFlow = 1), admin)
        .map(r => r.runId -> r.stages.map(_.name)) shouldBe
        List("run1" -> List("src", "out"), "run0" -> Nil)
    finally store.delete("run0")
  }

  test("surface sensor liveness of a waiting stage") {
    val api   = dep[FlowApi]
    val stage = api.getRun(FlowApi.FlowRunRequest("run3"), admin).stages.head
    stage.name shouldBe "gate"
    stage.state shouldBe "running"
    stage.waitingSinceMillis shouldBe Some(310L)
    stage.lastPollAtMillis shouldBe Some(320L)
  }

  test("report an unknown run id as not found") {
    val api = dep[FlowApi]
    refused(ServiceStatus.NOT_FOUND_U5, "nosuchrun")(
      api.getRun(FlowApi.FlowRunRequest("nosuchrun"), admin)
    )
  }

  test("request cancellation of a running run through the shared store") {
    val api    = dep[FlowApi]
    val result = api.cancelRun(FlowApi.FlowRunRequest("run3"), admin)
    result.accepted shouldBe true
    result.message shouldContain "run3"
    // The cancel request is observable by the run's owning process through the store
    val registry = FlowRunRegistry.forWorkEnv(WorkEnv(workDir))
    registry.cancelRequested("run3") shouldBe true
    registry.clearCancelRequest("run3")
  }

  test("surface a pending cancel request only on non-terminal runs") {
    val api      = dep[FlowApi]
    val registry = FlowRunRegistry.forWorkEnv(WorkEnv(workDir))
    def flags    = api
      .listRuns(FlowApi.FlowRunListRequest(), admin)
      .map(r => r.runId -> r.cancelRequested)
    try
      flags.filter(_._2) shouldBe Nil
      api.cancelRun(FlowApi.FlowRunRequest("run3"), admin).accepted shouldBe true
      // A stale request on a terminal run is not reported as pending
      registry.requestCancel("run1")
      flags.toMap shouldBe Map("run1" -> false, "run2" -> false, "run3" -> true, "run4" -> false)
    finally
      registry.clearCancelRequest("run3")
      registry.clearCancelRequest("run1")
  }

  test("report cancelling a terminal run as a no-op") {
    val api    = dep[FlowApi]
    val result = api.cancelRun(FlowApi.FlowRunRequest("run1"), admin)
    result.accepted shouldBe false
    result.message shouldContain "already success"
  }

  test("report cancelling an unknown run as not found") {
    val api = dep[FlowApi]
    refused(ServiceStatus.NOT_FOUND_U5, "nosuchrun")(
      api.cancelRun(FlowApi.FlowRunRequest("nosuchrun"), admin)
    )
  }

  test("reject resuming a run still held by a live process") {
    val api = dep[FlowApi]
    refused(ServiceStatus.INVALID_REQUEST_U1, "still running")(
      api.resumeRun(FlowApi.FlowRunRequest("run3"), admin)
    )
  }

  test("report resuming a succeeded run as a no-op") {
    val api    = dep[FlowApi]
    val result = api.resumeRun(FlowApi.FlowRunRequest("run1"), admin)
    result.accepted shouldBe false
    result.message shouldContain "already succeeded"
  }

  test("reject resuming a skipped run") {
    val api = dep[FlowApi]
    refused(ServiceStatus.INVALID_REQUEST_U1, "skipped")(
      api.resumeRun(FlowApi.FlowRunRequest("run4"), admin)
    )
  }

  test("surface an unknown flow definition when resuming a failed run") {
    // run2's flow 'FlowB' is not defined in the workspace, so the synchronous compile step
    // reports the problem to the caller instead of failing silently in the background
    val api = dep[FlowApi]
    refused(ServiceStatus.INVALID_REQUEST_U1, "FlowB")(
      api.resumeRun(FlowApi.FlowRunRequest("run2"), admin)
    )
  }

  test("report resuming an unknown run as not found") {
    val api = dep[FlowApi]
    refused(ServiceStatus.NOT_FOUND_U5, "nosuchrun")(
      api.resumeRun(FlowApi.FlowRunRequest("nosuchrun"), admin)
    )
  }

end FlowApiImplTest
