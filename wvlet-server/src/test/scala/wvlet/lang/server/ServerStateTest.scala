package wvlet.lang.server

import wvlet.lang.api.v1.flow.FlowApi.FlowRunListRequest
import wvlet.lang.api.v1.frontend.FrontendRPC
import wvlet.lang.api.v1.job.JobInfo
import wvlet.lang.api.v1.job.JobKind
import wvlet.lang.api.v1.job.JobListRequest
import wvlet.lang.api.v1.job.JobSpec
import wvlet.lang.api.v1.job.JobState
import wvlet.lang.api.v1.task.TaskApi.PollRequest
import wvlet.lang.compiler.WvletProject
import wvlet.lang.runner.FlowRunRecord
import wvlet.lang.runner.FlowRunRegistry
import wvlet.lang.runner.activity.ActivityConfig
import wvlet.lang.runner.activity.PendingTask
import wvlet.lang.runner.activity.SQLiteItemStore
import wvlet.lang.runner.activity.TaskQueue
import wvlet.lang.runner.connector.ProjectClient
import wvlet.lang.server.job.JobStore
import wvlet.lang.server.job.JobStoreConfig
import wvlet.lang.server.job.JobWrite
import wvlet.uni.http.Http
import wvlet.uni.http.JVMHttpChannelFactory
import wvlet.uni.test.UniTest
import wvlet.uni.util.ULID

import java.nio.file.Files
import java.nio.file.Path
import java.time.Instant
import scala.jdk.CollectionConverters.*

/** Where a server process keeps what it runs and records, and what it reads at its start */
class ServerStateTest extends UniTest:

  private class Env:
    private val base = Files.createTempDirectory("server-state").toRealPath()
    val home: Path   = Files.createDirectory(base.resolve("home"))
    val work: Path   = Files.createDirectory(base.resolve("work"))
    val output: Path = base.resolve("out.parquet")

    def start(args: String*): ServerProcess = ServerProcess.start(
      home,
      home,
      work,
      ("--port" +: "0" +: args)*
    )

    /** The folder of the state of servers with this work folder */
    def stateFolder: Path =
      val folders = Files.list(home.resolve("server-state")).iterator().asScala.toList
      folders.size shouldBe 1
      folders.head

    private val flows =
      s"""flow every_minute with { schedule: cron('* * * * *') } = {
      |  stage a = from [[1]] as t(x)
      |}
      |flow waiting = {
      |  stage a = from [[1]] as t(x) save to '${output}'
      |}""".stripMargin

    /** A project's folder with the flows above */
    def project(): WvletProject =
      val dir = Files.createDirectory(base.resolve("project"))
      Files.writeString(dir.resolve("wvlet.json"), """{"name": "etl"}""")
      Files.writeString(dir.resolve("f.wv"), flows)
      WvletProject.of(dir.toString)

    /** What a server leaves: a project with a schedule, a run that waits, and an activity */
    def writeState(folder: Path, itemsDb: Path): Unit =
      ProjectTestDeploy.deploy(
        ProjectStore(folder.resolve("projects").toString),
        """{"name": "etl"}""",
        Map("f.wv" -> flows)
      )
      val run  = ULID.newULIDString
      val jobs = JobStore.open(JobStoreConfig(folder.resolve("jobs").toString))
      try
        jobs.write(
          Seq(
            JobWrite.Create(
              JobInfo(
                jobId = run,
                kind = JobKind.FLOW_RUN,
                state = JobState.QUEUED,
                queue = "default",
                target = "local",
                attemptId = ULID.newULIDString,
                ownerUser = "admin",
                ownerAdmin = true,
                spec = JobSpec(
                  project = Some("etl"),
                  revision = Some(1),
                  flow = Some("waiting"),
                  flowRunId = Some(run),
                  runAsUser = "admin"
                ),
                createdAt = Instant.now()
              )
            )
          )
        ) shouldBe Seq(true)
      finally jobs.close()
      Files.createDirectories(itemsDb.getParent)
      val items = SQLiteItemStore(itemsDb)
      try TaskQueue(items).enqueue(
          PendingTask("agent.test", "item1", "attempt1", Map("a" -> "b"), ActivityConfig(), 0L)
        )
      finally items.close()

    end writeState

  end Env

  private def withClient[A](server: ServerProcess)(body: FrontendRPC.RPCSyncClient => A): A =
    val port = server.awaitPort()
    Http.setDefaultChannelFactory(JVMHttpChannelFactory)
    val client = FrontendRPC.newRPCSyncClient(
      Http.client.withBaseUri(s"http://localhost:${port}").newSyncClient
    )
    try body(client)
    finally client.close()

  private def eventually(what: String, server: ServerProcess, seconds: Int)(
      cond: => Boolean
  ): Unit =
    val deadline = System.currentTimeMillis() + seconds * 1000L
    while !cond && System.currentTimeMillis() < deadline do
      Thread.sleep(100)
    if !cond then
      fail(s"Timed out waiting for ${what}:\n${server.output}")

  test("keep projects, jobs, and activities in the base folder, and read none in the work folder") {
    val env = Env()
    // The target/ folder of a project is in it
    Files.writeString(env.work.resolve("wvlet.json"), "{}")
    val inWork = env.work.resolve(".wvlet")
    env.writeState(inWork, env.work.resolve("target/flow-runs/items.db"))
    // Runs of the work folder's own flows stay in it, but none of a project
    val runs   = FlowRunRegistry(env.work.resolve("target/flow-runs"))
    val record = FlowRunRecord("run1", "own", FlowRunRecord.STATE_FAILED, 1L, Some(2L), Nil)
    runs.save(record)
    runs.save(record.copy(runId = "run2", project = Some("etl"), revision = Some(1)))

    val poll   = PollRequest(List("agent.test"), "worker1")
    val server = env.start()
    try
      withClient(server) { c =>
        c.ProjectApi.listProjects shouldBe Nil
        c.JobApi.listJobs(JobListRequest()).jobs shouldBe Nil
        c.TaskApi.poll(poll).hasTask shouldBe false
        c.FlowApi.listRuns(FlowRunListRequest()).map(_.runId) shouldBe List("run1")
      }
      server.output shouldContain s"Not reading ${inWork.resolve("projects")}"
      server.output shouldContain s"Not reading ${inWork.resolve("jobs")}"
    finally
      server.close()
    Files.exists(env.output) shouldBe false

    // The same files run where the server keeps them
    val env2 = Env()
    env2.start("--quit-immediately").process.waitFor() shouldBe 0
    env2.writeState(env2.stateFolder, env2.stateFolder.resolve("jobs/items.db"))
    val server2 = env2.start()
    try
      withClient(server2) { c =>
        c.ProjectApi.listProjects.map(_.name) shouldBe List("etl")
        c.TaskApi.poll(poll).hasTask shouldBe true
        eventually("the waiting run", server2, 30)(Files.exists(env2.output))
        eventually("the schedule", server2, 30)(
          server2.output.contains("Scheduled 1 flow(s) of etl")
        )
        c.JobApi.listJobs(JobListRequest()).jobs.map(_.spec.flow) shouldContain Some("waiting")
      }
      server2.output.contains("Not reading") shouldBe false
    finally
      server2.close()
  }

  // It waits for the next minute
  test("run a deployed project on its schedule after a restart", Integration) {
    val env   = Env()
    val first = env.start()
    try
      val client = ProjectClient(s"http://localhost:${first.awaitPort()}", None)
      try client.deploy(env.project()).revision shouldBe 1
      finally client.close()
    finally
      first.close()

    val second = env.start()
    try
      withClient(second) { c =>
        val restarted = System.currentTimeMillis()
        eventually("a scheduled run", second, 90) {
          c.FlowApi
            .listRuns(FlowRunListRequest())
            .exists(r =>
              r.flowName == "every_minute" && r.project.contains("etl") && r.state == "success" &&
                r.startedAtMillis >= restarted
            )
        }
      }
    finally second.close()
    Files.exists(env.work.resolve(".wvlet")) shouldBe false
  }

  test("have a folder for each work folder, however its path is written") {
    val env    = Env()
    val folder = ServerState.folderOf(env.work.toString)
    ServerState.folderOf(s"${env.work}/../work/") shouldBe folder
    val link = Files.createSymbolicLink(env.home.resolve("link"), env.work)
    ServerState.folderOf(link.toString) shouldBe folder
    (ServerState.folderOf(env.home.toString) == folder) shouldBe false
    val c = WvletServerConfig(workDir = env.work.toString)
    c.resolvedProjectsDir shouldBe s"${folder}/projects"
    c.resolvedJobsDir shouldBe s"${folder}/jobs"
  }

  test("say which settings to set when the base folder can't be written") {
    val env = Env()
    // A file in the place of the folder, which root can't write either
    Files.writeString(env.home.resolve("server-state"), "")
    val server = env.start()
    server.process.waitFor()
    server.output shouldContain "projectsDir of server.jsonc"
  }

end ServerStateTest
