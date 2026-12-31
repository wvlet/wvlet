package wvlet.lang.server.job

import wvlet.lang.api.v1.query.PastRun
import wvlet.lang.api.v1.query.PlanFeatures
import wvlet.lang.api.v1.query.QueryEngine
import wvlet.lang.api.v1.query.QueryOutcome
import wvlet.lang.api.v1.query.QueryTemplate
import wvlet.lang.api.v1.query.QueryUsage
import wvlet.lang.api.v1.query.ResourceUsage
import wvlet.lang.engine.dispatch.DispatchPolicy
import wvlet.lang.engine.dispatch.DispatchRequest
import wvlet.lang.engine.dispatch.EngineCandidate
import wvlet.lang.api.v1.query.ClusterQuery
import wvlet.lang.api.v1.query.ClusterStage
import wvlet.lang.api.v1.query.ClusterTask
import wvlet.lang.api.v1.query.ClusterTaskStatus
import wvlet.lang.access.AccessAudit
import wvlet.lang.access.AccessControl
import wvlet.lang.access.Principal
import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.api.v1.flow.FlowApi
import wvlet.lang.api.v1.flow.FlowApi.*
import wvlet.lang.api.v1.job.JobInfo
import wvlet.lang.api.v1.job.JobKind
import wvlet.lang.api.v1.job.JobListRequest
import wvlet.lang.api.v1.job.JobRequest
import wvlet.lang.api.v1.job.JobRetryRequest
import wvlet.lang.api.v1.job.JobSpec
import wvlet.lang.api.v1.job.JobState
import wvlet.lang.api.v1.job.TaskSpec
import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.catalog.lstore.LogWarehouse
import wvlet.lang.oltp.Bytes
import wvlet.lang.oltp.CommitLog
import wvlet.lang.oltp.LsmStore
import wvlet.lang.oltp.OltpConfig
import wvlet.lang.oltp.OltpStore
import wvlet.lang.oltp.SegmentCommitLog
import wvlet.lang.oltp.StoreLock
import wvlet.lang.oltp.TxnRecord
import wvlet.lang.server.auth.Authenticator
import wvlet.uni.http.RequestAttributes
import wvlet.uni.http.ServiceException
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.io.WriteMode
import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.StandardCopyOption
import java.time.Duration
import java.time.Instant
import java.util.concurrent.CompletableFuture
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger
import java.util.zip.ZipInputStream
import scala.util.Try
import scala.util.Using

/** Flows of which runs can only be resumed */
private class ResumeOnly(resume: () => FlowRunActionResult) extends FlowApi:
  override def resumeRun(r: FlowRunRequest, a: RequestAttributes): FlowRunActionResult = resume()
  override def listRuns(r: FlowRunListRequest, a: RequestAttributes): List[FlowRunSummary] = ???
  override def getRun(r: FlowRunRequest, a: RequestAttributes): FlowRunDetail              = ???
  override def cancelRun(r: FlowRunRequest, a: RequestAttributes): FlowRunActionResult     = ???
  override def startRun(r: FlowStartRequest, a: RequestAttributes): FlowRunActionResult    = ???
  override def getFlowGraph(r: FlowGraphRequest, a: RequestAttributes): FlowGraph          = ???

class JobStoreTest extends UniTest:
  private val base = IOPath.of("target", "job-store-test")
  FileSystem.createDirectoryIfNotExists(base)

  private def newConfig(): JobStoreConfig = JobStoreConfig(
    FileSystem.createTempDirectory("jobs", Some(base)).toString
  )

  private def withStore[A](config: JobStoreConfig = newConfig())(body: JobStore => A): A =
    val store = JobStore.open(config)
    try body(store)
    finally store.close()

  private val t0 = Instant.parse("2026-12-01T00:00:00Z")

  private def job(
      id: String,
      createdAt: Instant = t0,
      user: String = "alice",
      org: Option[String] = Some("a"),
      kind: JobKind = JobKind.QUERY
  ): JobInfo = JobInfo(
    jobId = id,
    kind = kind,
    state = JobState.QUEUED,
    queue = JobRecorder.DefaultQueue,
    target = JobRecorder.LocalTarget,
    attemptId = s"${id}-a1",
    ownerUser = user,
    ownerOrg = org,
    createdAt = createdAt
  )

  private def unzip(resource: String, dir: Path): Unit =
    Using.resource(
      ZipInputStream(getClass.getResourceAsStream(s"/wvlet/lang/server/job/${resource}"))
    ) { zip =>
      Iterator
        .continually(zip.getNextEntry)
        .takeWhile(_ != null)
        .filterNot(_.isDirectory)
        .foreach { e =>
          val file = dir.resolve(e.getName)
          Files.createDirectories(file.getParent)
          Files.copy(zip, file, StandardCopyOption.REPLACE_EXISTING)
        }
    }

  private def rows(path: String, table: String): Seq[Seq[Any]] =
    val w = new LogWarehouse(path, LogWarehouse.open(path))
    w.refresh()
    w.table(table)
      .scan(ScanSpec())
      .flatMap(b => (0 until b.size).map(i => (0 until b.numColumns).map(b.column(_).get(i))))
      .toSeq

  test("should move a job QUEUED, RUNNING, FINISHED and fence stale reports") {
    withStore() { s =>
      s.write(Seq(JobWrite.Create(job("q1")))) shouldBe Seq(true)
      // The id exists already
      s.write(Seq(JobWrite.Create(job("q1")))) shouldBe Seq(false)
      // Another attempt is rejected
      s.write(Seq(JobWrite.Start("q1", "other", t0))) shouldBe Seq(false)
      s.write(Seq(JobWrite.Start("q1", "q1-a1", t0.plusSeconds(1)))) shouldBe Seq(true)
      s.write(Seq(JobWrite.Start("q1", "q1-a1", t0.plusSeconds(1)))) shouldBe Seq(false)
      s.write(
        Seq(
          JobWrite.Finish("q1", "q1-a1", JobState.FINISHED, t0.plusSeconds(2), resultRows = Some(3))
        )
      ) shouldBe Seq(true)
      // A finished job doesn't change again
      s.write(Seq(JobWrite.Finish("q1", "q1-a1", JobState.FAILED, t0.plusSeconds(3)))) shouldBe
        Seq(false)
      val j = s.get("q1").get
      j.state shouldBe JobState.FINISHED
      j.startedAt shouldBe Some(t0.plusSeconds(1))
      j.finishedAt shouldBe Some(t0.plusSeconds(2))
      j.resultRows shouldBe Some(3L)
      s.events("q1").map(e => e.seq -> e.state) shouldBe
        Seq(0L -> JobState.QUEUED, 1L -> JobState.RUNNING, 2L -> JobState.FINISHED)
      s.active() shouldBe Nil
      s.get("missing") shouldBe None
    }
  }

  test("should list jobs newest first, page by page, with filters") {
    withStore() { s =>
      s.write((0 until 5).map(i => JobWrite.Create(job(s"q${i}", t0.plusSeconds(i)))))
      s.write(Seq(JobWrite.Start("q3", "q3-a1", t0)))
      val all = JobListRequest(limit = 2)
      val p1  = s.list(all, _ => true)
      p1.jobs.map(_.jobId) shouldBe Seq("q4", "q3")
      val p2 = s.list(all.copy(pageToken = p1.nextPageToken), _ => true)
      p2.jobs.map(_.jobId) shouldBe Seq("q2", "q1")
      val p3 = s.list(all.copy(pageToken = p2.nextPageToken), _ => true)
      p3.jobs.map(_.jobId) shouldBe Seq("q0")
      p3.nextPageToken shouldBe None

      s.list(JobListRequest(states = Seq(JobState.RUNNING)), _ => true).jobs.map(_.jobId) shouldBe
        Seq("q3")
      s.list(JobListRequest(createdAfter = Some(t0.plusSeconds(2))), _ => true)
        .jobs
        .map(_.jobId) shouldBe Seq("q4", "q3")
      s.list(JobListRequest(createdBefore = Some(t0.plusSeconds(1))), _ => true)
        .jobs
        .map(_.jobId) shouldBe Seq("q0")
      s.list(JobListRequest(), _.jobId != "q4").jobs.map(_.jobId) shouldBe
        Seq("q3", "q2", "q1", "q0")
    }
  }

  test("should give a page token for the jobs that a page didn't scan") {
    withStore() { s =>
      s.write((0 until 300).map(i => JobWrite.Create(job(s"q${i}", t0.plusSeconds(i)))))
      def pages(maxScan: Int): Seq[Seq[String]] =
        def from(token: Option[String]): LazyList[Seq[String]] =
          val page = s.list(JobListRequest(pageToken = token), _.jobId == "q0", maxScan)
          page.jobs.map(_.jobId) #::
            page.nextPageToken.map(t => from(Some(t))).getOrElse(LazyList.empty)
        from(None).take(100).toList
      // The limit falls into the first batch, into the last one, on the last job, and behind it
      pages(10).flatten shouldBe Seq("q0")
      pages(290) shouldBe Seq(Nil, Seq("q0"))
      pages(300).flatten shouldBe Seq("q0")
      pages(301) shouldBe Seq(Seq("q0"))
    }
  }

  test("should list unfinished jobs in the order and pages of the whole list") {
    withStore() { s =>
      s.write((0 until 6).map(i => JobWrite.Create(job(s"q${i}", t0.plusSeconds(i)))))
      s.write(
        Seq(
          JobWrite.Start("q3", "q3-a1", t0.plusSeconds(9)),
          JobWrite.Start("q4", "q4-a1", t0.plusSeconds(9)),
          JobWrite.Finish("q4", "q4-a1", JobState.FINISHED, t0.plusSeconds(10))
        )
      )
      val open = JobListRequest(states = Seq(JobState.QUEUED, JobState.RUNNING), limit = 3)
      def ids(r: JobListRequest) = s.list(r, _.jobId != "q1").jobs.map(_.jobId)
      val p1                     = s.list(open, _.jobId != "q1")
      p1.jobs.map(_.jobId) shouldBe Seq("q5", "q3", "q2")
      val p2 = s.list(open.copy(pageToken = p1.nextPageToken), _.jobId != "q1")
      p2.jobs.map(_.jobId) shouldBe Seq("q0")
      p2.nextPageToken shouldBe None
      ids(open.copy(states = Seq(JobState.RUNNING))) shouldBe Seq("q3")
      ids(open.copy(createdAfter = Some(t0.plusSeconds(2)))) shouldBe
        ids(JobListRequest(createdAfter = Some(t0.plusSeconds(2)))).filter(_ != "q4")
      ids(open.copy(createdBefore = Some(t0.plusSeconds(3)))) shouldBe Seq("q2", "q0")
    }
  }

  test("should show callers their own jobs only, and all to an admin") {
    withStore() { s =>
      s.write(
        Seq(
          JobWrite.Create(job("mine", user = "alice")),
          JobWrite.Create(job("bobs", user = "bob")),
          JobWrite.Create(job("admins", user = "admin", org = None).copy(ownerAdmin = true))
        )
      )
      val api = JobApiImpl(
        s,
        AccessControl.allowAll,
        queries = null,
        flows = null,
        JobAdmission(QueueLimits(), QueueConfig.default),
        MachineTasks(s, MachineConfig.none, AccessControl.allowAll, AccessAudit.none)
      )
      def as(p: Principal) = RequestAttributes.empty.updated(Authenticator.identity, p)
      val alice            = as(Principal("alice", org = Some("a")))
      // A user named like the admin isn't the admin
      val fakeAdmin = as(Principal("admin"))
      api.listJobs(JobListRequest(), alice).jobs.map(_.jobId) shouldBe Seq("mine")
      api.listJobs(JobListRequest(), fakeAdmin).jobs shouldBe Nil
      api.listJobs(JobListRequest(), as(Principal.admin)).jobs.size shouldBe 3
      api.getJob(JobRequest("mine"), alice).ownerUser shouldBe "alice"
      val e = intercept[ServiceException](api.getJob(JobRequest("bobs"), alice))
      e.getMessage shouldContain "not found"
    }
  }

  test("should answer a repeated retry of a flow run whose first one ended in a fatal error") {
    withStore() { s =>
      val run = job("run", kind = JobKind.FLOW_RUN)
      s.write(
        Seq(
          JobWrite.Create(run.copy(spec = run.spec.copy(flowRunId = Some("r1")))),
          JobWrite.Finish("run", "run-a1", JobState.FAILED, t0)
        )
      )
      val resumes = AtomicInteger()
      val flows   = ResumeOnly { () =>
        if resumes.incrementAndGet() == 1 then
          throw StackOverflowError("for this test")
        FlowRunActionResult("r1", accepted = true, "resumed", jobId = Some("again"))
      }
      val api = JobApiImpl(
        s,
        AccessControl.allowAll,
        queries = null,
        flows,
        JobAdmission(QueueLimits(), QueueConfig.default),
        MachineTasks(s, MachineConfig.none, AccessControl.allowAll, AccessAudit.none)
      )
      val request    = JobRetryRequest("run")
      val attributes = RequestAttributes.empty.updated(Authenticator.identity, Principal.admin)
      // On a thread of its own, since a retry that never answers must fail the test
      def retry(): Either[Throwable, String] =
        val answer = CompletableFuture[Either[Throwable, String]]()
        val t      = Thread(() =>
          answer.complete(
            try
              Right(api.retryJob(request, attributes).jobId)
            catch
              case e: Throwable =>
                Left(e)
          ): Unit
        )
        t.setDaemon(true)
        t.start()
        answer.get(30, TimeUnit.SECONDS)
      retry().isLeft shouldBe true
      retry() shouldBe Right("again")
    }
  }

  test("should fail the queries a stopped server left queued or running") {
    val config = newConfig()
    withStore(config) { s =>
      s.write(
        Seq(
          JobWrite.Create(job("queued")),
          JobWrite.Create(job("running", kind = JobKind.STATEMENT)),
          JobWrite.Create(job("done")),
          JobWrite.Start("running", "running-a1", t0),
          JobWrite.Finish("done", "done-a1", JobState.CANCELED, t0)
        )
      )
    }
    withStore(config) { s =>
      s.movedAside shouldBe None
      s.recover(t0.plusSeconds(10)) shouldBe 2
      Seq("queued", "running").foreach { id =>
        val j = s.get(id).get
        j.state shouldBe JobState.FAILED
        j.statusCode shouldBe Some(StatusCode.SERVER_RESTARTED.name)
      }
      s.get("done").get.state shouldBe JobState.CANCELED
      s.recover(t0.plusSeconds(20)) shouldBe 0
    }
  }

  test("should go on with a kept query over a restart, and refuse reports of its old attempt") {
    val config = newConfig()
    withStore(config) { s =>
      s.write(Seq("kept", "other").map(id => JobWrite.Create(job(id))))
      s.write(Seq("kept", "other").map(id => JobWrite.Start(id, s"${id}-a1", t0)))
    }
    withStore(config) { s =>
      s.recover(t0.plusSeconds(10), keep = _.jobId == "kept") shouldBe 1
      s.get("other").get.state shouldBe JobState.FAILED
      s.write(
        Seq(
          JobWrite.Resume("kept", "kept-a1", "a2", t0.plusSeconds(11)),
          JobWrite.Finish("kept", "kept-a1", JobState.FAILED, t0.plusSeconds(12)),
          JobWrite.Resume("other", "other-a1", "a2", t0.plusSeconds(12))
        )
      ) shouldBe Seq(true, false, false)
      val j = s.get("kept").get
      (j.state, j.attemptId, j.startedAt) shouldBe (JobState.RUNNING, "a2", Some(t0))
      s.write(Seq(JobWrite.Finish("kept", "a2", JobState.FINISHED, t0.plusSeconds(13)))) shouldBe
        Seq(true)
    }
  }

  test("should keep waiting flow runs over a restart, and mark the ones that ran as lost") {
    val config = newConfig()
    withStore(config) { s =>
      s.write(
        Seq(
          JobWrite.Create(job("waiting", kind = JobKind.FLOW_RUN)),
          JobWrite.Create(job("running", kind = JobKind.FLOW_RUN)),
          JobWrite.Start("running", "running-a1", t0)
        )
      )
    }
    withStore(config) { s =>
      s.recover(t0.plusSeconds(10)) shouldBe 1
      s.get("running").get.state shouldBe JobState.LOST
      s.active().map(_.jobId) shouldBe Seq("waiting")
      s.write(
        Seq(
          JobWrite.Requeue("waiting", "waiting-a1", "a2", "batch", "cluster"),
          JobWrite.Start("waiting", "waiting-a1", t0)
        )
      ) shouldBe Seq(true, false)
      val j = s.get("waiting").get
      (j.state, j.attemptId, j.queue, j.target) shouldBe (JobState.QUEUED, "a2", "batch", "cluster")
      s.write(
        Seq(
          JobWrite.Start("waiting", "a2", t0),
          JobWrite.Requeue("waiting", "a2", "a3", "default", "local")
        )
      ) shouldBe Seq(true, false)
    }
  }

  test("should go on with a store of format version 2, history and mirror included") {
    val config = newConfig()
    // Written by the last build of version 2: job `done` FAILED, and job `running`
    unzip("job-store-v2.zip", Path.of(config.dir))
    val keep = config.withRetention(Duration.ofDays(36500))
    withStore(keep) { s =>
      s.movedAside shouldBe None
      val done = s.get("done").get
      done.state shouldBe JobState.FAILED
      done.spec.language shouldBe Some("wvlet")
      // Statements that could be retried before still can, as they ran
      done.spec.debugRun shouldBe true
      s.events("done").size shouldBe 3
      s.recover(t0.plusSeconds(10)) shouldBe 1
      s.write(Seq(JobWrite.Create(job("new", t0.plusSeconds(20))))) shouldBe Seq(true)
      s.list(JobListRequest(), _ => true).jobs.map(_.jobId).toSet shouldBe
        Set("new", "done", "running")
      s.cut().isDefined shouldBe true
    }
    FileSystem.readString(IOPath.parse(config.dir) / "format.json") shouldContain
      s"${JobStore.FormatVersion}"
    withStore(keep)(_.movedAside shouldBe None)
  }

  test("should go on with a store of format version 3, and mirror tasks beside its history") {
    val config = newConfig()
    unzip("job-store-v3.zip", Path.of(config.dir))
    val keep   = config.withRetention(Duration.ofDays(36500))
    val mirror =
      withStore(keep) { s =>
        s.movedAside shouldBe None
        s.list(JobListRequest(), _ => true).jobs.map(j => j.jobId -> j.state).toMap shouldBe
          Map("done" -> JobState.FAILED, "running" -> JobState.RUNNING, "waits" -> JobState.QUEUED)
        s.queueLimits.size shouldBe 1
        s.recover(t0) shouldBe 1
        s.get("waits").map(_.state) shouldBe Some(JobState.QUEUED)
        val task = TaskSpec("make test").withCpus(4).withExclusive(true)
        s.write(
          Seq(
            JobWrite.Create(
              job("task", kind = JobKind.TASK).copy(spec = JobSpec(task = Some(task)))
            ),
            JobWrite.Start("task", "task-a1", t0, Some("big")),
            JobWrite.RequestCancel("task", "other", t0),
            JobWrite.RequestCancel("task", "task-a1", t0.plusSeconds(1)),
            JobWrite.RequestCancel("task", "task-a1", t0.plusSeconds(2)),
            JobWrite.Finish(
              "task",
              "task-a1",
              JobState.FAILED,
              t0.plusSeconds(3),
              exitCode = Some(2)
            )
          )
        ) shouldBe Seq(true, true, false, true, false, true)
        s.get("task").flatMap(_.cancelRequestedAt) shouldBe Some(t0.plusSeconds(1))
        s.cut().isDefined shouldBe true
        s.mirrorPath
      }
    FileSystem.readString(IOPath.parse(config.dir) / "format.json") shouldContain
      s"${JobStore.FormatVersion}"
    rows(mirror, "jobs").map(_.head.toString).toSet shouldBe Set("done", "running", "waits", "task")
    rows(mirror, "job_tasks") shouldBe
      Seq(Seq("task", "big", "make test", null, 4L, 1L << 30, 3600L, true, 2L))
    withStore(keep)(_.movedAside shouldBe None)
  }

  test("should go on with a store of format version 4, and mirror labels beside its tasks") {
    val config = newConfig()
    // Written by the last build of version 4
    unzip("job-store-v4.zip", Path.of(config.dir))
    val keep   = config.withRetention(Duration.ofDays(36500))
    val labels = Map("pr" -> "12", "branch" -> "fix/a b=c")
    val named  = TaskSpec("make test").withName("All tests").withLabels(labels)
    val before = Map(
      "done"       -> JobState.FAILED,
      "waits"      -> JobState.QUEUED,
      "task-done"  -> JobState.FAILED,
      "task-runs"  -> JobState.RUNNING,
      "task-waits" -> JobState.QUEUED
    )
    val mirror =
      withStore(keep) { s =>
        s.movedAside shouldBe None
        s.list(JobListRequest(), _ => true).jobs.map(j => j.jobId -> j.state).toMap shouldBe before
        s.get("task-waits").flatMap(_.spec.task) shouldBe
          Some(TaskSpec("make bench", folder = Some("~/x"), cpus = 2))
        s.get("task-runs").flatMap(_.spec.task).map(_.shownCommand) shouldBe Some("make a b")
        s.recover(t0) shouldBe 0
        s.write(
          Seq(
            JobWrite.Start("task-waits", "task-waits-a1", t0.plusSeconds(9), Some("m1")),
            JobWrite.Create(
              job("named", t0.plusSeconds(20), kind = JobKind.TASK).copy(spec =
                JobSpec(task = Some(named))
              )
            )
          )
        ) shouldBe Seq(true, true)
        s.cut().isDefined shouldBe true
        s.mirrorPath
      }
    FileSystem.readString(IOPath.parse(config.dir) / "format.json") shouldContain
      s"${JobStore.FormatVersion}"
    rows(mirror, "jobs").map(_.head.toString).toSet shouldBe before.keySet + "named"
    rows(mirror, "job_tasks").size shouldBe 4
    rows(mirror, "job_labels").toSet shouldBe
      Set(
        Seq("named/name", "named", "name", "All tests"),
        Seq("named/pr", "named", "pr", "12"),
        Seq("named/branch", "named", "branch", "fix/a b=c")
      )
    withStore(keep) { s =>
      s.movedAside shouldBe None
      s.get("named").flatMap(_.spec.task) shouldBe Some(named)
      def ids(labels: (String, String)*) = s
        .list(JobListRequest(labels = labels.toMap), _ => true)
        .jobs
        .map(_.jobId)
      ids("pr" -> "12") shouldBe Seq("named")
      ids("pr" -> "12", "branch" -> "main") shouldBe Nil
      ids("name" -> "All tests") shouldBe Nil
      // Labels go with their job
      s.write(Seq(JobWrite.Finish("named", "named-a1", JobState.CANCELED, t0.plusSeconds(30))))
      s.sweep(t0.plus(Duration.ofDays(36501)))
      s.cut()
    }
    rows(mirror, "job_labels") shouldBe Nil
  }

  test("should keep changed queue limits over a restart until the queue's configuration changes") {
    val config = newConfig()
    val batch  = QueuePath.parse("batch")
    // Opens a server's store with a queues file that allows `fileLimit` jobs in batch
    def withLimits(fileLimit: Int)(body: (QueueLimitStore, JobAdmission) => Unit): Unit =
      withStore(config) { s =>
        val admission = JobAdmission(
          QueueLimits(Some(8)),
          QueueConfig.parse(s"{\"queues\": {\"batch\": {\"maxRunning\": ${fileLimit}}}}")
        )
        val limits = QueueLimitStore(s, admission)
        limits.load()
        body(limits, admission)
      }

    withLimits(2) { (limits, admission) =>
      limits.set(batch, QueueOverride(maxRunning = Some(5)), reset = false)
      limits.set(batch, QueueOverride(weight = Some(3)), reset = false)
      limits.set(QueuePath.root, QueueOverride(maxRunning = Some(9)), reset = false)
      admission.limitsOf(batch) shouldBe QueueLimits(Some(5), weight = 3)
    }
    withLimits(2) { (limits, admission) =>
      admission.limitsOf(batch) shouldBe QueueLimits(Some(5), weight = 3)
      admission.limitsOf(QueuePath.root).maxRunning shouldBe Some(9)
    }
    // The edited file wins, and still does when it is changed back
    withLimits(4)((limits, admission) => admission.limitsOf(batch) shouldBe QueueLimits(Some(4)))
    withLimits(2) { (limits, admission) =>
      admission.limitsOf(batch) shouldBe QueueLimits(Some(2))
      admission.limitsOf(QueuePath.root).maxRunning shouldBe Some(9)
      limits.set(QueuePath.root, QueueOverride(), reset = true)
      admission.limitsOf(QueuePath.root).maxRunning shouldBe Some(8)
    }
  }

  private def clusterQuery(id: String, stages: Int): ClusterQuery = ClusterQuery(
    id,
    attempt = 1,
    running = false,
    runMillis = 1200,
    stages = (0 until stages).map(i =>
      ClusterStage(
        i,
        s"stage ${i}",
        inputs = (0 until i),
        ClusterTaskStatus.FINISHED,
        tasks = 4,
        queuedTasks = 0,
        runningTasks = 0,
        finishedTasks = 4,
        retries = i,
        outputRows = 10,
        outputBytes = 100,
        medianTaskMillis = 5,
        maxTaskMillis = 500,
        medianInputBytes = 1,
        maxInputBytes = 2,
        notableTasks = Seq(ClusterTask(3, ClusterTaskStatus.FINISHED, 2, Some("w1"), 500))
      )
    )
  )

  test("should keep a finished job's cluster stages across restarts, and only for its owner") {
    val config = newConfig()
    // More stages than one digit, so that key order must be numeric
    val ran = Seq(clusterQuery("c1", 12), clusterQuery("c2", 1))
    withStore(config) { s =>
      s.write(
        Seq(
          JobWrite.Create(job("q1")),
          JobWrite.Finish("q1", "stale", JobState.FAILED, t0, clusterQueries = ran.take(1)),
          JobWrite.Create(job("q10"))
        )
      )
      s.clusterQueries("q1") shouldBe Nil
      s.write(Seq(JobWrite.Finish("q1", "q1-a1", JobState.FINISHED, t0, clusterQueries = ran)))
    }
    withStore(config) { s =>
      s.clusterQueries("q1") shouldBe ran
      s.clusterQueries("q10") shouldBe Nil
      val api = JobApiImpl(
        s,
        AccessControl.allowAll,
        queries = null,
        flows = null,
        JobAdmission(QueueLimits(), QueueConfig.default),
        MachineTasks(s, MachineConfig.none, AccessControl.allowAll, AccessAudit.none)
      )
      def as(user: String) = RequestAttributes
        .empty
        .updated(Authenticator.identity, Principal(user, org = Some("a")))
      api.getJobStages(JobRequest("q1"), as("alice")).clusterQueries shouldBe ran
      intercept[ServiceException](api.getJobStages(JobRequest("q1"), as("bob")))
        .getMessage shouldContain "Job not found"
    }
    withStore(config.withRetention(Duration.ofDays(1))) { s =>
      s.sweep(t0.plus(Duration.ofDays(3)))
      s.clusterQueries("q1") shouldBe Nil
    }
  }

  test("should free the disk space of deleted jobs in the mirror") {
    val config                      = newConfig().withRetention(Duration.ofDays(1))
    def bytesIn(path: String): Long =
      Using.resource(Files.walk(Path.of(path)))(
        _.filter(Files.isRegularFile(_)).mapToLong(Files.size(_)).sum()
      )
    withStore(config) { s =>
      val old = t0.minus(Duration.ofDays(3))
      val sql = scala.util.Random(1).alphanumeric.take(4000).mkString
      for cut <- 0 until 20 do
        s.write(
          (0 until 50).flatMap { i =>
            val id = s"old-${cut}-${i}"
            val j  = job(id, old)
            Seq(
              JobWrite.Create(j.copy(spec = j.spec.copy(statement = Some(s"${id} ${sql}")))),
              JobWrite.Finish(id, s"${id}-a1", JobState.FINISHED, old)
            )
          }
        )
        s.cut()
      s.write(Seq(JobWrite.Create(job("new", t0))))
      s.cut()
      val before = bytesIn(s.mirrorPath)
      s.sweep(t0) shouldBe 1000
      s.cut()
      s.awaitMirror()
      s.expireMirror()
      // Readers may still use the versions of the last days
      val kept = bytesIn(s.mirrorPath)
      s.expireMirror(System.currentTimeMillis() + Duration.ofDays(9).toMillis)
      val after = bytesIn(s.mirrorPath)
      info(s"mirror: ${before} bytes, ${kept} after the sweep, ${after} after the expiry")
      (kept >= before) shouldBe true
      (after < before / 4) shouldBe true
    }
    withStore(config)(s => s.get("new").isDefined shouldBe true)
  }

  test("should delete finished jobs past the retention, with their events") {
    withStore(newConfig().withRetention(Duration.ofDays(1))) { s =>
      val old = t0.minus(Duration.ofDays(3))
      s.write(
        Seq(
          JobWrite.Create(job("old", old)),
          JobWrite.Finish("old", "old-a1", JobState.FINISHED, old),
          JobWrite.Create(job("old-running", old)),
          JobWrite.Create(job("new", t0))
        )
      )
      s.sweep(t0) shouldBe 1
      s.get("old") shouldBe None
      s.events("old") shouldBe Nil
      s.get("old-running").map(_.state) shouldBe Some(JobState.QUEUED)
      s.get("new").isDefined shouldBe true
      s.sweep(t0) shouldBe 0
    }
  }

  test("should mirror jobs and their events into the wvlet_server database") {
    withStore() { s =>
      s.write(
        Seq(
          JobWrite.Create(job("q1")),
          JobWrite.Start("q1", "q1-a1", t0),
          JobWrite.Finish(
            "q1",
            "q1-a1",
            JobState.FAILED,
            t0,
            Some("X"),
            Some("boom"),
            None,
            Seq(clusterQuery("c1", 2))
          ),
          JobWrite.Create(job("q2", kind = JobKind.STATEMENT))
        )
      )
      s.cut() shouldBe Some(s.version)
      def rows(table: String): Seq[IndexedSeq[Any]] = mirrorRows(s.mirrorPath, table)
      val jobs = rows("jobs").map(r => (r(0), r(1), r(2), r(21))).sortBy(_._1.toString)
      jobs shouldBe Seq(("q1", "query", "FAILED", "boom"), ("q2", "statement", "QUEUED", null))
      rows("job_events").map(r => r(0).toString).sorted shouldBe Seq("q1/0", "q1/1", "q1/2", "q2/0")
      rows("job_stages").map(r => (r(0), r(7), r(8), r(12), r(16))).sortBy(_._1.toString) shouldBe
        Seq(("q1/0/0", "stage 0", "", 0L, 500L), ("q1/0/1", "stage 1", "0", 1L, 500L))
    }
  }

  /** The rows of `table` in the mirror database at `path` */
  private def mirrorRows(path: String, table: String): Seq[IndexedSeq[Any]] =
    val w = new LogWarehouse(path, LogWarehouse.open(path))
    w.refresh()
    w.table(table)
      .scan(ScanSpec())
      .flatMap(b => (0 until b.size).map(i => (0 until b.numColumns).map(b.column(_).get(i))))
      .toSeq

  // Job id, state, and attempt of every mirrored job
  private def mirroredJobs(path: String): Seq[(Any, Any, Any)] = mirrorRows(path, "jobs")
    .map(r => (r(0), r(2), r(5)))
    .sortBy(_._1.toString)

  // Job id, state, and attempt of every stored job
  private def storedJobs(s: JobStore): Seq[(Any, Any, Any)] = s
    .list(JobListRequest(), _ => true)
    .jobs
    .map(j => (j.jobId, j.state.toString, j.attemptId))
    .sortBy(_._1)

  /** A copy of an open store's folder: what a killed server leaves, without its last mirror cut */
  private def crashImage(config: JobStoreConfig): JobStoreConfig =
    val image = newConfig()
    val from  = Path.of(config.dir)
    Using.resource(Files.walk(from)) { files =>
      files
        .filter(f => Files.isRegularFile(f) && f.getFileName.toString != "LOCK")
        .forEach { f =>
          val to = Path.of(image.dir).resolve(from.relativize(f))
          Files.createDirectories(to.getParent)
          Files.copy(f, to)
        }
    }
    image

  test("should keep every accepted state and attempt over a crash, and catch the mirror up") {
    val config = newConfig()
    val image  =
      withStore(config) { s =>
        s.write(
          Seq(
            JobWrite.Create(job("done")),
            JobWrite.Create(job("running")),
            JobWrite.Create(job("waiting", kind = JobKind.FLOW_RUN)),
            JobWrite.Start("running", "running-a1", t0)
          )
        )
        s.cut() shouldBe Some(s.version)
        // Accepted after the last cut
        s.write(
          Seq(
            JobWrite.Start("done", "done-a1", t0),
            JobWrite.Finish("done", "done-a1", JobState.FINISHED, t0, resultRows = Some(7)),
            JobWrite.Requeue("waiting", "waiting-a1", "waiting-a2", "batch", "local")
          )
        ) shouldBe Seq(true, true, true)
        crashImage(config)
      }
    mirroredJobs(s"${image.dir}/${JobStore.MirrorDatabase}") shouldBe
      Seq(
        ("done", "QUEUED", "done-a1"),
        ("running", "RUNNING", "running-a1"),
        ("waiting", "QUEUED", "waiting-a1")
      )
    withStore(image) { s =>
      s.movedAside shouldBe None
      s.get("done").map(j => (j.state, j.resultRows)) shouldBe Some((JobState.FINISHED, Some(7L)))
      s.recover(t0.plusSeconds(10)) shouldBe 1
      // Reports of the killed server's attempts change nothing
      s.write(
        Seq(
          JobWrite.Finish("done", "done-a1", JobState.FAILED, t0),
          JobWrite.Finish("running", "running-a1", JobState.FINISHED, t0),
          JobWrite.Start("waiting", "waiting-a1", t0)
        )
      ) shouldBe Seq(false, false, false)
      s.cut() shouldBe Some(s.version)
      storedJobs(s) shouldBe
        Seq(
          ("done", "FINISHED", "done-a1"),
          ("running", "FAILED", "running-a1"),
          ("waiting", "QUEUED", "waiting-a2")
        )
      mirroredJobs(s.mirrorPath) shouldBe storedJobs(s)
      mirrorRows(s.mirrorPath, "job_events").map(_(0).toString).sorted shouldBe
        Seq("done", "running", "waiting")
          .flatMap(id => s.events(id).map(e => s"${id}/${e.seq}"))
          .sorted
    }
  }

  test("should not mirror a new store into the mirror of a store that is gone") {
    val config = newConfig()
    withStore(config) { s =>
      s.write(Seq(JobWrite.Create(job("old"))))
      s.write(Seq(JobWrite.Start("old", "old-a1", t0)))
      s.write(Seq(JobWrite.Finish("old", "old-a1", JobState.FINISHED, t0)))
    }
    // As when the server is killed while it moves an unreadable store aside
    val dir = IOPath.parse(config.dir)
    FileSystem.move(dir / "store", dir / "gone")
    withStore(config) { s =>
      s.write(Seq(JobWrite.Create(job("new"))))
      s.cut() shouldBe Some(s.version)
      mirroredJobs(s.mirrorPath) shouldBe storedJobs(s)
      FileSystem.exists(IOPath.parse(s.movedAside.get) / JobStore.MirrorDatabase) shouldBe true
    }
    withStore(config)(_.movedAside shouldBe None)
  }

  test("should go on with a store of format version 5, and its mirror, which get marks") {
    val config = newConfig()
    // Written by the last build of version 5, with one job that isn't mirrored yet
    unzip("job-store-v5.zip", Path.of(config.dir))
    val keep   = config.withRetention(Duration.ofDays(36500))
    val folder = IOPath.parse(config.dir)
    val before =
      rows(s"${config.dir}/${JobStore.MirrorDatabase}", "jobs").map(_.head.toString).toSet
    before shouldContain "named"
    withStore(keep) { s =>
      s.movedAside shouldBe None
      s.write(Seq(JobWrite.Create(job("new", t0.plusSeconds(40))))) shouldBe Seq(true)
      s.cut() shouldBe Some(s.version)
      mirroredJobs(s.mirrorPath) shouldBe storedJobs(s)
      storedJobs(s).map(_._1.toString).toSet shouldBe before ++ Set("late", "new")
    }
    // The mirror went on instead of a new one
    FileSystem.list(folder).map(_.fileName).filter(_.startsWith("unreadable")) shouldBe Nil
    FileSystem.readString(folder / "format.json") shouldContain s"${JobStore.FormatVersion}"
    withStore(keep)(_.movedAside shouldBe None)
  }

  test("should go on with a store of format version 6, which knows no launches") {
    val config = newConfig()
    // Written by the last build of version 6. A querier of a pool runs a task there
    unzip("job-store-v6.zip", Path.of(config.dir))
    val keep = config.withRetention(Duration.ofDays(36500))
    withStore(keep) { s =>
      s.movedAside shouldBe None
      s.get("pool-runs").map(_.state) shouldBe Some(JobState.RUNNING)
      s.launchOf("pool-runs", "pool-runs-a1") shouldBe None
      s.write(Seq(JobWrite.Launched("pool-runs", "pool-runs-a1", "c"))) shouldBe Seq(false)
      s.write(Seq(JobWrite.Create(job("new", t0.plusSeconds(90))))) shouldBe Seq(true)
      s.cut() shouldBe Some(s.version)
      mirroredJobs(s.mirrorPath) shouldBe storedJobs(s)
    }
    FileSystem.readString(IOPath.parse(config.dir) / "format.json") shouldContain
      s"${JobStore.FormatVersion}"
  }

  test("should go on with a store of format version 7, which knows no runs of templates") {
    val config = newConfig()
    // Written by the last build of version 7
    unzip("job-store-v7.zip", Path.of(config.dir))
    val keep   = config.withRetention(Duration.ofDays(36500))
    val mirror =
      withStore(keep) { s =>
        s.movedAside shouldBe None
        s.get("pool-runs").map(_.state) shouldBe Some(JobState.RUNNING)
        s.launchOf("pool-v7", "pool-v7-a1").map(_.pool) shouldBe Some("pool")
        s.runsOf(template) shouldBe Nil
        run(s, "new", QueryEngine.Local)
        s.cut() shouldBe Some(s.version)
        mirroredJobs(s.mirrorPath) shouldBe storedJobs(s)
        s.mirrorPath
      }
    rows(mirror, "query_runs").map(_(1)) shouldBe Seq("new")
    FileSystem.readString(IOPath.parse(config.dir) / "format.json") shouldContain
      s"${JobStore.FormatVersion}"
    withStore(keep)(_.runsOf(template).map(_.jobId) shouldBe Seq("new"))
  }

  test("should go on with a store of format version 8, which knows no usage of each query") {
    val config = newConfig()
    // Written by the last build of version 8
    unzip("job-store-v8.zip", Path.of(config.dir))
    val keep   = config.withRetention(Duration.ofDays(36500))
    val mirror =
      withStore(keep) { s =>
        s.movedAside shouldBe None
        s.get("query-v8").map(_.state) shouldBe Some(JobState.FINISHED)
        s.runsOf(QueryTemplate(1, "v8")).map(_.jobId) shouldBe Seq("query-v8")
        usages(s) shouldBe Nil
        run(s, "new", QueryEngine.Local)
        s.cut() shouldBe Some(s.version)
        mirroredJobs(s.mirrorPath) shouldBe storedJobs(s)
        s.mirrorPath
      }
    rows(mirror, "query_usage").map(_.head) shouldBe Seq("new")
    rows(mirror, "query_runs").map(_(1)).toSet shouldBe Set("query-v8", "new")
    FileSystem.readString(IOPath.parse(config.dir) / "format.json") shouldContain "9"
    FileSystem
      .list(IOPath.parse(config.dir))
      .map(_.fileName)
      .filter(_.startsWith("unreadable")) shouldBe Nil
    withStore(keep)(usages(_).map(_.jobId) shouldBe Seq("new"))
  }

  private def usages(
      s: JobStore,
      from: Instant = Instant.EPOCH,
      until: Instant = t0.plus(Duration.ofDays(3650))
  ): Seq[JobUsage] =
    val found = Seq.newBuilder[JobUsage]
    s.foreachUsage(from, until)(found += _)
    found.result()

  test("should record once what each query used, over all of its runs, with its user and org") {
    val config = newConfig()
    withStore(config) { s =>
      // The first run knows its CPU time, but no engine told the input
      runTwice(s, "moved", t0)
      s.write(
        Seq(
          JobWrite.Create(job("canceled", t0, user = "bob", org = None)),
          JobWrite.Finish(
            "canceled",
            "canceled-a1",
            JobState.CANCELED,
            t0.plusSeconds(9),
            usage = Some(QueryUsage(Nil, QueryOutcome.CANCELED, Some(9)))
          ),
          // A late report of the same job, and one of another attempt
          JobWrite.Finish(
            "moved",
            "moved-a1",
            JobState.FINISHED,
            t0.plusSeconds(5),
            usage = Some(usage(QueryEngine.Local))
          ),
          JobWrite.Create(job("runs")),
          JobWrite.Finish(
            "runs",
            "other",
            JobState.FINISHED,
            t0.plusSeconds(5),
            usage = Some(usage(QueryEngine.Local))
          )
        )
      ) shouldBe Seq(true, true, false, true, false)
      s.cut()
      rows(s.mirrorPath, "query_usage").sortBy(_.head.toString) shouldBe
        Seq(
          Seq("canceled", (t0.getEpochSecond + 9) * 1000000, "bob", null, "", "CANCELED") ++
            Seq(9L, null, null, null, null, null, null, null),
          Seq("moved", (t0.getEpochSecond + 1) * 1000000, "alice", "a", "cluster,local") ++
            Seq("FINISHED", 5L, 2000L, 140L, 1L << 30, null, null, null, null)
        )
    }
    // Also after a restart
    withStore(config)(usages(_).map(_.jobId) shouldBe Seq("moved", "canceled"))
  }

  test("should find the usage of a time range, and delete it with its jobs") {
    withStore(newConfig().withRetention(Duration.ofDays(1))) { s =>
      // More than one page of a scan
      val n = 1200
      s.write(
        (0 until n).flatMap { i =>
          Seq(
            JobWrite.Create(job(s"q${i}", t0)),
            JobWrite.Finish(
              s"q${i}",
              s"q${i}-a1",
              JobState.FINISHED,
              t0.plusMillis(i),
              usage = Some(usage(QueryEngine.Local).copy(template = None))
            )
          )
        }
      )
      run(s, "new", QueryEngine.Local, t0.plus(Duration.ofDays(2)))
      val found = usages(s, t0, t0.plusMillis(n))
      found.map(_.jobId) shouldBe (0 until n).map(i => s"q${i}")
      usages(s, t0.plusMillis(1), t0.plusMillis(3)).map(_.jobId) shouldBe Seq("q1", "q2")
      s.cut()
      s.sweep(t0.plus(Duration.ofDays(2))) shouldBe n
      usages(s).map(_.jobId) shouldBe Seq("new")
      s.cut()
      rows(s.mirrorPath, "query_usage").map(_.head) shouldBe Seq("new")
    }
  }

  private val template = QueryTemplate(1, "abc")

  private def usage(engine: QueryEngine, outcome: QueryOutcome = QueryOutcome.FINISHED) =
    QueryUsage(
      Seq(engine),
      outcome,
      Some(5),
      Some(1000),
      ResourceUsage(cpuNanos = Some(70), peakMemoryBytes = Some(1L << 30)),
      template = Some(template),
      features = Some(PlanFeatures(scans = 2, joins = 1).withInputBytes(1000))
    )

  /** Runs the query of `template` as job `id` */
  private def run(
      s: JobStore,
      id: String,
      engine: QueryEngine,
      createdAt: Instant = t0,
      outcome: QueryOutcome = QueryOutcome.FINISHED
  ): Unit =
    val state =
      if outcome == QueryOutcome.FINISHED then
        JobState.FINISHED
      else
        JobState.FAILED
    s.write(
      Seq(
        JobWrite.Create(job(id, createdAt)),
        JobWrite.Start(id, s"${id}-a1", createdAt),
        JobWrite.Finish(
          id,
          s"${id}-a1",
          state,
          createdAt.plusSeconds(1),
          usage = Some(usage(engine, outcome))
        )
      )
    ) shouldBe Seq(true, true, true)

  test("should keep what the runs of a query used over a restart, without its text") {
    val config = newConfig()
    val runs   =
      withStore(config) { s =>
        run(s, "q1", QueryEngine.Local, outcome = QueryOutcome.OUT_OF_MEMORY)
        run(s, "q2", QueryEngine.Cluster, t0.plusSeconds(60))
        // A late report of the same job doesn't count
        s.write(
          Seq(
            JobWrite.Finish(
              "q2",
              "q2-a1",
              JobState.FINISHED,
              t0,
              usage = Some(usage(QueryEngine.Local))
            )
          )
        ) shouldBe Seq(false)
        s.runsOf(template)
      }
    runs.map(r => (r.jobId, r.number, r.outcome)) shouldBe
      Seq(("q2", 2L, QueryOutcome.FINISHED), ("q1", 1L, QueryOutcome.OUT_OF_MEMORY))
    withStore(config) { s =>
      s.runsOf(template) shouldBe runs
      s.runsOf(QueryTemplate(1, "ab")) shouldBe Nil
      s.runsOf(QueryTemplate(2, "abc")) shouldBe Nil
      // It is the history that the policy chooses from
      DispatchPolicy()
        .choose(
          DispatchRequest(
            QueryEngine.Local,
            Seq(EngineCandidate(QueryEngine.Local), EngineCandidate(QueryEngine.Cluster)),
            runs.head.features,
            runs.flatMap(_.toPastRun),
            Nil,
            t0.plusSeconds(120).toEpochMilli
          )
        )
        .engine shouldBe QueryEngine.Cluster
    }
  }

  test("should keep the latest runs of a query on each engine, and read them quickly") {
    withStore() { s =>
      run(s, "slow", QueryEngine.Cluster)
      (1 to 60).foreach(i => run(s, s"q${i}", QueryEngine.Local, t0.plusSeconds(i)))
      val runs = s.runsOf(template)
      runs.map(_.number) shouldBe (61L to 52L by -1) :+ 1L
      runs.last.engines shouldBe Seq(QueryEngine.Cluster)
      val micros = (1 to 2000).map { _ =>
        val start = System.nanoTime()
        s.runsOf(template)
        (System.nanoTime() - start) / 1000
      }
      debug(s"history of a template: ${micros.sorted.apply(1000)} µs")
      micros.min < 1000 shouldBe true
    }
  }

  /** Runs the query as job `id`, which ran out of memory on the cluster first */
  private def runTwice(s: JobStore, id: String, createdAt: Instant): Unit =
    s.write(
      Seq(
        JobWrite.Create(job(id, createdAt)),
        JobWrite.Start(id, s"${id}-a1", createdAt),
        JobWrite.Finish(
          id,
          s"${id}-a1",
          JobState.FINISHED,
          createdAt.plusSeconds(1),
          usage = Some(usage(QueryEngine.Local)),
          earlierUsage = Seq(usage(QueryEngine.Cluster, QueryOutcome.OUT_OF_MEMORY))
        )
      )
    ) shouldBe Seq(true, true, true)

  test("should keep both runs of a job whose query ran out of memory on its first engine") {
    withStore(newConfig().withRetention(Duration.ofDays(1))) { s =>
      runTwice(s, "moved", t0)
      s.runsOf(template).map(r => (r.jobId, r.number, r.engines.head, r.outcome)) shouldBe
        Seq(
          ("moved", 2L, QueryEngine.Local, QueryOutcome.FINISHED),
          ("moved", 1L, QueryEngine.Cluster, QueryOutcome.OUT_OF_MEMORY)
        )
      s.runOfJob("moved").map(_.outcome) shouldBe Some(QueryOutcome.FINISHED)
      // Its last run is one too many, and its first one stays
      (1 to JobStore.RunsPerEngine).foreach(i =>
        run(s, s"q${i}", QueryEngine.Local, t0.plus(Duration.ofDays(2)).plusSeconds(i))
      )
      s.runsOf(template).count(_.jobId == "moved") shouldBe 1
      s.runOfJob("moved").map(_.outcome) shouldBe Some(QueryOutcome.OUT_OF_MEMORY)
      runTwice(s, "again", t0.plusSeconds(1))
      s.sweep(t0.plus(Duration.ofDays(2))) shouldBe 2
      s.runsOf(template).map(_.jobId).toSet.intersect(Set("moved", "again")) shouldBe Set.empty
    }
  }

  test("should delete the runs of a query with their jobs, also from the mirror") {
    withStore(newConfig().withRetention(Duration.ofDays(1))) { s =>
      run(s, "old", QueryEngine.Local)
      run(s, "new", QueryEngine.Local, t0.plus(Duration.ofDays(2)))
      s.cut()
      val shown = rows(s.mirrorPath, "query_runs").sortBy(_(3).toString)
      shown.map(r => (r(0), r(1), r(3), r(4), r(5))) shouldBe
        Seq(
          ("1/abc/1", "old", 1L, "local", "FINISHED"),
          ("1/abc/2", "new", 2L, "local", "FINISHED")
        )
      // Not reported, so not 0
      shown.head(11) shouldBe null
      s.sweep(t0.plus(Duration.ofDays(2))) shouldBe 1
      s.runsOf(template).map(_.jobId) shouldBe Seq("new")
      s.cut()
      rows(s.mirrorPath, "query_runs").map(_(1)) shouldBe Seq("new")
    }
  }

  test("should tell apart the runs of users who may not see each other's queries") {
    def scope(p: Principal) = JobStore.templateScope(p, None)
    val users               = Seq(
      Principal("alice"),
      Principal("alice", isAdmin = true),
      Principal("alice").withOrg("a"),
      Principal("a/alice"),
      Principal("b/alice").withOrg("a"),
      Principal("alice").withOrg("a/b")
    )
    users.map(scope).distinct.size shouldBe users.size
    scope(Principal("alice", Set("x"))) shouldBe scope(Principal("alice"))
  }

  test("should keep a launch with its attempt, and delete it with the job") {
    val config = newConfig()
    val task   = job("t", kind = JobKind.TASK).copy(spec = JobSpec(task = Some(TaskSpec("x"))))
    val launch = TaskLaunch("t", "t-a1", "l1", "pool", "hash", t0)
    withStore(config) { s =>
      s.write(
        Seq(
          JobWrite.Create(task),
          JobWrite.Launch(launch.copy(attemptId = "other")),
          JobWrite.Launch(launch),
          JobWrite.Start("t", "t-a1", t0, Some("pool"), Some("l1.p")),
          JobWrite.Launched("t", "t-a1", "c1"),
          JobWrite.Launch(launch),
          JobWrite.Claim("t", "t-a1", "h1"),
          JobWrite.Claim("t", "t-a1", "h2"),
          JobWrite.Contest("t", "t-a1")
        )
      ) shouldBe Seq(true, false, true, true, true, false, true, false, true)
    }
    withStore(config) { s =>
      s.launchOf("t", "t-a1") shouldBe
        Some(
          launch.copy(
            tokenHash = Some("h1"),
            container = Some("c1"),
            querier = Some("l1.p"),
            isContested = true
          )
        )
      s.write(Seq(JobWrite.Finish("t", "t-a1", JobState.FINISHED, t0)))
      s.sweep(t0.plus(Duration.ofDays(400))) shouldBe 1
      s.launchOf("t", "t-a1") shouldBe None
    }
  }

  test("should start a new mirror when an older copy of the store went on past the mirror") {
    val config = newConfig()
    val older  =
      withStore(config) { s =>
        s.write(Seq(JobWrite.Create(job("kept"))))
        val image = crashImage(config)
        s.write(Seq(JobWrite.Create(job("undone"))))
        image
      }
    // The copy goes on elsewhere, level with the mirror and then past it
    withStore(older) { s =>
      (1 to 3).foreach(i => s.write(Seq(JobWrite.Create(job(s"new${i}")))))
    }
    val dir = IOPath.parse(config.dir)
    FileSystem.move(dir / "store", dir / "gone")
    FileSystem.move(IOPath.parse(older.dir) / "store", dir / "store")
    withStore(config) { s =>
      s.movedAside shouldBe None
      s.write(Seq(JobWrite.Create(job("last"))))
      s.cut() shouldBe Some(s.version)
      storedJobs(s).map(_._1) shouldBe Seq("kept", "last", "new1", "new2", "new3")
      mirroredJobs(s.mirrorPath) shouldBe storedJobs(s)
    }
  }

  test("should start a new mirror when the store was replaced by an older copy") {
    val config = newConfig()
    val older  =
      withStore(config) { s =>
        s.write(Seq(JobWrite.Create(job("kept"))))
        val image = crashImage(config)
        s.write(Seq(JobWrite.Create(job("undone"))))
        s.write(Seq(JobWrite.Start("undone", "undone-a1", t0)))
        image
      }
    val dir = IOPath.parse(config.dir)
    FileSystem.move(dir / "store", dir / "gone")
    FileSystem.move(IOPath.parse(older.dir) / "store", dir / "store")
    withStore(config) { s =>
      s.movedAside shouldBe None
      // Past the version of the replaced store's mirror
      (1 to 4).foreach(i => s.write(Seq(JobWrite.Create(job(s"new${i}")))))
    }
    withStore(config) { s =>
      storedJobs(s).map(_._1) shouldBe Seq("kept", "new1", "new2", "new3", "new4")
      mirroredJobs(s.mirrorPath) shouldBe storedJobs(s)
    }
  }

  test("should delete expired jobs from the mirror too") {
    withStore(newConfig().withRetention(Duration.ofDays(1))) { s =>
      s.write(
        Seq(
          JobWrite.Create(job("old", t0.minus(Duration.ofDays(3)))),
          JobWrite.Finish(
            "old",
            "old-a1",
            JobState.FINISHED,
            t0,
            clusterQueries = Seq(clusterQuery("c1", 2))
          ),
          JobWrite.Create(job("new"))
        )
      )
      s.cut()
      mirrorRows(s.mirrorPath, "job_stages").size shouldBe 2
      s.sweep(t0) shouldBe 1
      s.cut() shouldBe Some(s.version)
      mirroredJobs(s.mirrorPath) shouldBe Seq(("new", "QUEUED", "new-a1"))
      mirrorRows(s.mirrorPath, "job_events").map(_(1)) shouldBe Seq("new")
      mirrorRows(s.mirrorPath, "job_stages") shouldBe Nil
    }
  }

  test("should move a store of another format aside and start an empty one") {
    val config = newConfig()
    withStore(config)(_.write(Seq(JobWrite.Create(job("q1")))))
    FileSystem.writeString(IOPath.parse(config.dir) / "format.json", """{"version":999}""")
    withStore(config) { s =>
      s.movedAside.isDefined shouldBe true
      s.get("q1") shouldBe None
      FileSystem.exists(IOPath.parse(s.movedAside.get) / "store") shouldBe true
      s.write(Seq(JobWrite.Create(job("q2")))) shouldBe Seq(true)
    }
    // The new store reads back as the current format
    withStore(config)(_.movedAside shouldBe None)
  }

  test("should refuse a second open of the same folder") {
    val config = newConfig()
    withStore(config) { _ =>
      val e = intercept[WvletLangException](JobStore.open(config))
      e.statusCode shouldBe StatusCode.INVALID_ARGUMENT
    }
  }

  test("should keep the folder locked until a flush that outlives the close ends") {
    val config = newConfig()
    val held   = HeldFlushes()
    val store  = JobStore.openLocal(config, held.open)
    store.write(Seq(JobWrite.Create(job("q1")))) shouldBe Seq(true)
    held.flushing.await(20, TimeUnit.SECONDS) shouldBe true
    store.close()
    checkLockedUntil(config)(held.resume.countDown())
  }

  test("should keep the folder locked until a mirror job that outlives the close ends") {
    val config = newConfig()
    val store  = JobStore.open(config)
    store.closeWaitMillis = 50
    store.write(Seq(JobWrite.Create(job("q1")))) shouldBe Seq(true)
    val resume = CountDownLatch(1)
    store.timers.execute(() => resume.await())
    store.close()
    checkLockedUntil(config)(resume.countDown())
  }

  test("should close the store before it unlocks the folder when format.json can't be written") {
    val config                    = newConfig()
    val format                    = IOPath.parse(config.dir) / "format.json"
    val held                      = HeldFlushes()
    var opened: Option[OltpStore] = None
    val e                         = intercept[Exception](
      JobStore.openLocal(
        config,
        dir =>
          val s = held.open(dir)
          opened = Some(s)
          val tx = s.begin()
          tx.put(Bytes("x"), Bytes("1"))
          tx.commit()
          held.flushing.await(20, TimeUnit.SECONDS) shouldBe true
          // Neither a write nor a rename replaces a folder with files
          FileSystem.writeString(format / "file", "")
          s
      )
    )
    e.getMessage shouldContain config.dir
    opened.get.hasStopped shouldBe false
    // The flush still writes to the folder
    intercept[WvletLangException](StoreLock.acquire(config.dir))
    held.resume.countDown()
    eventually(Try(StoreLock.acquire(config.dir)).toOption).release()
    opened.get.hasStopped shouldBe true
  }

  /** A closed store with job q1, whose runs and log both hold data */
  private def recorded(): JobStoreConfig =
    val config = newConfig()
    val store  = JobStore.openLocal(config, OltpStore.open(_, OltpConfig().withMemtableBytes(1)))
    store.write(Seq(JobWrite.Create(job("q1")))) shouldBe Seq(true)
    val runs = IOPath.parse(config.dir) / "store" / "runs"
    eventually(FileSystem.list(runs).find(_.fileName.endsWith(".run")))
    store.close()
    config

  private def firstFile(folder: IOPath, suffix: String): IOPath = FileSystem
    .list(folder)
    .filter(_.fileName.endsWith(suffix))
    .minBy(_.fileName)

  private def movedFolders(config: JobStoreConfig): Seq[String] = FileSystem
    .list(IOPath.parse(config.dir))
    .map(_.fileName)
    .filter(_.startsWith("unreadable-"))

  test("should refuse to open on a disk error, and keep the store") {
    Seq[IOPath => IOPath](
      _ / "format.json",
      _ / "store" / "pins",
      _ / "store" / "runs" / LsmStore.manifestName,
      d => firstFile(d / "store" / "runs", ".run"),
      d => firstFile(d / "store" / "log", ".log")
    ).foreach { fileIn =>
      val config = recorded()
      val dir    = IOPath.parse(config.dir)
      val file   = fileIn(dir)
      // Reads fail while a folder is in the file's place
      val away = dir / "away"
      FileSystem.move(file, away)
      FileSystem.createDirectory(file)
      val e = intercept[WvletLangException](JobStore.open(config))
      e.getMessage shouldContain config.dir
      e.getMessage shouldContain e.getCause.getMessage
      e.getCause.isInstanceOf[java.io.IOException] shouldBe true
      movedFolders(config) shouldBe Nil

      FileSystem.delete(file)
      FileSystem.move(away, file)
      withStore(config) { s =>
        s.movedAside shouldBe None
        s.get("q1").map(_.jobId) shouldBe Some("q1")
      }
    }
  }

  test("should refuse to open on an error that says nothing about the files") {
    val config = recorded()
    val e      = intercept[WvletLangException](
      JobStore.openLocal(config, _ => throw IllegalStateException("no idea"))
    )
    e.getMessage shouldContain "no idea"
    movedFolders(config) shouldBe Nil
    withStore(config)(_.get("q1").isDefined shouldBe true)
  }

  test("should move a store aside whose files can't be read") {
    def overwrite(path: IOPath, bytes: Array[Byte]) = FileSystem.writeBytes(
      path,
      bytes,
      WriteMode.Create
    )
    Seq[IOPath => Unit](
      d => overwrite(d / "format.json", "{".getBytes),
      d => overwrite(d / "format.json", Array[Byte](-1, -2)),
      d => FileSystem.delete(d / "format.json"),
      d => overwrite(d / "store" / "pins", "?".getBytes),
      d => overwrite(d / "store" / "runs" / LsmStore.manifestName, "?".getBytes),
      d => FileSystem.delete(firstFile(d / "store" / "runs", ".run")),
      d => overwrite(firstFile(d / "store" / "runs", ".run"), "?".getBytes),
      d => overwrite(d / "store" / "log" / "x.log", "?".getBytes)
    ).foreach { break =>
      val config = recorded()
      break(IOPath.parse(config.dir))
      withStore(config) { s =>
        s.movedAside.isDefined shouldBe true
        s.get("q1") shouldBe None
        s.write(Seq(JobWrite.Create(job("q2")))) shouldBe Seq(true)
      }
      withStore(config)(_.movedAside shouldBe None)
    }
  }

  test("should name the folder of a store it moved aside when the empty one can't start") {
    val config = recorded()
    FileSystem.writeString(IOPath.parse(config.dir) / "format.json", """{"version":999}""")
    val e = intercept[WvletLangException](
      JobStore.openLocal(config, _ => throw IllegalStateException("no space"))
    )
    val moved = movedFolders(config)
    moved.size shouldBe 1
    e.getMessage shouldContain moved.head
  }

  test("should not write format.json again when its version is the same") {
    val config = recorded()
    val format = IOPath.parse(config.dir) / "format.json"
    // As on a full disk, where a write in place leaves an empty file
    FileSystem.createDirectory(IOPath.parse(s"${format}.tmp"))
    val before = FileSystem.info(format).lastModified
    withStore(config)(_.get("q1").isDefined shouldBe true)
    FileSystem.info(format).lastModified shouldBe before
  }

  private def eventually[A](find: => Option[A]): A =
    val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20)
    var found    = find
    while found.isEmpty && System.nanoTime() < deadline do
      Thread.sleep(10)
      found = find
    found.getOrElse(fail("Nothing within 20 seconds"))

  /** Opens stores whose first flush waits for `resume`, and whose close waits only 50 ms for it */
  private class HeldFlushes:
    val flushing = CountDownLatch(1)
    val resume   = CountDownLatch(1)

    // A flush ends with a truncation of the log
    private class HeldLog(log: CommitLog) extends CommitLog:
      override def truncateBefore(version: Long): Unit =
        flushing.countDown()
        resume.await()
        log.truncateBefore(version)

      override def append(records: IndexedSeq[TxnRecord]): Unit = log.append(records)
      override def readFrom(version: Long): Iterator[TxnRecord] = log.readFrom(version)
      override def lastVersion: Long                            = log.lastVersion
      override def close(): Unit                                = log.close()

    def open(dir: IOPath): OltpStore =
      val s = OltpStore(
        OltpConfig().withMemtableBytes(1),
        HeldLog(SegmentCommitLog(dir / "log")),
        LsmStore.open(dir / "runs")
      )
      s.closeWaitMillis = 50
      s

  /** The store with job q1 at `config` can't be opened until `end` */
  private def checkLockedUntil(config: JobStoreConfig)(end: => Unit): Unit =
    intercept[WvletLangException](JobStore.open(config)).statusCode shouldBe
      StatusCode.INVALID_ARGUMENT
    end
    var reopened = Option.empty[JobStore]
    val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20)
    while reopened.isEmpty && System.nanoTime() < deadline do
      reopened = Try(JobStore.open(config)).toOption
      Thread.sleep(10)
    reopened.flatMap(_.get("q1")).map(_.jobId) shouldBe Some("q1")
    reopened.foreach(_.close())

end JobStoreTest
