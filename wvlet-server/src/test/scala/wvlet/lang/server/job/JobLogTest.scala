package wvlet.lang.server.job

import wvlet.lang.api.v1.query.QueryEngine
import wvlet.lang.api.v1.query.QueryOutcome
import wvlet.lang.api.v1.query.QueryUsage
import wvlet.lang.api.v1.query.ResourceUsage
import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.api.v1.job.JobInfo
import wvlet.lang.api.v1.job.JobKind
import wvlet.lang.api.v1.job.JobListRequest
import wvlet.lang.api.v1.job.JobState
import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.catalog.lstore.LogDatabases
import wvlet.lang.engine.catalog.lstore.LogWarehouse
import wvlet.lang.lstore.MemoryObjectStore
import wvlet.lang.server.WvletServerConfig
import wvlet.lang.oltp.ObjectCommitLog
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.test.UniTest
import wvlet.uni.util.ULID

import java.nio.file.Files
import java.nio.file.Path
import java.util.zip.ZipInputStream
import java.time.Instant
import scala.jdk.CollectionConverters.*
import scala.util.Using

/** A [[JobStore]] whose log is on an object store (`jobLog`) */
class JobLogTest extends UniTest:
  private val base = IOPath.of("target", "job-log-test")
  FileSystem.createDirectoryIfNotExists(base)

  private val t0 = Instant.parse("2026-12-01T00:00:00Z")

  /** The folder of a new host */
  private def host(): JobStoreConfig = JobStoreConfig(
    FileSystem.createTempDirectory("jobs", Some(base)).toString
  )

  /** A bucket of its own, and the log's folder in it */
  private def newLog(): (MemoryObjectStore, String) =
    val objects = MemoryObjectStore()
    val bucket  = s"s3://jobs-${ULID.newULIDString.toLowerCase}"
    LogDatabases.setStore(bucket, objects)
    (objects, s"${bucket}/wvlet")

  private def withStore[A](config: JobStoreConfig)(body: JobStore => A): A =
    val store = JobStore.open(config)
    try body(store)
    finally store.close()

  private def job(id: String, kind: JobKind = JobKind.QUERY): JobInfo = JobInfo(
    jobId = id,
    kind = kind,
    state = JobState.QUEUED,
    queue = JobRecorder.DefaultQueue,
    target = JobRecorder.LocalTarget,
    attemptId = s"${id}-a1",
    ownerUser = "alice",
    createdAt = t0
  )

  private def jobs(s: JobStore): Seq[JobInfo] = s
    .list(JobListRequest(limit = 100), _ => true)
    .jobs
    .sortBy(_.jobId)

  private def mirrored(path: String): Seq[(Any, Any)] =
    val w = new LogWarehouse(path, LogWarehouse.open(path))
    w.refresh()
    w.table("jobs")
      .scan(ScanSpec())
      .flatMap(b => (0 until b.size).map(i => (b.column(0).get(i), b.column(2).get(i))))
      .toSeq
      .sortBy(_._1.toString)

  /** Every file under `dir` with its bytes */
  private def files(dir: String): Map[String, Seq[Byte]] =
    val root = Path.of(dir)
    Using.resource(Files.walk(root)) {
      _.iterator()
        .asScala
        .filter(Files.isRegularFile(_))
        .map(p => root.relativize(p).toString -> Files.readAllBytes(p).toSeq)
        .toMap
    }

  test("should go on with the jobs of a server whose host is gone") {
    val (objects, uri) = newLog()
    val before         =
      withStore(host().withLog(uri)) { s =>
        s.write(Seq(JobWrite.Create(job("done")), JobWrite.Start("done", "done-a1", t0)))
        s.write(Seq(JobWrite.Finish("done", "done-a1", JobState.FINISHED, t0)))
        s.write(Seq(JobWrite.Create(job("waits", JobKind.FLOW_RUN))))
        s.write(Seq(JobWrite.Create(job("ran", JobKind.FLOW_RUN))))
        s.write(Seq(JobWrite.Start("ran", "ran-a1", t0)))
        jobs(s)
      }
    // A folder of its own in the bucket, under the layout's version
    objects.keys.forall(_.startsWith(s"${uri}/v1/")) shouldBe true
    withStore(host().withLog(uri)) { s =>
      jobs(s) shouldBe before
      s.recover(t0) shouldBe 1
      s.get("ran").map(_.state) shouldBe Some(JobState.LOST)
      s.get("waits").map(_.state) shouldBe Some(JobState.QUEUED)
      s.events("done").map(_.state) shouldBe
        Seq(JobState.QUEUED, JobState.RUNNING, JobState.FINISHED)
      // The new host builds its mirror from the log
      s.cut() shouldBe Some(s.version)
      mirrored(s.mirrorPath) shouldBe jobs(s).map(j => (j.jobId, j.state.toString))
    }
  }

  test("should record nothing more, nor start a waiting run, once another server took over") {
    val (_, uri) = newLog()
    val a        = JobStore.open(host().withLog(uri))
    try
      a.write(Seq(JobWrite.Create(job("run", JobKind.FLOW_RUN))))
      withStore(host().withLog(uri)) { b =>
        intercept[WvletLangException] {
          a.write(Seq(JobWrite.Start("run", "run-a1", t0)))
        }.statusCode shouldBe StatusCode.LOG_FENCED
        intercept[WvletLangException](a.write(Seq(JobWrite.Create(job("late")))))
        b.write(Seq(JobWrite.Start("run", "run-a1", t0))) shouldBe Seq(true)
        jobs(b).map(j => j.jobId -> j.state) shouldBe Seq("run" -> JobState.RUNNING)
      }
    finally
      a.close()
  }

  test("should resume its mirror after a restart, and keep one per log") {
    val config     = host()
    val (_, uri)   = newLog()
    val (_, other) = newLog()
    val path       =
      withStore(config.withLog(uri)) { s =>
        s.write(Seq(JobWrite.Create(job("q1"))))
        s.mirrorPath
      }
    withStore(config.withLog(uri)) { s =>
      s.mirrorPath shouldBe path
      s.cut() shouldBe None
      s.write(Seq(JobWrite.Create(job("q2"))))
      s.cut() shouldBe Some(2L)
      mirrored(path).map(_._1) shouldBe Seq("q1", "q2")
    }
    withStore(config.withLog(other)) { s =>
      s.mirrorPath == path shouldBe false
      jobs(s) shouldBe Nil
    }
  }

  test("should seed its mirror again when it is behind the log's checkpoint") {
    val (objects, uri) = newLog()
    val config         = host().withLog(uri)
    withStore(config)(_.write(Seq(JobWrite.Create(job("first")))))
    withStore(host().withLog(uri)) { s =>
      s.write(Seq(JobWrite.Start("first", "first-a1", t0)))
      (1 to ObjectCommitLog.DefaultCheckpointInterval).foreach(i =>
        s.write(Seq(JobWrite.Create(job(s"q${i}"))))
      )
    }
    objects.keys.exists(_.contains("/v1/roots/0")) shouldBe true
    withStore(config) { s =>
      s.get("first").map(_.state) shouldBe Some(JobState.RUNNING)
      s.cut() shouldBe Some(s.version)
      mirrored(s.mirrorPath).size shouldBe ObjectCommitLog.DefaultCheckpointInterval + 1
      mirrored(s.mirrorPath).head shouldBe ("first", JobState.RUNNING.toString)
    }
  }

  test("should leave the local job store as it is, and use it again without the log") {
    val config = host()
    withStore(config)(_.write(Seq(JobWrite.Create(job("local")))))
    val before = files(config.dir)
    // What a store without a log writes
    before.keySet.map(_.takeWhile(_ != '/')) shouldBe
      Set("LOCK", "format.json", "store", "wvlet_server")
    val (_, uri) = newLog()
    withStore(config.withLog(uri)) { s =>
      jobs(s) shouldBe Nil
      s.write(Seq(JobWrite.Create(job("remote"))))
    }
    files(config.dir).filterNot(_._1.startsWith(JobStore.LogMirrors)) shouldBe before
    withStore(config)(jobs(_).map(_.jobId) shouldBe Seq("local"))
  }

  test("should send one write per transaction, and none for reads and mirror cuts") {
    val (objects, uri) = newLog()
    withStore(host().withLog(uri)) { s =>
      objects.resetRequests()
      s.write((1 to 50).map(i => JobWrite.Create(job(s"q${i}"))))
      s.cut()
      jobs(s).size shouldBe 50
      debug(s"requests of one transaction: ${objects.requests}")
      objects
        .requests
        .collect {
          case (k, n) if k.toLowerCase.contains("put") =>
            n
        }
        .sum shouldBe 1L
    }
  }

  private def copyLog(zipFile: String, uri: String) =
    val storage = LogDatabases.operatorStorage(s"${uri}/${JobStore.LogFolder}")
    Using.resource(
      ZipInputStream(getClass.getResourceAsStream(s"/wvlet/lang/server/job/${zipFile}"))
    ) { zip =>
      Iterator
        .continually(zip.getNextEntry)
        .takeWhile(_ != null)
        .filterNot(_.isDirectory)
        .foreach(e => storage.putIfAbsent(e.getName, zip.readAllBytes()))
    }
    storage

  for (version, states) <- Seq(
      3 ->
        Seq("done" -> JobState.FAILED, "running" -> JobState.RUNNING, "waits" -> JobState.QUEUED),
      4 ->
        Seq(
          "done"       -> JobState.FAILED,
          "task-done"  -> JobState.FAILED,
          "task-runs"  -> JobState.RUNNING,
          "task-waits" -> JobState.QUEUED,
          "waits"      -> JobState.QUEUED
        ),
      5 ->
        Seq(
          "done"       -> JobState.FAILED,
          "new"        -> JobState.QUEUED,
          "task-done"  -> JobState.FAILED,
          "task-runs"  -> JobState.RUNNING,
          "task-waits" -> JobState.QUEUED,
          "waits"      -> JobState.QUEUED
        ),
      6 ->
        Seq(
          "done"       -> JobState.FAILED,
          "new"        -> JobState.QUEUED,
          "pool-runs"  -> JobState.RUNNING,
          "task-done"  -> JobState.FAILED,
          "task-runs"  -> JobState.RUNNING,
          "task-waits" -> JobState.QUEUED,
          "waits"      -> JobState.QUEUED
        ),
      7 ->
        Seq(
          "done"       -> JobState.FAILED,
          "new"        -> JobState.QUEUED,
          "pool-runs"  -> JobState.RUNNING,
          "pool-v7"    -> JobState.QUEUED,
          "task-done"  -> JobState.FAILED,
          "task-runs"  -> JobState.RUNNING,
          "task-waits" -> JobState.QUEUED,
          "waits"      -> JobState.QUEUED
        ),
      8 ->
        Seq(
          "done"       -> JobState.FAILED,
          "new"        -> JobState.QUEUED,
          "pool-runs"  -> JobState.RUNNING,
          "pool-v7"    -> JobState.QUEUED,
          "query-v8"   -> JobState.FINISHED,
          "task-done"  -> JobState.FAILED,
          "task-runs"  -> JobState.RUNNING,
          "task-waits" -> JobState.QUEUED,
          "waits"      -> JobState.QUEUED
        )
    )
  do
    test(
      s"should go on with a log of format version ${version}, which older builds refuse from then on"
    ) {
      val (_, uri) = newLog()
      val storage  = copyLog(s"job-log-v${version}.zip", uri)
      val old      = String(storage.read("format.json").get)
      old shouldContain s"wvlet-jobs/${version}"
      val before =
        withStore(host().withLog(uri)) { s =>
          jobs(s).map(j => j.jobId -> j.state) shouldBe states
          s.write(Seq(JobWrite.Create(job("next"))))
          jobs(s)
        }
      // The same log under a new label
      String(storage.read("format.json").get) shouldBe
        old.replace(s"wvlet-jobs/${version}", s"wvlet-jobs/${JobStore.FormatVersion}")
      withStore(host().withLog(uri))(jobs(_) shouldBe before)
    }

  end for

  test("should give the usage of queries to the server that takes the log over, and only to it") {
    val (_, uri)                              = newLog()
    def ran(s: JobStore, id: String): Boolean = s
      .write(
        Seq(
          JobWrite.Create(job(id)),
          JobWrite.Finish(
            id,
            s"${id}-a1",
            JobState.FINISHED,
            t0,
            usage = Some(
              QueryUsage(
                Seq(QueryEngine.Local),
                QueryOutcome.FINISHED,
                resources = ResourceUsage(inputBytes = Some(10))
              )
            )
          )
        )
      )
      .forall(identity)
    def used(s: JobStore): Seq[String] =
      val ids = Seq.newBuilder[String]
      s.foreachUsage(t0, t0.plusSeconds(1))(ids += _.jobId)
      ids.result()
    withStore(host().withLog(uri)) { a =>
      ran(a, "q1") shouldBe true
      withStore(host().withLog(uri)) { b =>
        used(b) shouldBe Seq("q1")
        intercept[WvletLangException](ran(a, "late"))
        ran(b, "q2") shouldBe true
        used(b) shouldBe Seq("q1", "q2")
      }
    }
    withStore(host().withLog(uri))(used(_) shouldBe Seq("q1", "q2"))
  }

  test("should start a new mirror when the log was rolled back while another host went on") {
    val (_, uri) = newLog()
    val first    = host().withLog(uri)
    val saved    =
      withStore(first) { s =>
        s.write(Seq(JobWrite.Create(job("kept"))))
        val storage = LogDatabases.operatorStorage(s"${uri}/${JobStore.LogFolder}")
        val saved   = storage.list("").map(p => p -> storage.read(p).get)
        s.write(Seq(JobWrite.Create(job("undone"))))
        saved
      }
    // The same log id in a bucket that was restored from the backup
    val (_, restored) = newLog()
    val storage       = LogDatabases.operatorStorage(s"${restored}/${JobStore.LogFolder}")
    saved.foreach((p, bytes) => storage.putIfAbsent(p, bytes))
    withStore(host().withLog(restored)) { s =>
      (1 to 3).foreach(i => s.write(Seq(JobWrite.Create(job(s"new${i}")))))
    }
    withStore(first.withLog(restored)) { s =>
      s.write(Seq(JobWrite.Create(job("last"))))
      s.cut() shouldBe Some(s.version)
      jobs(s).map(_.jobId) shouldBe Seq("kept", "last", "new1", "new2", "new3")
      mirrored(s.mirrorPath) shouldBe jobs(s).map(j => (j.jobId, j.state.toString))
    }
  }

  test("should refuse a log of another format without touching it") {
    val (objects, uri) = newLog()
    LogDatabases
      .operatorStorage(s"${uri}/${JobStore.LogFolder}")
      .putIfAbsent("format.json", """{"version":1,"id":"x","content":"wvlet-jobs/0"}""".getBytes)
    val keys = objects.keys
    intercept[WvletLangException](JobStore.open(host().withLog(uri))).statusCode shouldBe
      StatusCode.UNSUPPORTED_LOG_FORMAT
    objects.keys shouldBe keys
  }

  test("should refuse a log that queries could read") {
    def config(log: String, allow: String*) =
      WvletServerConfig(jobLog = Some(log), allowRemote = allow).jobStoreConfig
    config("s3://b/jobs", "s3://b/sales/", "s3://c/", "s3://b/jobs-open/").log shouldBe
      Some("s3://b/jobs")
    WvletServerConfig().jobStoreConfig.log shouldBe None
    for (log, allow) <- Seq(
        "s3://b/jobs"  -> "s3://b/",
        "s3://b/jobs/" -> "s3://b/jobs/",
        "s3://b/jobs"  -> "s3://b/jobs/v1/",
        "azure://b/x"  -> "az://b/",
        "s3://b"       -> "s3://b/x/",
        "s3://b//jobs" -> "s3://b/jobs/"
      )
    do
      intercept[WvletLangException](config(log, "s3://ok/", allow)).statusCode shouldBe
        StatusCode.INVALID_ARGUMENT
    intercept[WvletLangException] {
      WvletServerConfig(jobLog = Some("s3://b/jobs"), duckdbExternalAccess = true).jobStoreConfig
    }.statusCode shouldBe StatusCode.INVALID_ARGUMENT
  }

end JobLogTest
