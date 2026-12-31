package wvlet.lang.runner

import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.runner.connector.ConnectorProvider
import wvlet.uni.test.UniTest

import java.nio.file.Files

class FlowRunRetentionTest extends UniTest:
  private val workEnv             = WorkEnv(".")
  private val dbConnectorProvider = ConnectorProvider(workEnv)
  private val connector           = dbConnectorProvider.getConnector(Profile.defaultDuckDBProfile)

  override def afterAll: Unit = dbConnectorProvider.close()

  // Note: an explicit registry path — WorkEnv.targetFolder of a folder without .wv files
  // falls back to the shared ~/.cache/wvlet/target, which would leak records across tests
  private def newStore(): FlowRunStore = FlowRunRegistry(
    Files.createTempDirectory("wvlet-retention-test")
  )

  private def terminalRun(
      runId: String,
      flow: String,
      startedAt: Long,
      finishedAt: Long,
      stage: String = "src"
  ): FlowRunRecord = FlowRunRecord(
    runId,
    flow,
    FlowRunRecord.STATE_SUCCESS,
    startedAt,
    Some(finishedAt),
    stages = List(StageRunRecord(stage, "success", 1))
  )

  private def createStageTable(runId: String, stage: String): String =
    val table = FlowExecutor.stageTableName(runId, stage)
    connector.execute(s"""create or replace table "${table}" as select 1 as id""")
    table

  private def tableExists(table: String): Boolean =
    connector.runQuery(
      s"select count(*) cnt from information_schema.tables where table_name = '${table}'"
    ) { rs =>
      rs.next()
      rs.getLong(1) > 0
    }

  test("keep the latest terminal run and delete runs beyond keep_runs") {
    val store  = newStore()
    val tables = (1 to 3).map { i =>
      store.save(terminalRun(s"keeprun${i}", "F", startedAt = i * 1000L, finishedAt = i * 1000L))
      createStageTable(s"keeprun${i}", "src")
    }

    val summary = FlowRunRetention.sweep(store, connector, keepRunsOf = _ => Some(1))
    summary.deletedRuns shouldBe 2
    store.list().map(_.runId) shouldBe List("keeprun3")
    tableExists(tables(2)) shouldBe true
    tableExists(tables(0)) shouldBe false
    tableExists(tables(1)) shouldBe false
  }

  test("leave runs of deployed projects to the server") {
    val store = newStore()
    (1 to 3).foreach { i =>
      store.save(
        terminalRun(s"projrun${i}", "F", startedAt = i * 1000L, finishedAt = i * 1000L).copy(
          project = Some("sales"),
          revision = Some(1)
        )
      )
    }
    val summary = FlowRunRetention.sweep(store, connector, keepRunsOf = _ => Some(1))
    summary.deletedRuns shouldBe 0
    store.list().size shouldBe 3
  }

  test("delete terminal runs older than the ttl but never the latest") {
    val store = newStore()
    store.save(terminalRun("ttlrun1", "F", startedAt = 1000L, finishedAt = 1000L))
    store.save(terminalRun("ttlrun2", "F", startedAt = 2000L, finishedAt = 2000L))

    // Both runs are far older than the ttl, but the latest terminal run survives because
    // cross-flow dependencies read it via latestRunOf
    val summary = FlowRunRetention.sweep(
      store,
      connector,
      ttlMillis = Some(1000L),
      nowMillis = 1_000_000L
    )
    summary.deletedRuns shouldBe 1
    store.list().map(_.runId) shouldBe List("ttlrun2")
  }

  test("keep the latest run that was not skipped, which dependent flows read") {
    val store = newStore()
    store.save(terminalRun("exec1", "F", startedAt = 1000L, finishedAt = 1000L))
    store.save(terminalRun("exec2", "F", startedAt = 2000L, finishedAt = 2000L))
    List("skip3" -> 3000L, "skip4" -> 4000L).foreach { (id, at) =>
      store.save(
        terminalRun(id, "F", startedAt = at, finishedAt = at).copy(state =
          FlowRunRecord.STATE_SKIPPED
        )
      )
    }
    FlowRunRetention.sweep(store, connector, keepRunsOf = _ => Some(1))
    store.list().map(_.runId) shouldBe List("skip4", "exec2")
  }

  test("finalize stale running records and keep live ones") {
    val store = newStore()
    val now   = 100_000L
    store.save(
      FlowRunRecord(
        "stalerun",
        "F",
        FlowRunRecord.STATE_RUNNING,
        startedAtMillis = now - 60_000,
        leaseExpiresAtMillis = Some(now - 30_000)
      )
    )
    store.save(
      FlowRunRecord(
        "liverun",
        "F",
        FlowRunRecord.STATE_RUNNING,
        startedAtMillis = now,
        leaseExpiresAtMillis = Some(now + 60_000)
      )
    )

    val summary = FlowRunRetention.sweep(store, connector, nowMillis = now)
    summary.finalizedStale shouldBe 1
    summary.deletedRuns shouldBe 0
    store.get("stalerun").map(_.state) shouldBe Some(FlowRunRecord.STATE_FAILED)
    store.get("liverun").map(_.state) shouldBe Some(FlowRunRecord.STATE_RUNNING)
  }

  // A stale run whose process stays paused, and one whose process wakes up and refreshes its lease
  // after the store listed the runs
  private class PausedAndAwake:
    val store                          = newStore()
    private def running(runId: String) = FlowRunRecord(
      runId,
      "F",
      FlowRunRecord.STATE_RUNNING,
      startedAtMillis = 100L,
      leaseExpiresAtMillis = Some(200L),
      owner = Some(s"${runId}-exec")
    )

    val paused = running("pausedrun")
    val awake  = running("awakerun")
    List(paused, awake).foreach(r => store.start(r, seen = None) shouldBe true)

    val waking =
      new FlowRunStore:
        export store.{list as _, close as _, latestRunOf as _, *}
        override def list(): List[FlowRunRecord] =
          val runs = store.list()
          store.refreshLease(awake.runId, awake.owner, Long.MaxValue) shouldBe true
          runs

  test("take a stale run from its paused process, but not one that woke up") {
    val f = PausedAndAwake()
    import f.*
    FlowRunRetention.sweep(waking, connector).finalizedStale shouldBe 1

    store.save(paused) shouldBe false
    store.refreshLease(paused.runId, paused.owner, Long.MaxValue) shouldBe false
    store.get(paused.runId).map(_.state) shouldBe Some(FlowRunRecord.STATE_FAILED)
    store.save(awake) shouldBe true
  }

  test("clean a stale run only when asked to, and never one that woke up") {
    val f = PausedAndAwake()
    import f.*
    store.save(terminalRun("done", "F", startedAt = 1L, finishedAt = 2L))
    FlowRunRetention.clean(store, connector, includeStale = false) shouldBe 1
    store.list().map(_.runId).sorted shouldBe List("awakerun", "pausedrun")

    FlowRunRetention.clean(waking, connector, includeStale = true) shouldBe 1
    store.list().map(_.runId) shouldBe List("awakerun")
    store.save(awake) shouldBe true
    store.save(paused) shouldBe false
  }

  test("retention applies to runs finalized in the same sweep") {
    val store = newStore()
    val now   = 100_000L
    store.save(terminalRun("newterm", "F", startedAt = now - 1000, finishedAt = now - 1000))
    store.save(
      FlowRunRecord(
        "oldstale",
        "F",
        FlowRunRecord.STATE_RUNNING,
        startedAtMillis = now - 60_000,
        leaseExpiresAtMillis = Some(now - 30_000)
      )
    )

    // The stale run is finalized as failed, ranks below the newer terminal run, and is
    // deleted by the keep_runs cap in the same sweep
    val summary = FlowRunRetention.sweep(
      store,
      connector,
      keepRunsOf = _ => Some(1),
      nowMillis = now
    )
    summary.finalizedStale shouldBe 1
    summary.deletedRuns shouldBe 1
    store.list().map(_.runId) shouldBe List("newterm")
  }

  test("keep the record of a run whose tables can't be dropped, and remove both later") {
    val store = newStore()
    store.save(terminalRun("undropped", "F", startedAt = 1L, finishedAt = 2L))
    store.save(terminalRun("droppable", "F", startedAt = 3L, finishedAt = 4L, stage = "other"))
    val table = FlowExecutor.stageTableName("undropped", "src")
    // `drop table` fails for a view
    connector.execute(s"""create or replace view "${table}" as select 1 as id""")
    FlowRunRetention.clean(store, connector, includeStale = false) shouldBe 1
    store.list().map(_.runId) shouldBe List("undropped")

    connector.execute(s"""drop view "${table}"""")
    createStageTable("undropped", "src")
    FlowRunRetention.clean(store, connector, includeStale = false) shouldBe 1
    store.list() shouldBe Nil
    tableExists(table) shouldBe false
  }

  test("leave a run that was resumed after the sweep read it, with its tables") {
    val store = newStore()
    val done  = terminalRun("resumed1", "F", startedAt = 1L, finishedAt = 2L)
    store.save(done)
    val table    = createStageTable("resumed1", "src")
    val resuming =
      new FlowRunStore:
        export store.{list as _, close as _, latestRunOf as _, *}
        override def list(): List[FlowRunRecord] =
          val runs = store.list()
          store.start(
            done.copy(
              state = FlowRunRecord.STATE_RUNNING,
              finishedAtMillis = None,
              leaseExpiresAtMillis = Some(Long.MaxValue),
              owner = Some("resumer")
            ),
            seen = Some(done)
          ) shouldBe true
          runs
    FlowRunRetention.clean(resuming, connector, includeStale = false) shouldBe 0
    store.get("resumed1").map(_.state) shouldBe Some(FlowRunRecord.STATE_RUNNING)
    tableExists(table) shouldBe true
  }

end FlowRunRetentionTest
