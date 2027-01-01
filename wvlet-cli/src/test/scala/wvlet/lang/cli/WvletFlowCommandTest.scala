package wvlet.lang.cli

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.runner.FlowRunRecord
import wvlet.lang.runner.FlowRunRegistry
import wvlet.lang.runner.StageRunRecord
import wvlet.uni.test.UniTest

import java.nio.file.Files

/**
  * Tests for `wvlet flow run|list|show` subcommands
  */
class WvletFlowCommandTest extends UniTest:

  private lazy val flowDir: String =
    val dir = Files.createTempDirectory("wvlet-flow-test")
    Files.writeString(
      dir.resolve("pipeline.wv"),
      """flow SamplePipeline = {
        |  stage src = from [[1, 'a'], [2, 'b']] as t(id, name)
        |  stage filtered = from src | where name = 'a'
        |}
        |
        |flow FallbackPipeline = {
        |  stage primary = from nonexistent_table_xyz
        |  stage fallback if primary.failed = from [[0]] as t(id)
        |}
        |
        |flow ParamPipeline(target_name: string, min_id: int = 1) = {
        |  stage src = from [[1, 'a'], [2, 'b'], [3, 'a']] as t(id, name)
        |  stage filtered = from src | where name = target_name and id >= min_id
        |}
        |
        |flow ParamFailPipeline(target_name: string) = {
        |  stage src = from [[1, 'a'], [2, 'b']] as t(id, name) | where name = target_name
        |  stage broken = from src cross join nonexistent_table_xyz
        |}
        |""".stripMargin
    )
    dir.toAbsolutePath.toString

  // A failed run doesn't end the command with an error under sbt, so tests read its record
  private def lastRunOf(flow: String): FlowRunRecord =
    FlowRunRegistry.forWorkEnv(WorkEnv(flowDir)).list().find(_.flowName == flow).get

  private def statesOf(r: FlowRunRecord): Map[String, String] =
    r.stages.map(s => s.name -> s.state).toMap

  test("list flows in the working folder") {
    val out = captureStdout(WvletMain.main(s"flow list -w ${flowDir}"))
    Seq("SamplePipeline", "FallbackPipeline", "ParamPipeline").foreach(out shouldContain _)
  }

  test("list a schedule as it is written") {
    val dir = Files.createTempDirectory("wvlet-flow-schedule")
    Files.writeString(
      dir.resolve("nightly.wv"),
      "flow nightly with { schedule: cron('0 2 * * *') } = { stage a = from [[1]] as t(x) }"
    )
    val out = java.io.ByteArrayOutputStream()
    Console.withOut(out) {
      WvletMain.main(s"flow list -w ${dir}")
    }
    out.toString shouldContain "[schedule: cron('0 2 * * *')]"
  }

  test("show a flow plan") {
    val out = captureStdout(WvletMain.main(s"flow show SamplePipeline -w ${flowDir}"))
    out shouldContain "src"
    out shouldContain "filtered"
  }

  test("run a flow from the CLI") {
    WvletMain.main(s"flow run SamplePipeline -w ${flowDir}")
    lastRunOf("SamplePipeline").state shouldBe "success"
  }

  test("run a flow with failing and fallback stages") {
    WvletMain.main(s"flow run FallbackPipeline -w ${flowDir}")
    val r = lastRunOf("FallbackPipeline")
    r.state shouldBe "failed"
    statesOf(r) shouldBe Map("primary" -> "failed", "fallback" -> "success")
  }

  test("run a parameterized flow with a flow-call argument") {
    WvletMain.main(Array("flow", "run", "ParamPipeline(target_name = 'a')", "-w", flowDir))
    val r = lastRunOf("ParamPipeline")
    r.state shouldBe "success"
    r.stages.find(_.name == "filtered").flatMap(_.rows) shouldBe Some(2L)
  }

  test("report an error when a required flow parameter is not bound") {
    val e = intercept[WvletLangException] {
      WvletMain.main(s"flow run ParamPipeline -w ${flowDir}")
    }
    e.statusCode shouldBe StatusCode.INVALID_ARGUMENT
    e.getMessage shouldContain "target_name"
  }

  test("run a flow on the wvlet engine by default") {
    val dir = Files.createTempDirectory("wvlet-flow-engine")
    Files.writeString(
      dir.resolve("pipeline.wv"),
      """flow EnginePipeline = {
        |  stage src = from [[1, 'a'], [2, 'b']] as t(id, name)
        |  stage filtered = from src | where name = 'a'
        |}
        |""".stripMargin
    )
    WvletMain.main(s"flow run EnginePipeline -w ${dir}")
    val runs = FlowRunRegistry.forWorkEnv(WorkEnv(dir.toString)).list()
    runs.map(_.state) shouldBe List("success")
    runs.head.stages.map(_.state) shouldBe List("success", "success")
    // Stage tables persist in the project's L-Store database
    Files.isDirectory(dir.resolve("target/lstore/main")) shouldBe true
    Files.exists(dir.resolve("target/warehouse")) shouldBe false
  }

  test("resolve the default profile to the wvlet engine with the target L-Store database") {
    val dir = Files.createTempDirectory("wvlet-flow-profile")
    // A .wv file makes the folder a project, whose target folder is <dir>/target
    Files.writeString(dir.resolve("p.wv"), "from [[1]] as t(x)")
    val profile = WvletFlowOption(workFolder = dir.toString).resolveProfile
    profile.defaultEngine.`type` shouldBe "wvlet"
    profile.defaultEngine.properties.get("lstoreSchemas") shouldBe
      Some(dir.toAbsolutePath.resolve("target/lstore").toString)
    profile.defaultEngine.properties.get("warehouse") shouldBe None

    // -t duckdb keeps DuckDB, with no warehouse
    val duckdb =
      WvletFlowOption(workFolder = dir.toString, targetDBType = Some("duckdb")).resolveProfile
    duckdb.defaultEngine.`type` shouldBe "duckdb"
    duckdb.defaultEngine.properties.get("lstoreSchemas") shouldBe None
  }

  /** A folder with one flow that compiles, one that doesn't, and a file that can't be parsed */
  private def brokenFlowDir: java.nio.file.Path =
    val dir = Files.createTempDirectory("wvlet-flow-broken")
    Files.writeString(dir.resolve("good.wv"), "flow good = {\n  stage a = from [[1]] as t(x)\n}")
    Files.writeString(
      dir.resolve("bad.wv"),
      "flow bad = {\n  stage a with { retry: 3 } = from [[1]] as t(x)\n}"
    )
    Files.writeString(dir.resolve("unparsed.wv"), "flow unparsed = {\n  stage = from\n}")
    dir

  test("show the compile error of the flow to run") {
    val dir = brokenFlowDir
    List("run", "show").foreach { command =>
      val e = intercept[WvletLangException] {
        WvletMain.main(s"flow ${command} bad -w ${dir}")
      }
      e.statusCode shouldBe StatusCode.SYNTAX_ERROR
      e.getMessage shouldContain "Unknown setting 'retry'"
      e.getMessage shouldContain "bad.wv:2"
    }
    // Which flows a file defines is unknown when it can't be parsed
    val e = intercept[WvletLangException] {
      WvletMain.main(s"flow run unparsed -w ${dir}")
    }
    e.statusCode shouldBe StatusCode.FLOW_NOT_FOUND
    e.getMessage shouldContain "unparsed.wv:2"

    WvletMain.main(s"flow run good -w ${dir}")
    FlowRunRegistry.forWorkEnv(WorkEnv(dir.toString)).list().map(_.state) shouldBe List("success")
  }

  test("show the error of a flow with an unknown activation target") {
    val dir = Files.createTempDirectory("wvlet-flow-target")
    Files.writeString(
      dir.resolve("p.wv"),
      "flow notify = {\n  stage a = from [[1]] as t(x)\n    | activate('emial')\n}"
    )
    val e = intercept[WvletLangException] {
      WvletMain.main(s"flow run notify -w ${dir}")
    }
    e.getMessage shouldContain "No activation target is named 'emial'"
    e.getMessage shouldContain "p.wv:3"
    FlowRunRegistry.forWorkEnv(WorkEnv(dir.toString)).list() shouldBe Nil
  }

  test("run a flow beside one whose activation target the profile doesn't have") {
    val dir = Files.createTempDirectory("wvlet-flow-other-target")
    Files.writeString(
      dir.resolve("p.wv"),
      """flow etl = { stage a = from [[1]] as t(x) }
        |flow notify = { stage a = from [[1]] as t(x) | activate('slack') }
        |""".stripMargin
    )
    WvletMain.main(s"flow run etl -w ${dir}")
    FlowRunRegistry.forWorkEnv(WorkEnv(dir.toString)).list().map(_.flowName) shouldBe List("etl")
  }

  test("list the flows that compile, and fail with the errors of the others") {
    val dir = brokenFlowDir
    val out = java.io.ByteArrayOutputStream()
    val e   = intercept[WvletLangException] {
      Console.withOut(out) {
        WvletMain.main(s"flow list -w ${dir}")
      }
    }
    out.toString shouldContain "good "
    e.statusCode shouldBe StatusCode.COMPILATION_FAILURE
    e.getMessage shouldContain "bad.wv:2"
    e.getMessage shouldContain "unparsed.wv:2"
  }

  test("reject -t together with --profile") {
    val e = intercept[WvletLangException] {
      WvletMain.main(s"flow run SamplePipeline -t wvlet --profile local -w ${flowDir}")
    }
    e.statusCode shouldBe StatusCode.INVALID_ARGUMENT
  }

  test("backfill a scheduled flow with one run per schedule window") {
    // A separate folder: a flow with a schedule: config would keep the plain `flow scheduler`
    // daemon test from exiting immediately
    val dir = Files.createTempDirectory("wvlet-flow-backfill")
    Files.writeString(
      dir.resolve("daily.wv"),
      """flow DailyPipeline with { schedule: cron('0 0 * * *') } = {
        |  stage src = from [['2026-07-01'], ['2026-07-02'], ['2026-07-03']] as t(d)
        |  stage window = from src | where d = run_date
        |}
        |""".stripMargin
    )
    WvletMain.main(
      Array(
        "flow",
        "backfill",
        "DailyPipeline",
        "--from",
        "2026-07-01",
        "--to",
        "2026-07-03",
        "-w",
        dir.toString
      )
    )
    val runs = FlowRunRegistry.forWorkEnv(WorkEnv(dir.toString)).list()
    runs.size shouldBe 3
    runs.forall(_.state == "success") shouldBe true
    // Each window materialized exactly its own date partition
    val zone = java.time.ZoneId.systemDefault()
    runs.flatMap(_.runTimeMillis).sorted shouldBe
      List(1, 2, 3).map(d =>
        java.time.LocalDate.of(2026, 7, d).atStartOfDay(zone).toInstant.toEpochMilli
      )
    runs.flatMap(_.stages.find(_.name == "window")).map(_.rows) shouldBe List.fill(3)(Some(1L))
    runs.forall(_.stages.forall(_.state == "success")) shouldBe true
  }

  test("stop a backfill at a cancelled window") {
    val dir = Files.createTempDirectory("wvlet-flow-backfill-cancel")
    Files.writeString(
      dir.resolve("waiting.wv"),
      """flow WaitingPipeline with { schedule: cron('0 0 * * *') } = {
        |  stage gate with { poll_interval: 20ms } = from [[1]] as t(id) | wait until _.id > 5
        |}
        |""".stripMargin
    )
    val registry  = FlowRunRegistry.forWorkEnv(WorkEnv(dir.toString))
    val canceller = Thread { () =>
      val deadline = System.nanoTime() + 60_000_000_000L
      while registry.list().isEmpty && System.nanoTime() < deadline do
        Thread.sleep(20)
      registry.list().foreach(r => registry.requestCancel(r.runId))
    }
    canceller.start()
    WvletMain.main(
      Array(
        "flow",
        "backfill",
        "WaitingPipeline",
        "--from",
        "2026-07-01",
        "--to",
        "2026-07-03",
        "-w",
        dir.toString
      )
    )
    canceller.join()
    registry.list().map(_.state) shouldBe List("cancelled")
  }

  test("exclude fire times before an intra-minute --from boundary") {
    val dir = Files.createTempDirectory("wvlet-flow-backfill-boundary")
    Files.writeString(
      dir.resolve("daily.wv"),
      """flow BoundaryPipeline with { schedule: cron('0 0 * * *') } = {
        |  stage src = from [[1]] as t(id)
        |}
        |""".stripMargin
    )
    // --from lies 30s after the 07-01 00:00 fire, so only the 07-02 window runs
    WvletMain.main(
      Array(
        "flow",
        "backfill",
        "BoundaryPipeline",
        "--from",
        "2026-07-01T00:00:30",
        "--to",
        "2026-07-02",
        "-w",
        dir.toString
      )
    )
    FlowRunRegistry.forWorkEnv(WorkEnv(dir.toString)).list().size shouldBe 1
  }

  test("sweep runs beyond keep_runs at scheduler startup") {
    val dir = Files.createTempDirectory("wvlet-flow-retention")
    Files.writeString(
      dir.resolve("scheduled.wv"),
      """flow RetainedPipeline with {
        |  schedule: cron('* * * * *')
        |  keep_runs: 1
        |} = {
        |  stage src = from [[1]] as t(id)
        |}
        |""".stripMargin
    )
    val registry = FlowRunRegistry.forWorkEnv(WorkEnv(dir.toString))
    List(("old1", 1000L), ("old2", 2000L)).foreach { (id, at) =>
      registry.save(
        FlowRunRecord(
          id,
          "RetainedPipeline",
          FlowRunRecord.STATE_SUCCESS,
          at,
          Some(at),
          stages = List(StageRunRecord("src", "success", 1))
        )
      )
    }

    WvletMain.main(s"flow scheduler --once -w ${dir}")

    // The startup sweep kept only the latest seeded run; --once then recorded one new run
    val runs = registry.list().map(_.runId)
    runs.contains("old1") shouldBe false
    runs.contains("old2") shouldBe true
    runs.size shouldBe 2
  }

  test("run the other flows when a file has a bad schedule") {
    val dir = Files.createTempDirectory("wvlet-flow-bad-schedule")
    def flow(name: String, cron: String): Unit = Files.writeString(
      dir.resolve(s"${name}.wv"),
      s"flow ${name} with { schedule: cron('${cron}') } = {\n  stage src = from [[1]] as t(id)\n}"
    )
    flow("BadCron", "nope")
    flow("NeverFires", "0 0 30 2 *")
    flow("EveryMinute", "* * * * *")
    WvletMain.main(s"flow scheduler --once -w ${dir}")
    val runs = FlowRunRegistry.forWorkEnv(WorkEnv(dir.toString)).list()
    runs.map(_.flowName) shouldBe List("EveryMinute")
  }

  test("reject an unparseable --retention argument") {
    val e = intercept[WvletLangException] {
      WvletMain.main(s"flow scheduler --once --retention forever -w ${flowDir}")
    }
    e.statusCode shouldBe StatusCode.INVALID_ARGUMENT
  }

  test("reject backfill of a flow without a schedule") {
    val e = intercept[WvletLangException] {
      WvletMain.main(
        Array("flow", "backfill", "SamplePipeline", "--from", "2026-07-01", "-w", flowDir)
      )
    }
    e.statusCode shouldBe StatusCode.INVALID_ARGUMENT
    e.getMessage shouldContain "schedule"
  }

  test("reject a flow argument that is not a plain flow call") {
    val e = intercept[WvletLangException] {
      WvletMain.main(
        Array("flow", "run", "ParamPipeline(target_name = 'a') | select 1", "-w", flowDir)
      )
    }
    e.statusCode shouldBe StatusCode.INVALID_ARGUMENT
  }

  test("list and show flow run sessions") {
    WvletMain.main(s"flow run SamplePipeline -w ${flowDir}")
    WvletMain.main(s"flow session list -w ${flowDir}")

    val runs = FlowRunRegistry.forWorkEnv(WorkEnv(flowDir)).list()
    runs.nonEmpty shouldBe true
    runs.head.flowName shouldBe "SamplePipeline"
    WvletMain.main(s"flow session show ${runs.head.runId} -w ${flowDir}")
  }

  /** The output of `flow session show` for a run with the given stages */
  private def showSession(
      stages: List[StageRunRecord],
      state: String = FlowRunRecord.STATE_RUNNING,
      leaseMillis: Long = 600000L
  ): String =
    val registry = FlowRunRegistry.forWorkEnv(WorkEnv(flowDir))
    val now      = System.currentTimeMillis()
    registry.save(
      FlowRunRecord(
        "metricsrun",
        "SamplePipeline",
        state,
        now - 600000,
        stages = stages,
        leaseExpiresAtMillis = Some(now + leaseMillis)
      )
    )
    try
      val out = java.io.ByteArrayOutputStream()
      Console.withOut(out) {
        WvletMain.main(s"flow session show metricsrun -w ${flowDir}")
      }
      out.toString
    finally
      registry.delete("metricsrun")

  private def stageLine(output: String, stage: String): String = output
    .linesIterator
    .find(_.trim.startsWith(s"stage ${stage} "))
    .getOrElse(fail(s"No line of stage ${stage} in:\n${output}"))

  test("show recorded stage durations and row counts") {
    def finished(name: String, millis: Long, rows: Option[Long]) = StageRunRecord(
      name,
      "success",
      1,
      startedAtMillis = Some(1000L),
      finishedAtMillis = Some(1000L + millis),
      rows = rows
    )
    val out = showSession(
      List(
        finished("quick", 850L, Some(1500000L)),
        finished("empty", 59999L, Some(0L)),
        finished("uncounted", 245000L, None),
        finished("hours", 3725000L, Some(7L)),
        finished("broken", 1000L, None).copy(state = "failed", error = Some("boom"))
      ),
      state = FlowRunRecord.STATE_FAILED
    )
    def tail(stage: String) = stageLine(out, stage).replaceFirst(".*attempts: ", "")
    tail("quick") shouldBe "1  duration: 850ms  rows: 1,500,000"
    tail("empty") shouldBe "1  duration: 59.9s  rows: 0"
    // A missing count is unknown, not 0
    tail("uncounted") shouldBe "1  duration: 4m05s"
    tail("hours") shouldBe "1  duration: 1h02m  rows: 7"
    tail("broken") shouldBe "1  duration: 1.0s - boom"
  }

  test("show runs recorded without stage times and row counts") {
    val out = showSession(
      List(StageRunRecord("src", "success", 1), StageRunRecord("out", "failed", 2, Some("boom"))),
      state = FlowRunRecord.STATE_FAILED
    )
    stageLine(out, "src") shouldBe f"  stage ${"src"}%-24s ${"success"}%-14s attempts: 1"
    stageLine(out, "out") shouldBe f"  stage ${"out"}%-24s ${"failed"}%-14s attempts: 2 - boom"
  }

  test("show the elapsed time of unfinished stages only while the run is alive") {
    val start  = System.currentTimeMillis() - 72000
    val stages = List(
      StageRunRecord("active", "running", 1, startedAtMillis = Some(start)),
      StageRunRecord("again", "retrying", 2, startedAtMillis = Some(start)),
      StageRunRecord("sensor", "running", 1, None, None, Some(start), None, Some(start)),
      StageRunRecord("later", "pending", 0)
    )
    val alive = showSession(stages)
    stageLine(alive, "active") shouldContain "elapsed: 1m1"
    stageLine(alive, "again") shouldContain "elapsed: 1m1"
    stageLine(alive, "sensor").matches(".*elapsed: 1m1\\ds \\[waiting for 1m1\\ds\\]") shouldBe true
    stageLine(alive, "later").endsWith("attempts: 0") shouldBe true
    alive.contains("duration:") shouldBe false
    alive.contains("(stale)") shouldBe false

    // Nobody knows when the stages of a crashed or finished run stopped
    val stale = showSession(stages, leaseMillis = -30000L)
    stale shouldContain "running (stale)"
    stale.contains("elapsed:") shouldBe false
    showSession(stages, state = FlowRunRecord.STATE_CANCELLED).contains("elapsed:") shouldBe false
  }

  test("report an error for an unknown session sub command") {
    val e = intercept[WvletLangException] {
      WvletMain.main(s"flow session frobnicate -w ${flowDir}")
    }
    e.statusCode shouldBe StatusCode.INVALID_ARGUMENT
  }

  test("report an error when cancelling an unknown run") {
    val e = intercept[WvletLangException] {
      WvletMain.main(s"flow session cancel nosuchrun -w ${flowDir}")
    }
    e.statusCode shouldBe StatusCode.INVALID_ARGUMENT
  }

  test("report the terminal state when cancelling a finished run") {
    WvletMain.main(s"flow run SamplePipeline -w ${flowDir}")
    val run = lastRunOf("SamplePipeline")
    // Cancelling an already-finished run reports its state without failing
    captureStdout {
      WvletMain.main(s"flow session cancel ${run.runId} -w ${flowDir}")
    } shouldContain s"Run ${run.runId} is already success"
    lastRunOf("SamplePipeline") shouldBe run
  }

  test("resume a failed flow run from the CLI") {
    WvletMain.main(s"flow run FallbackPipeline -w ${flowDir}")
    val registry = FlowRunRegistry.forWorkEnv(WorkEnv(flowDir))
    val failed   =
      registry.list().find(r => r.flowName == "FallbackPipeline" && r.state == "failed").get
    // The primary stage fails again on resume, but the resume path completes and updates
    // the same run record
    WvletMain.main(s"flow session resume ${failed.runId} -w ${flowDir}")
    registry.get(failed.runId).get.state shouldBe "failed"
  }

  test("resume a parameterized flow run re-binding its recorded arguments") {
    WvletMain.main(Array("flow", "run", "ParamFailPipeline(target_name = 'a')", "-w", flowDir))
    val registry = FlowRunRegistry.forWorkEnv(WorkEnv(flowDir))
    val failed   =
      registry.list().find(r => r.flowName == "ParamFailPipeline" && r.state == "failed").get
    failed.args shouldBe Map("target_name" -> "'a'")
    failed.flowCallForm shouldBe "ParamFailPipeline(target_name = 'a')"
    // Resume passes no arguments: the recorded ones are re-bound instead of failing with
    // a missing-parameter error. The broken stage fails again, which is fine here
    WvletMain.main(s"flow session resume ${failed.runId} -w ${flowDir}")
    val resumed = registry.get(failed.runId).get
    resumed.state shouldBe "failed"
    resumed.args shouldBe Map("target_name" -> "'a'")
  }

  test("reject resuming a run that never failed") {
    WvletMain.main(s"flow run SamplePipeline -w ${flowDir}")
    val succeeded =
      FlowRunRegistry
        .forWorkEnv(WorkEnv(flowDir))
        .list()
        .find(r => r.flowName == "SamplePipeline" && r.state == "success")
        .get
    // Resuming a successful run is a no-op message, not an error
    captureStdout {
      WvletMain.main(s"flow session resume ${succeeded.runId} -w ${flowDir}")
    } shouldContain "already succeeded; nothing to resume"
    lastRunOf("SamplePipeline") shouldBe succeeded
  }

  test("clean terminal flow run records") {
    WvletMain.main(s"flow run SamplePipeline -w ${flowDir}")
    val engine = WvletFlowOption(workFolder = flowDir).resolveProfile.defaultEngine
    def stageTables(): List[String] =
      wvlet
        .lang
        .runner
        .engine
        .WvletEngineSession(engine, flowDir)
        .tableNames
        .filter(_.contains("__wv_flow_"))
        .toList
    stageTables() shouldNotBe Nil
    WvletMain.main(s"flow session clean -w ${flowDir}")
    FlowRunRegistry.forWorkEnv(WorkEnv(flowDir)).list() shouldBe Nil
    // Cleaning drops the run's stage tables from the L-Store database
    stageTables() shouldBe Nil
  }

  test("clean stale running records with --stale") {
    val registry = FlowRunRegistry.forWorkEnv(WorkEnv(flowDir))
    val now      = System.currentTimeMillis()
    // A crashed process left this record running with an expired lease; another run is live
    registry.save(
      FlowRunRecord(
        "stalerun",
        "SamplePipeline",
        FlowRunRecord.STATE_RUNNING,
        now - 60000,
        leaseExpiresAtMillis = Some(now - 30000)
      )
    )
    registry.save(
      FlowRunRecord(
        "liverun",
        "SamplePipeline",
        FlowRunRecord.STATE_RUNNING,
        now,
        leaseExpiresAtMillis = Some(now + 60000)
      )
    )

    // Plain clean keeps both running records
    WvletMain.main(s"flow session clean -w ${flowDir}")
    registry.get("stalerun").isDefined shouldBe true

    // clean --stale removes the crashed run but keeps the live one
    WvletMain.main(s"flow session clean --stale -w ${flowDir}")
    registry.get("stalerun") shouldBe None
    registry.get("liverun").isDefined shouldBe true
    registry.delete("liverun")
  }

  test("resume a stale running record as a crashed run") {
    val registry = FlowRunRegistry.forWorkEnv(WorkEnv(flowDir))
    val now      = System.currentTimeMillis()
    registry.save(
      FlowRunRecord(
        "crashedrun",
        "SamplePipeline",
        FlowRunRecord.STATE_RUNNING,
        now - 60000,
        stages = List(StageRunRecord("src", "running", 1)),
        leaseExpiresAtMillis = Some(now - 30000)
      )
    )
    try
      // Nobody reads this request any more
      WvletMain.main(s"flow session cancel crashedrun -w ${flowDir}")
      // A running record with an expired lease belongs to a dead process, so resume is allowed
      WvletMain.main(s"flow session resume crashedrun -w ${flowDir}")
      registry.get("crashedrun").get.state shouldBe FlowRunRecord.STATE_SUCCESS
    finally
      registry.delete("crashedrun")
  }

  test("reject resuming a run that is still running with a live lease") {
    val registry = FlowRunRegistry.forWorkEnv(WorkEnv(flowDir))
    val now      = System.currentTimeMillis()
    registry.save(
      FlowRunRecord(
        "activerun",
        "SamplePipeline",
        FlowRunRecord.STATE_RUNNING,
        now,
        leaseExpiresAtMillis = Some(now + 60000)
      )
    )
    try
      val e = intercept[WvletLangException] {
        WvletMain.main(s"flow session resume activerun -w ${flowDir}")
      }
      e.statusCode shouldBe StatusCode.INVALID_ARGUMENT
    finally
      registry.delete("activerun")
  }

  test("run a flow and inspect sessions with the SQLite run store") {
    import wvlet.lang.runner.FlowRunStore
    WvletMain.main(s"flow run SamplePipeline -w ${flowDir} --run-store sqlite")
    WvletMain.main(s"flow session list -w ${flowDir} --run-store sqlite")
    val store = FlowRunStore.ofType(FlowRunStore.STORE_TYPE_SQLITE, WorkEnv(flowDir))
    try
      val runs = store.list()
      runs.nonEmpty shouldBe true
      runs.head.flowName shouldBe "SamplePipeline"
      WvletMain.main(s"flow session show ${runs.head.runId} -w ${flowDir} --run-store sqlite")
    finally
      store.close()
  }

  test("report when no scheduled flows exist for the scheduler") {
    // The working folder has no flows with a schedule: config, so the daemon exits immediately
    captureStdout(WvletMain.main(s"flow scheduler -w ${flowDir}")) shouldContain
      "No flows with a schedule: config were found"
  }

  test("evaluate schedules once and exit with scheduler --once") {
    val dir = Files.createTempDirectory("wvlet-flow-sched-once")
    Files.writeString(
      dir.resolve("scheduled.wv"),
      """flow EveryMinutePipeline with {
        |  schedule: cron('* * * * *')
        |} = {
        |  stage src = from [[1]] as t(id)
        |}
        |""".stripMargin
    )
    // The cron expression matches every minute, so a single evaluation triggers one run
    WvletMain.main(s"flow scheduler --once -w ${dir}")
    val runs = FlowRunRegistry.forWorkEnv(WorkEnv(dir.toString)).list()
    runs.map(_.flowName) shouldBe List("EveryMinutePipeline")
    runs.head.state shouldBe "success"
  }

  test("fail scheduler --once when a run fails, or can't start") {
    val dir = Files.createTempDirectory("wvlet-flow-sched-fails")
    Files.writeString(
      dir.resolve("scheduled.wv"),
      """flow Broken with { schedule: cron('* * * * *') } = {
        |  stage src = from [[1]] as t(id) cross join nonexistent_table_xyz
        |}
        |flow NeedsArgument(day: string) with { schedule: cron('* * * * *') } = {
        |  stage src = from [[1]] as t(id) where day = 'x'
        |}
        |flow Works with { schedule: cron('* * * * *') } = {
        |  stage src = from [[1]] as t(id)
        |}
        |""".stripMargin
    )
    val e = intercept[WvletLangException](WvletMain.main(s"flow scheduler --once -w ${dir}"))
    e.statusCode shouldBe StatusCode.TASK_FAILED
    e.getMessage shouldContain "2 scheduled"
    FlowRunRegistry
      .forWorkEnv(WorkEnv(dir.toString))
      .list()
      .map(r => r.flowName -> r.state)
      .toMap shouldBe Map("Broken" -> "failed", "Works" -> "success")
  }

  test("go on looking for changed files after an error") {
    var files: () => Map[String, Long] = () => Map("a.wv" -> 1L)
    var reloads                        = 0
    var onChange: () => Unit           = () => reloads += 1
    val changes                        = SourceChanges(() => files(), () => onChange())
    changes.poll()
    reloads shouldBe 0
    // A file that disappears while the folder is read
    files = () => throw java.io.UncheckedIOException(java.nio.file.NoSuchFileException("b.wv"))
    changes.poll()
    files = () => Map("a.wv" -> 1L)
    changes.poll()
    reloads shouldBe 0
    files = () => Map("a.wv" -> 2L)
    changes.poll()
    reloads shouldBe 1
    onChange = () => throw IllegalStateException("can't compile")
    files = () => Map("a.wv" -> 3L)
    changes.poll()
    onChange = () => reloads += 1
    files = () => Map("a.wv" -> 4L)
    changes.poll()
    reloads shouldBe 2
  }

  test("trigger a missed schedule with scheduler --catchup") {
    val dir = Files.createTempDirectory("wvlet-flow-sched-catchup")
    Files.writeString(
      dir.resolve("scheduled.wv"),
      """flow YearlyPipeline with {
        |  schedule: cron('0 0 1 1 *')
        |} = {
        |  stage src = from [[1]] as t(id)
        |}
        |""".stripMargin
    )
    // No run of the flow is recorded, so the most recent Jan 1 fire counts as missed
    WvletMain.main(s"flow scheduler --once --catchup -w ${dir}")
    val runs = FlowRunRegistry.forWorkEnv(WorkEnv(dir.toString)).list()
    runs.map(_.flowName).distinct shouldBe List("YearlyPipeline")
    runs.map(_.state).distinct shouldBe List("success")
  }

  test("report an error for an unknown flow name") {
    val e = intercept[WvletLangException] {
      WvletMain.main(s"flow run NoSuchFlow -w ${flowDir}")
    }
    e.statusCode shouldBe StatusCode.FLOW_NOT_FOUND
  }

end WvletFlowCommandTest
