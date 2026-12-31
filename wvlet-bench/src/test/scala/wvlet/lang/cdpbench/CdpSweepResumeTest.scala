/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package wvlet.lang.cdpbench

import wvlet.lang.api.WvletLangException
import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.Paths

/** A sweep cell stopped and continued measures the same as an uninterrupted one */
class CdpSweepResumeTest extends UniTest:

  private def progress(strategies: Seq[String], secs: (Int, Seq[Double])*): CdpCellProgress =
    CdpCellProgress(
      secs.flatMap { (epoch, s) =>
        (strategies.map(Some(_)) :+ None).zip(s).map((n, sec) => CdpSweepUnit(epoch, n) -> sec)
      }
    )

  test("start an epoch only when all of it fits in the budget") {
    val names                                 = Seq("L0", "L1")
    val units                                 = CdpSweepUnit.all(names, 3)
    var elapsed                               = 0.0
    def budget(limit: Double): CdpSweepBudget =
      val b = CdpSweepBudget(Some(limit), () => elapsed)
      b.finishedUnit()
      b
    units.take(4) shouldBe
      Seq(
        CdpSweepUnit(0, Some("L0")),
        CdpSweepUnit(0, Some("L1")),
        CdpSweepUnit(1, Some("L0")),
        CdpSweepUnit(1, Some("L1"))
      )
    // Init takes 20 s and 30 s, an epoch 10 s, 5 s, and 1 s for its check
    val p = progress(names, 0 -> Seq(20.0, 30.0), 1 -> Seq(10.0, 5.0, 1.0))
    elapsed = 80
    budget(96).allows(units.drop(5), p) shouldBe true
    budget(95).allows(units.drop(5), p) shouldBe false
    // An epoch that has begun goes on while its next unit fits
    val begun = p.add(CdpSweepUnit(2, Some("L0")), 10)
    budget(85).allows(units.drop(6), begun) shouldBe true
    budget(84).allows(units.drop(6), begun) shouldBe false
    // An epoch longer than the whole budget runs strategy by strategy
    elapsed = 2
    budget(12).allows(units.drop(5), p) shouldBe true
    // The first unit of a process always starts
    elapsed = 100
    CdpSweepBudget(Some(1), () => elapsed).allows(units.drop(5), p) shouldBe true
    CdpSweepBudget.unlimited.allows(units, CdpCellProgress()) shouldBe true
    // An epoch 1 expects the previous cell's epoch times, not its strategy's shorter init
    val inits = progress(names, 0 -> Seq(1.0, 1.0))
    elapsed = 80
    budget(96).allows(units.drop(2), inits, prior = p) shouldBe true
    budget(95).allows(units.drop(2), inits, prior = p) shouldBe false
    budget(82).allows(units.drop(2), inits) shouldBe true
    budget(81).allows(units.drop(2), inits) shouldBe false
    elapsed = 100
    // A new cell expects the previous cell's times
    budget(129).allows(units, CdpCellProgress(), prior = p) shouldBe false
    budget(130).allows(units, CdpCellProgress(), prior = p) shouldBe true
  }

  test("leave the epochs a restarted process began with out of the steady times") {
    CdpBenchSweep.steadyEpochs(2 to 5, Nil) shouldBe Seq(2, 3, 4, 5)
    CdpBenchSweep.steadyEpochs(2 to 5, Seq(1, 3)) shouldBe Seq(2, 4, 5)
    CdpBenchSweep.steadyEpochs(2 to 3, Seq(2, 3)) shouldBe Seq(2, 3)

    val steps =
      for
        s <- Seq("L0", "L1")
        e <- 1 to 4
      yield CdpStepMetric(
        s,
        e,
        "journey",
        "executed",
        0,
        if e == 3 then
          900
        else
          100
        ,
        "",
        0,
        // The process stopped after L0's epoch 3
        afterRestart = e == 3 && s == "L1"
      )
    val run  = CdpBenchArm.tinyRun.withEpochs(4)
    val cell = CdpSweepCell(run, 1, steps, Nil, Nil)
    Seq("L0", "L1").foreach { s =>
      val c = CdpBenchSweep.costs(cell, s)("epoch")
      c.steadyMs shouldBe Some(100.0)
      c.steadyEpochMs shouldBe IndexedSeq(100.0, 100.0)
    }
    val costs = CdpJobReport.costs(steps, Nil)
    costs.filter(_.afterRestart).map(c => (c.strategy, c.epoch)).distinct shouldBe Seq("L1" -> 3)
    CdpJobReport.markdown(Seq("L0", "L1"), costs, Nil) shouldContain "| overhead | 100 | 100 |"
  }

  test("take segment scaling times from the steady epochs, not from epoch 1") {
    // Epoch 1 backfills, and here it is the only epoch that doesn't follow a restart
    def segmentation(epochs: Int): Double =
      val steps = (1 to epochs).map(e =>
        CdpStepMetric("L1", e, "prep", "executed", 0, 0, "", 0, afterRestart = e > 1)
      )
      val flows = (1 to epochs).map(e =>
        CdpFlowMetric(
          "L1",
          e,
          "prep",
          "cdp_audiences_evaluate",
          if e == 1 then
            900
          else
            100
          ,
          Nil
        )
      )
      val run = CdpBenchArm.tinyRun.withEpochs(epochs)
      CdpSegmentScaling.rows("f", CdpSweepCell(run, 1, steps, flows, Nil)).head.segmentationMs
    segmentation(3) shouldBe 100.0
    segmentation(1) shouldBe 900.0
  }

  test("mark the first epoch that each strategy runs after a restart") {
    val units = CdpSweepUnit.all(Seq("L0", "L1"), 4)
    // The last process stopped in epoch 3, between the two strategies
    val left = units.dropWhile(_ != CdpSweepUnit(3, Some("L1")))
    Seq("L0", "L1").map(CdpSweepUnit.restartEpoch(left, _)) shouldBe Seq(Some(4), Some(3))
    // Or in the last epoch, which leaves L0 none
    val last = units.dropWhile(_ != CdpSweepUnit(4, Some("L1")))
    CdpSweepUnit.restartEpoch(last, "L0") shouldBe None
  }

  test("refuse to continue a cell with other parameters, strategies, or build") {
    val dir  = Files.createTempDirectory("cdp-cell")
    val id   = CdpCellIdentity.of(CdpBenchArm.tinyRun, Seq(CdpStrategy.L0, CdpStrategy.L1))
    val done = progress(Seq("L0", "L1"), 0 -> Seq(1.0, 2.0))
    CdpCellStore(dir, id).progress shouldBe CdpCellProgress()
    CdpCellStore(dir, id).saveProgress(done)
    CdpCellStore(dir, id).progress shouldBe done
    def message(other: CdpCellIdentity): String =
      intercept[WvletLangException] {
        CdpCellStore(dir, other).progress
      }.getMessage
    message(id.copy(run = id.run.withEpochs(3))) shouldContain "another run parameters"
    message(id.copy(strategies = Seq("L0"))) shouldContain "another strategies"
    message(id.copy(build = "other")) shouldContain "another build"
    message(id.copy(flows = id.flows + 1)) shouldContain "another flow files"
  }

  /** Run a cell in processes of one unit each; returns the cell and the number of processes */
  private def runInChunks(
      runId: String,
      run: CdpRun,
      strategies: Seq[CdpStrategy]
  ): (CdpSweepCell, Int) =
    var chunks                     = 0
    var cell: Option[CdpSweepCell] = None
    while cell.isEmpty do
      cell = CdpSweepCellRun.run(
        runId,
        run,
        strategies,
        keep = true,
        resumable = true,
        CdpSweepBudget.startingNow(Some(0)),
        CdpCellProgress(),
        info(_)
      )
      chunks += 1
      // Every process finishes a unit, or this would never end
      (chunks <= CdpSweepUnit.all(strategies.map(_.name), run.epochs).size) shouldBe true
      // As a killed process would, leave databases that are ahead of the stored units
      if cell.isEmpty then
        strategies.foreach { s =>
          val db = Paths.get(CdpBenchArm.newDbPath(runId, s.name))
          Files.createDirectories(db.resolve("log"))
          Files.writeString(db.resolve("log").resolve("99999999999999999999"), "not a batch")
        }
        // And the states of a check that isn't recorded as finished
        val dir      = Paths.get("target", "cdp-bench", runId)
        val progress = CdpCellStore(dir, CdpCellIdentity.of(run, strategies)).progress
        for
          s     <- strategies.filter(_.lazyStats)
          epoch <- progress.lastEpoch(s.name)
          if !progress.checked(epoch)
        do
          Files.writeString(
            dir
              .resolve("checkpoint")
              .resolve(s.name)
              .resolve(epoch.toString)
              .resolve(CdpCellStore.CheckedState),
            "not a state"
          )
    end while
    (cell.get, chunks)

  end runInChunks

  private def checkSameCell(run: CdpRun, strategies: Seq[CdpStrategy]): Unit =
    val id     = s"resume-${System.nanoTime()}"
    val expect =
      CdpSweepCellRun
        .run(
          s"${id}/whole",
          run,
          strategies,
          keep = true,
          resumable = false,
          CdpSweepBudget.unlimited,
          CdpCellProgress(),
          info(_)
        )
        .get
    val (cell, chunks) = runInChunks(s"${id}/chunks", run, strategies)
    chunks shouldBe CdpSweepUnit.all(strategies.map(_.name), run.epochs).size

    // The same metric rows, up to the measured times: every file has the same key columns
    def rows(cellName: String, file: String): Seq[Map[String, String]] =
      val path = Paths.get("target", "cdp-bench", id, cellName, file)
      if !Files.exists(path) then
        Nil
      else
        val lines  = Files.readString(path).linesIterator.toSeq
        val header = lines.head.split("\t", -1).toSeq
        lines.tail.map(l => header.zip(l.split("\t", -1)).toMap)
    Seq(
      "metrics.tsv"      -> Seq("strategy", "epoch", "step", "status", "db_version"),
      "flows.tsv"        -> Seq("strategy", "epoch", "step", "flow", "stage", "state", "rows"),
      "jobs.tsv"         -> Seq("strategy", "epoch", "job"),
      "models.tsv"       -> Seq("strategy", "epoch", "model", "table", "action"),
      "freshness.tsv"    -> Seq("strategy", "epoch", "stage", "events", "intents"),
      "segment_cost.tsv" -> Seq("strategy", "epoch", "segment", "query_chars", "plan_nodes"),
      "rule_churn.tsv"   -> Seq("strategy", "epoch", "adds", "edits", "retires", "live", "rebuilt"),
      "probes.tsv"       -> Seq("strategy", "epoch", "session", "probe", "kind", "detail", "rows"),
      "state.tsv"        ->
        Seq(
          "strategy",
          "epoch",
          "arrivals",
          "accepted",
          "events",
          "db_version",
          "db_files",
          "unify_vertices",
          "unify_edges",
          "unify_components",
          "unify_incremental",
          "canonical_changed",
          "persistent_changed",
          "scope_profiles",
          "reference_added"
        ),
      "maintenance.tsv" ->
        Seq(
          "strategy",
          "epoch",
          "step",
          "table",
          "refresh_action",
          "rows_inserted",
          "rows_deleted",
          "rows_carried",
          "rows_total",
          "versions"
        )
    ).foreach { (file, columns) =>
      val Seq(want, got) = Seq("whole", "chunks").map(rows(_, file).map(r => columns.map(r)))
      if got != want then
        fail(s"${file}: ${got.diff(want).take(3)} instead of ${want.diff(got).take(3)}")
    }

    // The same tables
    def tables(cellName: String, s: CdpStrategy): Map[String, (Long, String)] =
      val arm = CdpBenchArm(s, CdpBenchArm.newDbPath(s"${id}/${cellName}", s.name), run, "check")
      try
        arm.execute(s"import database '${Paths.get(arm.dbPath).toAbsolutePath}' as cdp")
        CdpChecks.outputColumns.map((t, columns) => t -> arm.fingerprint(t, columns)).toMap
      finally
        arm.close()
    strategies.foreach(s => tables("chunks", s) shouldBe tables("whole", s))

    // Every process but the first began with a restart; the first ran the first strategy's init
    val firstRestarted =
      if strategies.size > 1 then
        0
      else
        1
    cell.restartEpochs.sorted shouldBe (firstRestarted to run.epochs)
    expect.restartEpochs shouldBe Nil
    cell.progress.done.map(_._1) shouldBe expect.progress.done.map(_._1)
    // A finished cell isn't run again
    CdpSweepCellRun.run(
      s"${id}/chunks",
      run,
      strategies,
      keep = true,
      resumable = true,
      CdpSweepBudget.startingNow(Some(0)),
      CdpCellProgress(),
      info(_)
    ) shouldBe Some(cell)

  end checkSameCell

  test("give the same tables and metric rows when every unit runs in its own process") {
    checkSameCell(CdpBenchArm.tinyRun.withEpochs(1), Seq(CdpStrategy.L0))
  }

  test("keep the lazy statistics of an epoch whose check was the last unit of its process") {
    checkSameCell(
      CdpBenchArm.tinyRun.withEpochs(2),
      CdpStrategy.selectable.filter(s => s == CdpStrategy.reference || s.lazyStats)
    )
  }

  test("continue every strategy with rule churn and concurrent probes") {
    CdpBenchArm.requireFullTests(ignore)
    val dir: Path = Paths.get("target", "cdp-bench-gen-test", s"resume-${System.nanoTime()}")
    Files.createDirectories(dir.getParent)
    CdpDataset.write(CdpBenchSweep.ciParams, dir)
    val sec = 12 * 3600L
    val run = CdpBenchArm
      .generatedRun(dir, sec, sec, sec)
      .withEpochs(3)
      .withAudiences(12)
      .withRuleChurn(CdpRuleChurn.agent)
      .withProbes(true)
      .withProbeTarget("concurrent")
    checkSameCell(run, CdpStrategy.selectable)
  }

end CdpSweepResumeTest
