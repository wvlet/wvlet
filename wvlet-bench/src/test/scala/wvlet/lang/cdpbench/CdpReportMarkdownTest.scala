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
import java.nio.file.Paths

/** The markdown reports a reader opens first: `cdp-bench run`'s summary, and the sweep reports */
class CdpReportMarkdownTest extends UniTest:
  import CdpBenchArm.*

  private def metric(s: String, epoch: Int, step: String, ms: Double) = CdpStepMetric(
    s,
    epoch,
    step,
    "executed",
    0,
    ms,
    "db",
    1
  )

  test("summarize a run: what the CDP did, its audiences, and each step's cost") {
    val epochs = Seq(
      CdpRunEpoch(1, 100, Map("events_total" -> 12L, "audience_cart" -> 2L)),
      CdpRunEpoch(
        2,
        200,
        Map(
          "events_total"          -> 15L,
          "waiting"               -> 3L,
          "audience_cart"         -> 1L,
          "audience_entered_cart" -> 2L,
          "audience_exited_cart"  -> 1L
        )
      )
    )
    val metrics = Seq(
      metric("L0", 0, "init", 50),
      metric("L0", 1, "prep", 10),
      metric("L0", 1, "journey", 3),
      metric("L0", 1, "statistics", 2),
      metric("B", 1, "prep", 7)
    )
    val md =
      CdpBenchRun.summary(
        tinyRun.withEpochs(2),
        Seq("L0", "B"),
        metrics,
        epochs,
        Paths.get("target", "cdp-bench", "run-x")
      )(wallSec = 1, checked = Nil)
    md.shouldContain("B isn't checked")
    md.shouldContain("| 2 | 1970-01-01 00:03 | 15 | 0 | 0 | 3 | 0 | 0 | 0 |")
    // Members at the last epoch; entries and exits over the run
    md.shouldContain("| cart | 1 | 2 | 1 |")
    md.shouldContain("| init | 50 | 0 | 0 | 0 |")
    // The journey column adds the statistics step
    md.shouldContain("| 1 | 10 | 5 | 7 | 0 |")
    md.shouldContain("import database 'target/cdp-bench/run-x/L0' as cdp")
  }

  test("report each job's cost per strategy and where B differs from L0") {
    def flow(s: String, epoch: Int, step: String, name: String, ms: Long) = CdpFlowMetric(
      s,
      epoch,
      step,
      name,
      ms,
      Nil
    )
    val steps =
      Seq(1, 2, 3).flatMap(e =>
        Seq(
          metric("B", e, "prep", 100),
          metric("B", e, "journey", 30),
          metric("B", e, "statistics", 9)
        )
      ) :+ metric("B", 1, "offer", 500)
    val flows = Seq(1, 2, 3).flatMap(e =>
      Seq(
        flow("B", e, "prep", "cdp_erasure", 1),
        flow("B", e, "prep", "cdp_events_full", 4),
        flow("B", e, "prep", "cdp_unify_pass", 10L * e),
        flow("B", e, "prep", "cdp_activities_full", 3),
        flow("B", e, "prep", "cdp_attributes_full", 2),
        flow("B", e, "prep", "cdp_product_catalog_full", 5),
        flow("B", e, "prep", "segment_queries", 20),
        flow("B", e, "prep", "cdp_progress", 1),
        flow("B", e, "journey", "cdp_journey_tick", 15),
        flow("B", e, "journey", "cdp_stats", 6)
      )
    )
    val costs = CdpJobReport.costs(steps, flows)
    costs.filter(_.epoch == 1).map(c => c.job -> c.ms) shouldBe
      Seq(
        "ingestion"      -> 5.0,
        "unification"    -> 10.0,
        "audience build" -> 5.0,
        "segmentation"   -> 25.0,
        "statistics"     -> 15.0,
        "journey"        -> 15.0,
        // 130 ms of prep and journey, less the 66 ms of their flows
        "overhead" -> 64.0
      )
    val found = Seq(
      CdpJobFinding(1, "unification", "identity_map", 10, 11, Some(1), Some(2)),
      CdpJobFinding(2, "unification", "identity_map", 10, 10, Some(0), Some(0)),
      CdpJobFinding(2, "segmentation", "audience_members", 7, 7, Some(0), Some(0)),
      CdpJobFinding(2, "ingestion", "events", 2000000, 2000001, None, None)
    )
    val md = CdpJobReport.markdown(Seq("B"), costs, found)
    // The median of the epochs after the first
    md.shouldContain("| unification | 25 |")
    md.shouldContain("| unification | identity_map | 1 | 1 | 2 |")
    md.shouldContain("| segmentation | none | 0 | 0 | 0 |")
    // Too large to count its rows, but reported as different
    md.shouldContain("| ingestion | events | 1 | 0+ | 0+ |")
    md.shouldContain("| journey | not compared | 0 | 0 | 0 |")
  }

  test("merge the per-job costs of sweeps at several intervals and scales") {
    def cell(sf: Double, interval: Long, unify: Map[String, Long], restarted: Set[Int]) =
      val run   = tinyRun.withIntervalSec(interval).withEpochs(3)
      val steps =
        for
          s <- unify.keys.toSeq.sorted
          e <- 1 to 3
        yield metric(s, e, "prep", unify(s) + 10.0).copy(afterRestart = restarted(e))
      val flows =
        for
          (s, ms) <- unify.toSeq
          e       <- 1 to 3
        yield CdpFlowMetric(
          s,
          e,
          "prep",
          "cdp_unify_pass",
          // A restart makes an epoch slow
          if restarted(e) then
            ms * 9
          else
            ms
          ,
          Nil
        )
      // A tenth of the events in state per day of interval
      val states = (1 to 3).map(e =>
        CdpStateMetric("L0", e, 0, interval / 86400 * 100, 1000, 0, 0, 0, 0)
      )
      CdpJobCells.rows(CdpGenParams(sf), CdpSweepCell(run, 1, steps, flows, states))
    val dirs = Seq(
      "a" -> (
        cell(1, 86400, Map("L0" -> 100L, "L1" -> 50L, "B" -> 200L), Set(3)) ++
          cell(1, 4 * 86400, Map("L0" -> 100L, "L1" -> 150L, "B" -> 200L), Set.empty)
      ),
      "b" -> cell(10, 86400, Map("L0" -> 1000L, "L1" -> 100L), Set(2, 3))
    ).map { (name, rows) =>
      val dir = Paths.get("target", "cdp-bench", s"job-cells-${System.nanoTime()}-${name}")
      CdpJobCells.write(dir, rows)
      CdpJobCells.read(dir.resolve(CdpJobCells.fileName)) shouldBe rows
      dir.toString
    }
    val report = CdpBenchSweep.report(dirs, info(_))
    val md     = Files.readString(report)
    // Epoch 3 of the 24h cell follows a restart, so only epoch 2 counts
    md.shouldContain("| 24h | 10% | unification | 100 | 50 (0.50) | 200 (2.00) |")
    md.shouldContain("| 96h | 40% | unification | 100 | 150 (1.50) | 200 (2.00) |")
    // The ratio reaches 1 halfway between 10% and 40% on the log scale
    md.shouldContain("| unification | 20% | <= 10% |")
    // Every steady epoch at sf10 follows a restart
    md.shouldContain("| 24h | 10% | unification | 9000* | 900* (0.10) |")
    // A column only for the strategies a scale ran
    md.shouldContain("| interval | change set | job | L0 | L1 |\n")

    // Two sweeps of the same cell: each ratio is to the L0 of its own sweep, and the last one's L0
    // is shown
    val again = CdpJobCells.markdown(
      Seq(
        cell(1, 86400, Map("L0" -> 100L, "L1" -> 50L), Set.empty),
        cell(1, 86400, Map("L0" -> 400L, "B" -> 200L), Set.empty)
      )
    )
    again.shouldContain("| 24h | 10% | unification | 400 | 50 (0.50) | 200 (0.50) |")

    // Changed preset values are another workload
    val run     = tinyRun.withIntervalSec(86400).withEpochs(1)
    val changed = CdpJobCells.rows(
      CdpGenParams(1),
      CdpSweepCell(
        run.withSegmentComplexity(CdpSegmentComplexity.of("simple", conditions = Some(8))),
        1,
        Seq(metric("L0", 1, "prep", 1)),
        Nil,
        Nil
      )
    )
    changed.head.complexity shouldBe "simple[8 2 0.0 1]"
  }

  test("compare each sweep of a cell with its own reference") {
    def sweep(strategy: String, referenceMs: Double): Seq[CdpSweepRow] =
      for
        (s, ms) <- Seq("L0" -> referenceMs, strategy -> referenceMs * 0.3)
        a       <- CdpBenchSweep.applications
      yield CdpSweepRow("f", 1, 300, 3600, 7200, 2, s, a, 0, ms, Some(ms), ms, 0.01, None, 0.5)
    // The second sweep ran on a slower machine
    val md = CdpBenchSweep.capacityMarkdown(Seq(sweep("L1", 100), sweep("L2-uf", 1000)), true)
    Seq("L1", "L2-uf").foreach(s => md shouldContain s"| 1h | ${s} | 0.30 | 0.30 |")
  }

  test("refuse durations and sweep folders that don't exist") {
    CdpBenchSweep.durationSec("30m") shouldBe 1800L
    CdpBenchSweep.durationSec("90") shouldBe 90L
    CdpBenchSweep.parseHorizons("1m=6h, 5m=1d") shouldBe Map(60L -> 21600L, 300L -> 86400L)
    def message(body: => Any): String = intercept[WvletLangException](body).getMessage
    Seq("", "0m", "-1h", "1x", "h").foreach { s =>
      message(CdpBenchSweep.durationSec(s)) shouldContain s"'${s}'"
    }
    message(CdpBenchSweep.parseHorizons("1m")) shouldContain "1m=6h"
    message(CdpBenchSweep.report(Seq("no-such-sweep"), debug(_))) shouldContain "no-such-sweep"
    message(CdpGraphBench.run(Seq(10L), debug(_), runs = 0)) shouldContain "--runs"
  }

  test("assign every flow a strategy runs to a job") {
    val expected = Seq[(String, CdpStrategy => Seq[CdpFlowCall])](
      CdpJobReport.ingestion     -> (_.events),
      CdpJobReport.unification   -> (_.identity),
      CdpJobReport.audienceBuild -> (s => s.profiles ++ s.attributes),
      CdpJobReport.segmentation  -> (s => s.window ++ s.audiences ++ s.backfill)
    )
    for
      s            <- CdpStrategy.selectable
      (job, calls) <- expected
      c            <- calls(s)
    do
      (c.name, CdpJobReport.jobOf(c.name)) shouldBe (c.name, Some(job))
  }

  test("give every flow of a strategy a column of the sweep tables") {
    val journeys = Seq("cdp_journey", "cdp_recovery", "cdp_journey_tick", "cdp_journey_tick_scope")
    journeys.map(CdpBenchSweep.application).distinct shouldBe Seq("journey")
    for
      s <- CdpStrategy.selectable
      c <- s.initFlows ++ s.prepFlows(rebuild = true)
    do
      (c.name, CdpBenchSweep.applications.contains(CdpBenchSweep.application(c.name))) shouldBe
        (c.name, true)
    // The tick isn't the reference's journeys, and segmentation leaves out the reference data
    CdpBenchSweep.flowOf(CdpStrategy.baseline, "journey") shouldBe "cdp_journey_tick"
    CdpBenchSweep.flowOf(CdpStrategy.L1, "journey") shouldBe "journey"
    CdpBenchSweep.isSegmentation("cdp_order_lines_full") shouldBe false
    Seq("cdp_audiences_level", "segment_queries", "cdp_auto_audience_matches").filterNot(
      CdpBenchSweep.isSegmentation
    ) shouldBe Nil
  }

  test("explain the break-even lifetime of each churn cell with B") {
    def cell(s: String, fixture: String, audiences: Int, breakEven: Option[Long]) = CdpChurnCell(
      fixture,
      43200,
      10,
      "simple",
      "agent",
      "off",
      s,
      6,
      audiences,
      1,
      2,
      3,
      0,
      4,
      breakEven
    )
    val dir = Paths.get("target", "cdp-bench", s"churn-md-${System.nanoTime()}")
    CdpChurnReport.write(
      dir,
      Seq(
        cell("L1", "f", 3, Some(7200)),
        cell("B", "f", 3, None),
        // No B in fixture g: no verdict, rather than one against f's B
        cell("L1", "g", 3, None)
      )
    )
    val md = Files.readString(dir.resolve("churn.md"))
    md.shouldContain("| f | 12h | 10 |")
    md.shouldContain("- L1 at 12h, agent churn, probes off: audiences that live 2h or longer")
    md.contains("no lifetime pays off") shouldBe false
  }

end CdpReportMarkdownTest
