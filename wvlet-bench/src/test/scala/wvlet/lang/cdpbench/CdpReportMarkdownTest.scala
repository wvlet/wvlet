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
