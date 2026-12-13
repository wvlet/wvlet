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
import scala.jdk.CollectionConverters.*

/**
  * The churn report: stream audiences' lifetimes and costs, the break-even lifetime against `B`,
  * and a small churn sweep. See plans/2026-12-13-cdp-bench-agent-segment-workloads.md
  */
class CdpChurnReportTest extends UniTest:
  import CdpBenchArm.*

  private val stream = CdpRuleStream.read(Paths.get(tinyRun.dataDir, "rule_stream.tsv"))
  private val base   = CdpAudienceRules.base(tinyRun.windowSec)

  // L1 spends 100 ms on a backfill in the epochs that rebuild audiences and nothing else on
  // audiences; B spends bMs per epoch on its segment statements
  private def lifetimes(bMs: Double): Seq[CdpRuleLifetime] =
    val epochs = tinyRun.clock.map(_.epoch)
    val steps  =
      for
        s <- Seq("L1", "B")
        e <- epochs
      yield CdpStepMetric(
        s,
        e,
        "prep",
        "executed",
        0,
        if s == "B" then
          bMs
        else
          100
        ,
        "",
        0
      )
    val backfill = Seq(
      "cdp_audiences_backfill_stash",
      "cdp_audiences_evaluate",
      "cdp_audiences_backfill_finish"
    )
    val flows =
      for
        e       <- Seq(2, 3, 5)
        (f, ms) <- backfill.zip(Seq(20L, 50L, 30L))
      yield CdpFlowMetric("L1", e, "prep", f, ms, Nil)
    CdpChurnReport.lifetimes(tinyRun, stream, base, steps, flows)

  end lifetimes

  test("charge each stream audience its epochs and backfills, and find the break-even lifetime") {
    val lives = lifetimes(60000)
    val l1    = lives.filter(_.strategy == "L1").map(l => l.audience -> l).toMap
    // a0001 lives from 09:40 to its retirement at 11:45, built in epochs 2 to 5 and rebuilt in 2,
    // 3, and 5; a0002 is added and retired inside epoch 4 and never built
    l1("a0001").lifetimeSec shouldBe 7500
    l1("a0001").builtEpochs shouldBe 4
    l1("a0001").rebuilds shouldBe 3
    l1("a0003").lifetimeSec shouldBe 5100
    l1("a0003").builtEpochs shouldBe 3
    l1("a0003").rebuilds shouldBe 2
    l1("a0002").builtEpochs shouldBe 0
    // L1's cost is its backfills: all of epoch 2's, and half of epochs 3 and 5, shared with a0003
    l1("a0001").costMs shouldBe 200.0
    l1("a0003").costMs shouldBe 100.0
    val b = lives.filter(_.strategy == "B")
    b.map(_.rebuilds).distinct shouldBe Seq(0)
    // B evaluating every audience every epoch costs more than L1's backfills from the shortest
    // built lifetime on; when B is free, L1 never breaks even
    CdpChurnReport.breakEven(lives.filter(_.strategy == "L1"), b) shouldBe Some(5100L)
    CdpChurnReport.breakEven(
      lifetimes(0).filter(_.strategy == "L1"),
      lifetimes(0).filter(_.strategy == "B")
    ) shouldBe None
  }

  test("sweep rule churn presets with concurrent probes and report the churn cells") {
    requireFullTests(ignore)
    val dir = Paths.get("target", "cdp-bench-gen-test", s"churn-sweep-${System.nanoTime()}")
    Files.createDirectories(dir.getParent)
    CdpDataset.write(CdpBenchSweep.ciParams, dir)
    val interval = 12 * 3600L
    val opts     = CdpSweepOptions(
      intervals = Seq(interval),
      horizons = Map(interval -> 3 * 86400L),
      strategies = CdpBenchSweep.strategiesNamed(Seq("L1", "B")),
      ruleChurns = Seq(CdpRuleChurn.none, CdpRuleChurn.steady, CdpRuleChurn.agent),
      probes = Seq(true),
      probeTarget = "concurrent"
    )
    val path  = CdpBenchSweep.run(CdpBenchSweep.ciParams, dir, opts, info(_))
    val cells = CdpChurnReport.read(path.resolveSibling("churn_cells.tsv"))
    cells.map(c => (c.churn, c.strategy)) shouldBe (
      for
        c <- Seq("none", "steady", "agent")
        s <- Seq("L0", "L1", "B")
      yield (c, s)
    )
    cells.forall(c => c.probes == "concurrent" && c.probesMs > 0) shouldBe true
    cells.filter(_.churn == "none").forall(c => c.streamAudiences == 0 && c.rulesMs == 0) shouldBe
      true
    val agent = cells.filter(_.churn == "agent")
    agent.forall(_.streamAudiences > 0) shouldBe true
    (agent.find(_.strategy == "L1").get.backfillMs > 0) shouldBe true
    agent.filter(_.strategy != "L1").forall(_.backfillMs == 0) shouldBe true
    agent.find(_.strategy == "B").get.breakEvenSec shouldBe None
    // Each churn cell wrote its stream audiences' lifetimes
    val lifetimes =
      Files
        .walk(path.getParent)
        .iterator()
        .asScala
        .filter(_.getFileName.toString == "rule_lifetimes.tsv")
        .toSeq
    lifetimes.size shouldBe 2
    info(Files.readString(path.resolveSibling("churn_cells.tsv")))
  }

end CdpChurnReportTest
