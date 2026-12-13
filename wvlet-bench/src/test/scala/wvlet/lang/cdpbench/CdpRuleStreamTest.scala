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
import java.nio.file.Path
import java.nio.file.Paths
import scala.jdk.CollectionConverters.*

/**
  * Segment rule churn: the rule-change stream (generation, netting, replay) and every strategy
  * applying it, `L1`'s backfill and retirement included. See
  * plans/2026-12-13-cdp-bench-agent-segment-workloads.md
  */
class CdpRuleStreamTest extends UniTest:
  import CdpBenchArm.*
  import CdpChecks.*

  private val clock    = tinyRun.clock
  private val ciParams = CdpBenchSweep.ciParams

  private def newRunId(name: String): String =
    s"${name}-${System.nanoTime()}-${scala.util.Random.nextInt(1000000)}"

  private def tmpDir(name: String): Path =
    val p = Paths.get("target", "cdp-bench-gen-test", s"${name}-${System.nanoTime()}")
    Files.createDirectories(p.getParent)
    p

  test("read the tiny rule stream and net its changes per epoch") {
    val stream = CdpRuleStream.read(Paths.get(tinyRun.dataDir, "rule_stream.tsv"))
    stream.map(c => (c.audience, c.change)) shouldBe
      Seq(
        "a0001" -> "add",
        "a0001" -> "edit",
        "a0003" -> "add",
        "a0002" -> "add",
        "a0002" -> "retire",
        "a0001" -> "edit",
        "a0003" -> "retire",
        "a0001" -> "retire"
      )
    val path = Paths.get("target", "cdp-bench", newRunId("rule-stream"), "rule_stream.tsv")
    CdpRuleStream.write(path, stream)
    CdpRuleStream.read(path) shouldBe stream
    val base = CdpAudienceRules.base(tinyRun.windowSec)
    def at(e: CdpEpoch, rules: Seq[CdpAudienceRule]): CdpRuleEpoch = CdpRuleStream.applyChanges(
      rules,
      stream.filter(c => c.timeSec > e.prevCutoff && c.timeSec <= e.cutoff)
    )
    val epochs =
      clock.scanLeft(CdpRuleEpoch(base, Nil, Nil, Nil))((prev, e) => at(e, prev.rules)).tail
    epochs.map(_.changes) shouldBe
      Seq(
        Nil,
        Seq("a0001" -> "add"),
        Seq("a0001" -> "edit", "a0003" -> "add"),
        Nil,
        Seq("a0001" -> "edit"),
        Seq("a0001" -> "retire", "a0003" -> "retire")
      )
    epochs(3).unbuilt shouldBe Seq("a0002")
    // An edit rebuilds the audiences referencing the edited one
    epochs(4).rebuilt shouldBe Seq("a0001", "a0003")
    epochs(5).rebuilt shouldBe Nil
    epochs.last.rules shouldBe base
  }

  test("apply a rule-change stream: backfill new and edited audiences, retire, skip unbuilt ones") {
    requireFullTests(ignore)
    val stream = CdpRuleStream.read(Paths.get(tinyRun.dataDir, "rule_stream.tsv"))
    val run    = tinyRun.withRuleStream(stream)
    val runId  = newRunId("tiny-rule-stream")
    val arms   = Seq(CdpStrategy.L0, CdpStrategy.L1, CdpStrategy.B).map(s =>
      CdpBenchArm(s, newDbPath(runId, s.name), run)
    )
    val Seq(ref, l1, baseline)                                 = arms
    def members(a: CdpBenchArm, audience: String): Seq[String] = audienceMembers(a)
      .filter(_.head == audience)
      .map(_(1))
    def changes(a: CdpBenchArm, e: Int, audience: String): Seq[(String, String)] = audienceChanges(
      a
    ).filter(r => r.head == e.toString && r(1) == audience).map(r => (r(2), r(3)))
    // The profiles of the reference with a country (and email opt-in), read from its profiles
    def withCountry(country: String, optIn: Boolean = false): Seq[String] = profiles(ref)
      .filter(p => p(3) == country && (!optIn || p(5) == "true"))
      .map(_.head)
    try
      arms.foreach(_.init())
      arms.foreach(_.audienceRules shouldBe CdpAudienceRules.base(tinyRun.windowSec))
      clock.foreach { e =>
        arms.foreach { a =>
          a.offer(e)
          a.prep(e)
          a.journey(e)
        }
        assertAgree(ref, Seq(l1), e)
        assertPrepAgree(ref, baseline, e)
        arms
          .tail
          .foreach(a =>
            a.rows("from cdp.main.audience_rule_changes\norder by epoch, audience") shouldBe
              ref.rows("from cdp.main.audience_rule_changes\norder by epoch, audience")
          )
        e.epoch match
          case 2 =>
            members(ref, "a0001") shouldBe withCountry("JP")
            (members(ref, "a0001").nonEmpty) shouldBe true
            changes(ref, 2, "a0001").map(_._2).distinct shouldBe Seq("entered")
          case 3 =>
            members(ref, "a0001") shouldBe withCountry("DE")
            members(ref, "a0003") shouldBe withCountry("DE", optIn = true)
            changes(ref, 3, "a0001").filter(_._2 == "exited").map(_._1) shouldBe withCountry("JP")
          case 4 =>
            // Added and retired inside the epoch: never built
            ref.ruleEpochs(4).unbuilt shouldBe Seq("a0002")
            members(ref, "a0002") shouldBe Nil
            audienceChanges(ref).exists(_(1) == "a0002") shouldBe false
          case 5 =>
            ref.ruleEpochs(5).rebuilt shouldBe Seq("a0001", "a0003")
            members(ref, "a0001") shouldBe withCountry("US")
            members(ref, "a0003") shouldBe withCountry("US", optIn = true)
            // L1 ran its backfill only in the epochs that rebuilt audiences
            l1.flowMetrics
              .filter(f => f.epoch == 5 && f.flow == "cdp_audiences_backfill_finish")
              .size shouldBe 1
          case 6 =>
            members(ref, "a0001") shouldBe Nil
            members(ref, "a0003") shouldBe Nil
            changes(ref, 6, "a0001").map(_._2).distinct shouldBe Seq("exited")
          case _ =>
        end match
      }
      l1.flowMetrics.filter(_.flow == "cdp_audiences_backfill_finish").map(_.epoch) shouldBe
        Seq(2, 3, 5)
      // Statistics count each audience in the runs it was live: L0 has no finding; B appends the
      // rule-change job's counts of each edit to the run before it
      ref.auditStatistics() shouldBe Nil
      baseline.auditStatistics() shouldBe Seq((2, "a0001", 2L), (4, "a0001", 2L))
      text(
        ref.rows("from cdp.main.segment_statistics\nwhere segment = 'a0002'\nselect epoch")
      ) shouldBe Nil
      val path  = writeMetrics(runId, run, arms, Nil)
      val churn = Files.readAllLines(path.resolveSibling("rule_churn.tsv")).asScala.toSeq
      churn.size shouldBe 1 + 5 * arms.size
      Files.exists(path.resolveSibling("rule_stream.tsv")) shouldBe true
      // Only L1 spends time on a backfill, in the epochs that rebuilt audiences
      l1.ruleChurnRows.filter(_.backfillMs > 0).map(_.epoch) shouldBe Seq(2, 3, 5)
      ref.ruleChurnRows.forall(_.backfillMs == 0) shouldBe true
    finally
      arms.foreach(_.close())
    end try
  }

  test("generate the same rule-change stream for the same seed, each change valid") {
    val dir = tmpDir("rule-stream")
    CdpDataset.write(ciParams, dir)
    val run   = generatedRun(dir, 12 * 3600L, 12 * 3600L, 12 * 3600L).withAudiences(24)
    val runId = s"rule-stream-${System.nanoTime()}"
    val arm   = CdpBenchArm(CdpStrategy.L0, newDbPath(runId, CdpStrategy.L0.name), run)
    try
      arm.init()
      val candidates = arm.audienceCandidates()
      val start      = run.clock.head.prevCutoff
      val end        = run.clock.last.cutoff
      def stream(churn: CdpRuleChurn, endSec: Long = end): Seq[CdpRuleChange] = CdpRuleStream
        .generate(
          churn,
          CdpSegmentComplexity.medium,
          candidates,
          arm.audienceRules,
          start,
          endSec,
          42,
          CdpComputedAttributes.names(run.computedAttributes).toSet
        )
      val agent = stream(CdpRuleChurn.agent)
      agent shouldBe stream(CdpRuleChurn.agent)
      stream(CdpRuleChurn.none) shouldBe Nil
      // A shorter horizon gives a prefix of the adds
      val half = start + (end - start) / 2
      stream(CdpRuleChurn.agent, half)
        .filter(_.change == "add")
        .map(c => (c.timeSec, c.rules)) shouldBe
        agent.filter(c => c.change == "add" && c.timeSec < half).map(c => (c.timeSec, c.rules))
      Seq("add", "edit", "retire").foreach(c => agent.exists(_.change == c) shouldBe true)
      // Applied in order, every prefix of the stream gives valid rules
      agent.foldLeft(arm.audienceRules) { (rules, c) =>
        val next = CdpRuleStream.applyChanges(rules, Seq(c)).rules
        CdpAudienceRules.validate(
          next,
          CdpComputedAttributes.names(run.computedAttributes).toSet,
          CdpSegmentComplexity.medium.refDepth
        )
        next
      }
      // Many audiences live less than a day
      val added   = agent.filter(_.change == "add").map(c => c.audience -> c.timeSec).toMap
      val retired = agent.filter(_.change == "retire").map(c => c.audience -> c.timeSec)
      (retired.count((a, t) => t - added(a) < 86400) > added.size / 4) shouldBe true
    finally
      arm.close()
    end try
  }

  test("apply an agent-style rule-change stream in every strategy, as B and DuckDB evaluate it") {
    requireFullTests(ignore)
    val dir = tmpDir("rule-churn")
    CdpDataset.write(ciParams, dir)
    val churn = CdpRuleChurn.of("agent", addsPerDay = Some(6), maxLive = Some(12))
    val run   = generatedRun(dir, 12 * 3600L, 12 * 3600L, 12 * 3600L)
      .withAudiences(24)
      .withSegmentComplexity(CdpSegmentComplexity.medium)
      .withRuleChurn(churn)
    val runId    = s"rule-churn-${System.nanoTime()}"
    val arms     = CdpStrategy.all.map(s => CdpBenchArm(s, newDbPath(runId, s.name), run))
    val ref      = arms.head
    val baseline = CdpBenchArm(CdpStrategy.B, newDbPath(runId, CdpStrategy.B.name), run)
    val oracle   = CdpOracle(run)
    try
      (arms :+ baseline).foreach(_.init())
      (arms :+ baseline).foreach(_.ruleStream shouldBe ref.ruleStream)
      (ref.ruleStream.size > 10) shouldBe true
      val segments = Seq.newBuilder[CdpSegmentWindowRow]
      run
        .clock
        .foreach { e =>
          (arms :+ baseline).foreach { a =>
            a.offer(e)
            a.prep(e)
            a.journey(e)
          }
          val refOutputs = CdpChecks.assertAgree(ref, arms.tail, e)
          CdpChecks.assertPrepAgree(ref, baseline, e)
          oracle.epoch(e)
          CdpOracle.assertAgree(ref.arm, refOutputs, oracle, e)
          segments ++= CdpSegmentCheck.agree(baseline, oracle, e)
          (arms :+ baseline).foreach(_.audienceRules shouldBe ref.audienceRules)
        }
      // Stream audiences were built, checked, and rebuilt by L1's backfill
      val checked = segments.result().map(_.audience).distinct
      (checked.count(_.startsWith(CdpRuleStream.prefix)) > 3) shouldBe true
      val l1 = arms.find(_.strategy == CdpStrategy.L1).get
      (l1.ruleChurnRows.count(_.rebuilt > 0) > 2) shouldBe true
      ref.auditStatistics() shouldBe Nil
      val path = writeMetrics(runId, run, arms :+ baseline, Nil)
      Files.readAllLines(path.resolveSibling("rule_churn.tsv")).size shouldBe
        1 +
        (run.epochs - 1) *
        (arms.size + 1)
      info(s"cdp-bench rule churn: ${path.resolveSibling("rule_churn.tsv")}")
    finally
      (arms :+ baseline).foreach(_.close())
      oracle.close()
    end try
  }

end CdpRuleStreamTest
