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
  * The probe stream: the exploratory queries of agents defining segments, generated from the
  * rule-change stream, run on `main` or a branch per session, equal across strategies and to
  * DuckDB. See plans/2026-12-13-cdp-bench-agent-segment-workloads.md
  */
class CdpProbeStreamTest extends UniTest:
  import CdpBenchArm.*
  import CdpChecks.*

  private val clock           = tinyRun.clock
  private val ciParams        = CdpBenchSweep.ciParams
  private lazy val tinyStream = CdpRuleStream.read(Paths.get(tinyRun.dataDir, "rule_stream.tsv"))

  private def newRunId(name: String): String =
    s"${name}-${System.nanoTime()}-${scala.util.Random.nextInt(1000000)}"

  private def tmpDir(name: String): Path =
    val p = Paths.get("target", "cdp-bench-gen-test", s"${name}-${System.nanoTime()}")
    Files.createDirectories(p.getParent)
    p

  test("generate a probe session before each add and edit, and background probes") {
    val base                                              = CdpAudienceRules.base(tinyRun.windowSec)
    def gen(perDay: Double, seed: Int = 1): Seq[CdpProbe] = CdpProbeStream.generate(
      tinyStream,
      base,
      Seq("country", "lifecycle_stage"),
      clock.head.cutoff,
      clock.last.cutoff,
      seed,
      overlaps = 3,
      backgroundPerDay = perDay
    )
    val probes = gen(0)
    val live   = CdpAudienceRules.names(base).size.min(3)
    probes.groupBy(_.session).view.mapValues(_.map(_.kind)).toMap shouldBe
      Map(
        // add a0001: one condition, overlaps with live audiences, the count
        "s0001" -> (Seq("size") ++ Seq.fill(live)("overlap") :+ "whatif"),
        // edit a0001
        "s0002" -> Seq("whatif"),
        // add a0003: a reference and an attribute
        "s0003" -> (Seq("size", "size") ++ Seq.fill(live)("overlap") :+ "whatif"),
        "s0004" -> (Seq("size") ++ Seq.fill(live)("overlap") :+ "whatif"),
        "s0005" -> Seq("whatif")
      )
    probes.filter(_.kind == "whatif").map(p => (p.session, p.audience, p.detail)) shouldBe
      Seq(
        ("s0001", "a0001", "add"),
        ("s0002", "a0001", "edit"),
        ("s0003", "a0003", "add"),
        ("s0004", "a0002", "add"),
        ("s0005", "a0001", "edit")
      )
    // The agent sees the changes before its own: a0003's draft references a0001 after its edit
    val s3 = probes.find(_.session == "s0003").get
    s3.rules.filter(_.audience == "a0001").map(_.value) shouldBe Seq("DE")
    // An edit's what-if compares the draft with the live rules
    val s5 = probes.find(_.session == "s0005").get
    s5.live.filter(_.audience == "a0001").map(_.value) shouldBe Seq("DE")
    s5.rules.filter(_.audience == "a0001").map(_.value) shouldBe Seq("US")
    // Background probes: deterministic per seed, in the run's range
    val bg = gen(48).filter(_.session.startsWith("b"))
    (bg.size > 0) shouldBe true
    gen(48).filter(_.session.startsWith("b")) shouldBe bg
    bg.forall(p => p.kind == "profile" && p.timeSec > clock.head.cutoff) shouldBe true
    bg.forall(p => p.timeSec <= clock.last.cutoff) shouldBe true
    // Without a stream, only background probes
    CdpProbeStream
      .generate(Nil, base, Seq("country"), clock.head.cutoff, clock.last.cutoff, 1, 3, 48)
      .forall(_.session.startsWith("b")) shouldBe true
  }

  test("run the tiny stream's probes on main and branches, equal across strategies and DuckDB") {
    requireFullTests(ignore)
    val run   = tinyRun.withRuleStream(tinyStream).withProbes(true).withProbeBackgroundPerDay(24)
    val runId = newRunId("tiny-probes")
    // L1 runs its probes on a branch per session; the others on main
    val ref = CdpBenchArm(CdpStrategy.L0, newDbPath(runId, "L0"), run)
    val l1  = CdpBenchArm(CdpStrategy.L1, newDbPath(runId, "L1"), run.withProbeTarget("branch"))
    val baseline = CdpBenchArm(CdpStrategy.B, newDbPath(runId, "B"), run)
    val arms     = Seq(ref, l1, baseline)
    val oracle   = CdpOracle(run)
    // A count over no rows is one row of 0
    def count(n: Int): String                                = CdpProbeStream.digest(Seq(Seq(n)))
    def whatif(r: CdpBenchArm, session: String): CdpProbeRow =
      r.probeRows.find(p => p.session == session && p.kind == "whatif").get
    def withCountry(country: String, optIn: Boolean = false): Seq[String] = profiles(ref)
      .filter(p => p(3) == country && (!optIn || p(5) == "true"))
      .map(_.head)
    try
      arms.foreach(_.init())
      arms.foreach(_.probeStream shouldBe ref.probeStream)
      val sampled = Seq.newBuilder[String]
      clock.foreach { e =>
        arms.foreach { a =>
          a.offer(e)
          a.prep(e)
          a.journey(e)
          a.probe(e)
        }
        CdpProbeCheck.assertAgree(ref, arms.tail, e.epoch)
        oracle.epoch(e)
        sampled ++= CdpProbeCheck.agree(ref, oracle, e).map(_.kind)
        e.epoch match
          case 1 =>
            // The draft of a0001 (country JP), counted alone, and with each live audience
            whatif(ref, "s0001").digest shouldBe count(withCountry("JP").size)
            val members = audienceMembers(ref)
            ref
              .probeRows
              .filter(p => p.session == "s0001" && p.kind == "overlap")
              .foreach { p =>
                val both = members.filter(m =>
                  m.head == p.detail && withCountry("JP").contains(m(1))
                )
                p.digest shouldBe count(both.size)
              }
          case 2 =>
            // Editing a0001 from JP to DE adds the DE profiles and removes the JP ones
            val rows = Seq(
              Seq("added", withCountry("DE").size),
              Seq("removed", withCountry("JP").size)
            ).filter(_(1) != 0)
            whatif(ref, "s0002").digest shouldBe CdpProbeStream.digest(rows)
            whatif(ref, "s0003").digest shouldBe count(withCountry("DE", optIn = true).size)
          case _ =>
        end match
      }
      sampled.result().distinct.sorted shouldBe Seq("overlap", "profile", "size", "whatif")
      // A branch session times its branch and its scratch table, and leaves no branch behind
      val kinds = l1.probeRows.groupBy(_.session)
      kinds("s0001").map(_.kind) shouldBe
        Seq("branch", "scratch") ++
        ref.probeRows.filter(_.session == "s0001").map(_.kind) :+ "branch"
      kinds("s0002").map(_.kind) shouldBe Seq("branch", "scratch", "whatif", "branch")
      ref.probeRows.exists(_.kind == "branch") shouldBe false
      val path = writeMetrics(runId, run, arms, Nil)
      Files.readAllLines(path.resolveSibling("probes.tsv")).size shouldBe
        1 + arms.map(_.probeRows.size).sum
      Files.readAllLines(path.resolveSibling("probe_stream.tsv")).size shouldBe
        1 + ref.probeStream.size
    finally
      arms.foreach(_.close())
      oracle.close()
    end try
  }

  test("run probes on a second session during the next prep, as on main") {
    requireFullTests(ignore)
    val run   = tinyRun.withRuleStream(tinyStream).withProbes(true).withProbeBackgroundPerDay(24)
    val runId = newRunId("tiny-concurrent-probes")
    // L0 probes each epoch's snapshot while it preps the next; L1 probes main in between
    val ref = CdpBenchArm(CdpStrategy.L0, newDbPath(runId, "L0"), run.withProbeTarget("concurrent"))
    val l1  = CdpBenchArm(CdpStrategy.L1, newDbPath(runId, "L1"), run)
    val arms = Seq(ref, l1)
    try
      arms.foreach(_.init())
      clock.foreach { e =>
        arms.foreach { a =>
          a.offer(e)
          a.prep(e)
          a.journey(e)
          a.probe(e)
        }
        // The previous epoch's concurrent probes finished before this epoch's started
        if e.epoch > 1 then
          CdpProbeCheck.assertAgree(l1, Seq(ref), e.epoch - 1)
        assertAgree(ref, Seq(l1), e)
      }
      ref.finishProbes()
      clock.foreach(e => CdpProbeCheck.assertAgree(l1, Seq(ref), e.epoch))
      ref.probeRows.map(_.target).distinct shouldBe Seq("concurrent")
      ref.probeRows.size shouldBe l1.probeRows.size
      // The snapshot branches are dropped: creating one again succeeds
      ref.execute(
        "use cdp\ncreate branch probe_snapshot_1\ndrop branch probe_snapshot_1\nuse database wvlet"
      )
    finally
      arms.foreach(_.close())
    end try
  }

  test("run an agent-style probe stream on main and branches over the CI dataset") {
    requireFullTests(ignore)
    val dir = tmpDir("probes")
    CdpDataset.write(ciParams, dir)
    val churn = CdpRuleChurn.of("agent", addsPerDay = Some(6), maxLive = Some(12))
    val run   = generatedRun(dir, 12 * 3600L, 12 * 3600L, 12 * 3600L)
      .withEpochs(6)
      .withAudiences(24)
      .withSegmentComplexity(CdpSegmentComplexity.medium)
      .withRuleChurn(churn)
      .withProbes(true)
    val runId  = s"probes-${System.nanoTime()}"
    val ref    = CdpBenchArm(CdpStrategy.L0, newDbPath(runId, "L0"), run)
    val l1     = CdpBenchArm(CdpStrategy.L1, newDbPath(runId, "L1"), run.withProbeTarget("branch"))
    val arms   = Seq(ref, l1)
    val oracle = CdpOracle(run)
    try
      arms.foreach(_.init())
      l1.probeStream shouldBe ref.probeStream
      (ref.probeStream.count(_.kind == "overlap") > 10) shouldBe true
      run
        .clock
        .foreach { e =>
          arms.foreach { a =>
            a.offer(e)
            a.prep(e)
            a.journey(e)
            a.probe(e)
          }
          CdpChecks.assertAgree(ref, Seq(l1), e)
          CdpProbeCheck.assertAgree(ref, Seq(l1), e.epoch)
          oracle.epoch(e)
          CdpProbeCheck.agree(ref, oracle, e)
        }
      // Every probe due before the last cutoff ran, and some found members
      val ran = ref.probeRows.filter(_.probe > 0)
      ran.size shouldBe ref.probeStream.count(_.timeSec <= run.clock.last.cutoff)
      ran.exists(r => r.kind == "whatif" && r.rows > 0) shouldBe true
      val path = writeMetrics(runId, run, arms, Nil)
      info(s"cdp-bench probes: ${path.resolveSibling("probes.tsv")}")
    finally
      arms.foreach(_.close())
      oracle.close()
    end try
  }

end CdpProbeStreamTest
