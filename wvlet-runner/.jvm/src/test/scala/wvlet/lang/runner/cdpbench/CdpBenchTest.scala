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
package wvlet.lang.runner.cdpbench

import wvlet.lang.api.WvletLangException
import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.nio.file.Paths
import java.time.ZoneOffset

/**
  * The cdp-bench tiny fixture (spec/cdp-bench/tiny) through its Flows: each epoch's prep and
  * journey commit at one L-Store version, every strategy agrees with the reference after every
  * epoch, and the reference matches the hand-derived expected state
  */
class CdpBenchTest extends UniTest:
  import CdpBenchArm.*
  import CdpBenchTest.*

  private val clock = tinyRun.clock

  private def newRunId(name: String): String =
    s"${name}-${System.nanoTime()}-${scala.util.Random.nextInt(1000000)}"

  private def withArm[A](
      runId: String,
      strategy: CdpStrategy = CdpStrategy.L1,
      run: CdpRun = tinyRun
  )(body: CdpBenchArm => A): A =
    val a = CdpBenchArm(strategy, newDbPath(runId, strategy.name), run)
    try body(a)
    finally a.close()

  private def expected(file: String, epoch: Int): Seq[Seq[String]] = readCsv(
    s"tiny/expected/${file}"
  )._2.filter(_.head == epoch.toString).map(_.tail)

  private def sec(time: String): String =
    if time.isEmpty then
      "-1"
    else
      epochSec(time).toString

  // Expected journey state with its times as epoch seconds; an empty exit or goal time is -1
  private def expectedState(epoch: Int): Seq[Seq[String]] = expected("journey_state.csv", epoch)
    .map { case Seq(id, state, entered, waitUntil, exited, goal) =>
      Seq(id, state, sec(entered), sec(waitUntil), sec(exited), sec(goal))
    }

  private def expectedRecovery(epoch: Int): Seq[Seq[String]] = expected("recovery_state.csv", epoch)
    .map { case Seq(id, state, entered, next, exited) =>
      Seq(id, state, sec(entered), sec(next), sec(exited))
    }

  // Expected positions of B's journey tick, times as epoch seconds, empty when unset
  private def expectedTick(epoch: Int): Seq[Seq[String]] = expected("journey_tick.csv", epoch).map {
    row =>
      def t(s: String): String =
        if s.isEmpty then
          ""
        else
          epochSec(s).toString
      val Seq(journey, customer, entered, step, stepAt, milestone, outcome, left) = row
      Seq(journey, customer, t(entered), step, t(stepAt), t(milestone), outcome, t(left))
  }

  // B's differences from the reference on the tiny fixture, derived from the expected files: a
  // customer moves one step per tick, so decisions and actions come a tick after the reference's,
  // and the recovery email isn't capped
  private val expectedFindings: Seq[(Int, String, String, Long, Long)] = Seq(
    (3, "reminder", "action:reminder", 2L, 0L),
    (3, "reminder", "outcome:converted", 1L, 0L),
    (3, "reminder", "outcome:reminded", 2L, 0L),
    (4, "recovery", "action:email", 1L, 0L),
    (4, "reminder", "outcome:converted", 0L, 1L),
    (4, "reminder", "outcome:reminded", 2L, 0L),
    (5, "recovery", "action:email", 0L, 1L),
    (5, "reminder", "action:reminder", 0L, 2L),
    (5, "reminder", "outcome:reminded", 0L, 2L),
    (6, "recovery", "action:final_email", 1L, 0L),
    (6, "recovery", "outcome:completed", 1L, 0L),
    (6, "reminder", "outcome:converted", 1L, 0L),
    (6, "reminder", "outcome:reminded", 0L, 2L)
  )

  // Expected components as (component, sorted nodes)
  private def expectedIdentity(epoch: Int): Seq[Seq[String]] = expected("identity.csv", epoch)

  // Wide statistics of one epoch, in the column order of expected/stats.csv. Duplicates are the
  // sealed deliveries after the first of an event in the events table
  private def wideStats(a: CdpBenchArm, e: CdpEpoch): Seq[String] =
    val m                  = a.stats(e).toMap
    def v(k: String): Long = m.getOrElse(k, 0L)
    val dups               =
      a.rows(s"""from cdp.main.landing as l
        |join cdp.main.events as v on l.event_id = v.event_id
        |where l.arrival_sec <= ${e.cutoff} and l.arrival_sec > v.arrival_sec
        |agg _.count""".stripMargin)
        .head
        .head
        .toString
        .toLong
    Seq(
      v("events_total"),
      v("arrivals_sealed"),
      dups,
      v("late_events"),
      v("cart_customers"),
      v("waiting"),
      v("converted"),
      v("reminded"),
      v("intents_total"),
      v("profiles_total")
    ).map(_.toString) ++ audienceMetrics.map(v(_).toString) :+ v("erased_customers").toString

  private val audienceNames = Seq(
    "cart_email",
    "cart_known",
    "cart_recent",
    "email_reachable",
    "purchased",
    "reachable",
    "unsubscribed"
  )

  // Size, entered, and exited statistics of every audience, in the column order of stats.csv
  private val audienceMetrics: Seq[String] =
    audienceNames.map(n => s"audience_${n}") ++
      Seq("entered", "exited").flatMap(c => audienceNames.map(n => s"audience_${c}_${n}"))

  private def expectedStats(epoch: Int): Seq[String] = expected("stats.csv", epoch).head

  // Expected profiles with the email opt-in time as epoch seconds; an empty field is a null
  private def expectedProfiles(epoch: Int): Seq[Seq[String]] = expected("profiles.csv", epoch).map {
    row =>
      (
        row.init :+ (
          if row.last.isEmpty then
            ""
          else
            sec(row.last)
        )
      ).map(v =>
        if v.isEmpty then
          "null"
        else
          v
      )
  }

  // Every epoch in every strategy: each agrees with the reference after each epoch, and the
  // reference matches the expected state
  private def runAndCheck(run: CdpRun, runId: String): Unit =
    val arms     = CdpStrategy.all.map(s => CdpBenchArm(s, newDbPath(runId, s.name), run))
    val baseline = CdpBenchArm(CdpStrategy.B, newDbPath(runId, CdpStrategy.B.name), run)
    val l1Tick   = CdpBenchArm(CdpStrategy.L1Tick, newDbPath(runId, CdpStrategy.L1Tick.name), run)
    val oracle   = CdpOracle(run)
    try
      val ref = arms.head
      arms.head.strategy shouldBe CdpStrategy.reference
      (arms :+ baseline :+ l1Tick).foreach(_.init())
      // Cadence 1 simulates the live tick on branches, which checks the simulation is the tick
      val sim             = CdpJourneySim(baseline, (1 +: run.simCadences).distinct)
      val liveTicks       = Seq.newBuilder[CdpJourneySimRow]
      val findings        = Seq.newBuilder[CdpJourneyFinding]
      val scopes          = Seq.newBuilder[(Long, Long, Long)]
      val prepVersions    = Map.newBuilder[Int, Long]
      val journeyVersions = Map.newBuilder[Int, Long]
      journeyVersions += 0 -> ref.head
      val scores   = Seq.newBuilder[CdpIdentityScore]
      val segments = Seq.newBuilder[CdpSegmentWindowRow]
      clock.foreach { e =>
        arms.foreach { a =>
          a.offer(e)
          val vPrep = a.prep(e)
          // Sequential epochs: nothing commits between prep and journey, so the journey block
          // starts on the prep version
          a.head shouldBe vPrep
          a.journey(e) shouldBe vPrep + 1
          if a eq ref then
            prepVersions += e.epoch    -> vPrep
            journeyVersions += e.epoch -> (vPrep + 1)
        }
        baseline.offer(e)
        val vBaseline = baseline.prep(e)
        baseline.journey(e) shouldBe vBaseline + 1
        liveTicks ++= CdpJourneySim.report(baseline, e)
        // A simulated tick never publishes to main
        sim.tick(e)
        baseline.head shouldBe vBaseline + 1
        l1Tick.offer(e)
        l1Tick.prep(e)
        l1Tick.journey(e)

        // Every strategy agrees with the reference after every epoch

        val refOutputs = assertAgree(ref, arms.tail, e)
        // B's prep outputs agree: its segment queries follow the policy's window; its journey tick
        // matches the hand-derived state, and its differences from the reference's journeys are
        // reported findings
        assertPrepAgree(ref, baseline, e)
        // Every strategy's insert statistics are the reference's checked statistics, B's count
        // loop included
        val wantStatistics = statisticsOf(ref.stats(e))
        (arms :+ baseline :+ l1Tick).foreach(a =>
          insertStatistics(a, e.epoch) shouldBe wantStatistics
        )
        CdpJourneyTick.positions(baseline) shouldBe expectedTick(e.epoch)
        // The incremental tick evaluates only its scope and keeps B's tick exactly
        assertPrepAgree(ref, l1Tick, e)
        assertTickAgree(baseline, l1Tick, e)
        scopes += tickScope(l1Tick)
        findings ++= CdpJourneyTick.findings(ref, baseline, e)
        // ... and the reference agrees with the independent oracle
        oracle.epoch(e)
        CdpOracle.assertAgree(ref.arm, refOutputs, oracle, e)
        // B's segment queries give the same members on L-Store and DuckDB in every window mode
        segments ++= CdpSegmentCheck.agree(baseline, oracle, e)
        arms.foreach(a => scores += a.identityScore(e.epoch))

        // ... and the reference matches the independently derived expected state
        cartCustomers(ref) shouldBe expected("cart_customers.csv", e.epoch)
        journeyState(ref) shouldBe expectedState(e.epoch)
        wideStats(ref, e) shouldBe expectedStats(e.epoch)
        components(ref) shouldBe expectedIdentity(e.epoch)
        profiles(ref) shouldBe expectedProfiles(e.epoch)
        profileEvents(ref) shouldBe expected("profile_events.csv", e.epoch)
        activitiesShown(ref) shouldBe expected("activities.csv", e.epoch)
        attributesShown(ref) shouldBe expected("profile_attributes_computed.csv", e.epoch)
        // Every audience has a size, entered, and exited statistics row, an empty one too
        val audienceStats = ref.stats(e).map(_._1).filter(_.startsWith("audience_"))
        audienceStats shouldBe audienceMetrics.sorted
        audienceMembers(ref) shouldBe expected("audience_members.csv", e.epoch)
        recoveryState(ref) shouldBe expectedRecovery(e.epoch)
        val s = ref.identityScore(e.epoch)
        Seq(
          s.truePositivePairs,
          s.predictedPairs,
          s.truthPairs,
          s.persons,
          s.components,
          s.splitPersons,
          s.mergingComponents,
          s.exactPersons
        ).map(_.toString) shouldBe expected("identity_score.csv", e.epoch).head
        // From epoch 5, c007 has merged into c003 and the partition is exact
        s.exactPartition shouldBe (e.epoch >= 5)
      }
      // L2-uf unifies each epoch in one connected-components step, and agrees with L0 above
      arms
        .filter(_.strategy == CdpStrategy.L2UF)
        .foreach { uf =>
          text(uf.rows("""from cdp.main.unify_passes
            |select epoch, pass
            |order by epoch""".stripMargin)) shouldBe clock.map(e => Seq(e.epoch.toString, "1"))
        }
      intents(ref) shouldBe readCsv("tiny/expected/intents.csv")._2
      recoveryIntents(ref) shouldBe readCsv("tiny/expected/recovery_intents.csv")._2
      audienceChanges(ref) shouldBe readCsv("tiny/expected/audience_changes.csv")._2
      CdpJourneyTick.actions(baseline) shouldBe readCsv("tiny/expected/journey_tick_actions.csv")._2
      // Entries agree by construction; other differences are findings of the journey job
      val found = findings.result()
      found.filter(f => f.metric == "entries" && f.differs) shouldBe Nil
      found.filter(_.differs).map(f => (f.epoch, f.journey, f.metric, f.reference, f.b)) shouldBe
        expectedFindings
      info(s"cdp-bench journey findings: ${CdpJourneyTick.writeFindings(runId, found)}")
      info(
        s"cdp-bench segment windows: ${CdpSegmentCheck.write(
            runId,
            segments.result(),
            baseline,
            clock.last.cutoff
          )}"
      )
      val simulated = sim.rows.toSeq
      simulated.filter(_.cadence == 1) shouldBe liveTicks.result()
      simulated
        .filter(_.cadence != 1)
        .sortBy(r => (r.cadence, r.epoch))
        .map(r => Seq(r.cadence, r.epoch, r.journey, r.metric, r.n).map(_.toString)) shouldBe
        readCsv("tiny/expected/journey_simulation.csv")._2
      info(s"cdp-bench journey simulation: ${CdpJourneySim.write(runId, simulated)}")
      sim.close()
      // Every tiny profile changes in every epoch, so the scope covers everyone; the generated
      // run shows what the scope skips
      info(
        s"cdp-bench journey tick cost: ${CdpJourneyTick.writeCost(
            runId,
            baseline,
            l1Tick,
            scopes.result()
          )}"
      )

      // Every epoch's committed outputs stay readable at their versions: the journey of epoch
      // b read the cart customers of Vprep(b) and the journey state of Vjourney(b - 1)
      val vPrep    = prepVersions.result()
      val vJourney = journeyVersions.result()
      clock.foreach { e =>
        cartCustomers(ref, s"at version ${vPrep(e.epoch)}") shouldBe
          expected("cart_customers.csv", e.epoch)
        journeyState(ref, s"at version ${vPrep(e.epoch)}") shouldBe
          journeyState(ref, s"at version ${vJourney(e.epoch - 1)}")
        journeyState(ref, s"at version ${vJourney(e.epoch)}") shouldBe expectedState(e.epoch)
      }
      // The journey state changed only at the init and journey versions
      text(ref.rows("show versions in cdp.main.journey_state").map(r => Seq(r.head)))
        .map(_.head.toLong)
        .sorted shouldBe vJourney.values.toSeq.sorted

      checkFreshness(arms)
      checkMaintenance(arms)
      val path = writeMetrics(runId, run, arms :+ baseline :+ l1Tick, scores.result())
      info(s"cdp-bench step metrics: ${path}")
    finally
      (arms :+ baseline :+ l1Tick).foreach(_.close())
      oracle.close()
    end try

  end runAndCheck

  // Lags on the replay clock minus the stage's own delay (commit - cutoff), rounded to seconds:
  // what the fixture alone decides
  private def logical(f: CdpFreshness, lags: IndexedSeq[Double]): Seq[Long] = lags.map(l =>
    math.round(l - (f.commitSec - f.cutoff))
  )

  private def checkFreshness(arms: Seq[CdpBenchArm]): Unit =
    val ref = arms.head
    arms.foreach { a =>
      a.freshness.map(f => (f.epoch, f.stage)) shouldBe
        clock.flatMap(e => Seq((e.epoch, "prep"), (e.epoch, "journey")))
      a.freshness
        .toSeq
        .grouped(2)
        .foreach { g =>
          val (prep, journey) = (g(0), g(1))
          (prep.startSec >= prep.cutoff) shouldBe true
          (journey.commitSec >= prep.commitSec && prep.commitSec >= prep.startSec) shouldBe true
          // Every strategy accepts the same events in every epoch
          journey.pipelineLag.size shouldBe prep.pipelineLag.size
          (prep.pipelineLag.forall(_ >= 0)) shouldBe true
          prep.endToEndLag.zip(prep.pipelineLag).forall(_ >= _) shouldBe true
        }
      a.freshness.map(_.pipelineLag.size) shouldBe ref.freshness.map(_.pipelineLag.size)
    }
    // Epoch 2 accepts e104, e105, and the late e106 (cutoff 10:00): received 838, 291, and 76 s
    // before the cutoff, and their event times 880, 584, and 1820 s before it
    val e2 = ref.freshness.find(f => f.epoch == 2 && f.stage == "prep").get
    logical(e2, e2.pipelineLag) shouldBe Seq(76L, 291L, 838L)
    logical(e2, e2.endToEndLag) shouldBe Seq(584L, 880L, 1820L)
    // Every intent of the tiny run is due exactly at its epoch's cutoff: the reminders of c003 and
    // c006 (epoch 3) and of c002 and c004 and c002's recovery email (epoch 4) end waits at the
    // cutoff, and c002's final email (epoch 6) ends its second wait at 12:00
    ref.freshness.filter(_.stage == "journey").map(f => (f.epoch, logical(f, f.reaction))) shouldBe
      Seq(1 -> Nil, 2 -> Nil, 3 -> Seq(0L, 0L), 4 -> Seq(0L, 0L, 0L), 5 -> Nil, 6 -> Seq(0L))

  end checkFreshness

  private def checkMaintenance(arms: Seq[CdpBenchArm]): Unit =
    def rec(a: CdpBenchArm, epoch: Int, table: String): CdpMaintenance =
      a.maintenance.find(m => m.epoch == epoch && m.table == table).get
    val ref = arms.head
    val inc = arms.find(_.strategy == CdpStrategy.L1).get
    Seq(ref, inc).foreach { a =>
      rec(a, 0, "events").refreshAction shouldBe "reinitialize"
      clock.foreach { e =>
        rec(a, e.epoch, "events").rowsTotal shouldBe a.stats(e).toMap.apply("events_total")
        rec(a, e.epoch, "intents").refreshAction shouldBe "incremental"
      }
    }
    // Both rewrite the event table every epoch: L0 recomputes it, and L1 saves it without the
    // erased events (a Flow stage can't delete rows)
    val ref2 = rec(ref, 2, "events")
    (ref2.refreshAction, ref2.rowsCarried, ref2.rowsInserted) shouldBe ("full", 0L, ref2.rowsTotal)
    val inc2 = rec(inc, 2, "events")
    (inc2.refreshAction, inc2.rowsInserted, inc2.rowsDeleted, inc2.rowsCarried) shouldBe
      ("incremental", inc2.rowsTotal, rec(inc, 1, "events").rowsTotal, 0L)
    // Epoch 3 seals nothing
    rec(inc, 3, "events").refreshAction shouldBe "no_data"
    rec(ref, 3, "events").refreshAction shouldBe "full"
    (rec(inc, 3, "events").stateBytes > 0) shouldBe true
    (rec(inc, 6, "events").versions > 1) shouldBe true

  end checkMaintenance

  test("replay clock, percentiles, and file diffs") {
    CdpPercentile.of(IndexedSeq.empty, 0.5) shouldBe None
    val v = (1 to 100).map(_.toDouble)
    CdpPercentile.levels.map((_, q) => CdpPercentile.of(v, q)) shouldBe
      Seq(Some(50.0), Some(95.0), Some(99.0))
    CdpPercentile.of(IndexedSeq(7.0), 0.99) shouldBe Some(7.0)

    // Epoch (09:30, 10:00] ready at 10:00, started 20 s late, committing 5 s later
    val e = CdpEpoch(2, epochSec("2026-03-02 09:30:00"), epochSec("2026-03-02 10:00:00"))
    val f = CdpFreshness.of(
      "L0",
      e,
      "prep",
      e.cutoff + 20.0,
      e.cutoff + 25.0,
      1825,
      Seq((e.cutoff - 100, e.cutoff - 160)),
      Seq(e.cutoff)
    )
    (f.queueSec, f.maxLagSec, f.targetHit) shouldBe (20.0, 1825.0, true)
    (f.pipelineLag, f.endToEndLag, f.reaction) shouldBe
      (IndexedSeq(125.0), IndexedSeq(185.0), IndexedSeq(25.0))
    f.copy(targetLagSec = 1824).targetHit shouldBe false

    val before = CdpTableState(3, Map("a" -> (10L, 100L), "b" -> (5L, 50L)))
    val after  = CdpTableState(4, Map("b" -> (5L, 50L), "c" -> (7L, 70L)))
    after.changesSince(Some(before)) shouldBe (7L, 10L, 5L)
    after.changesSince(None) shouldBe (12L, 0L, 0L)
    (after.rows, after.bytes) shouldBe (12L, 120L)
  }

  test("sustainable speed-up and crossover change-set fraction from epoch costs") {
    import CdpCapacity.*
    // Ready every 10 s: a 12 s epoch delays the next, which catches up
    queueDelays(IndexedSeq(5.0, 12.0, 5.0, 5.0), 10.0) shouldBe IndexedSeq(0.0, 0.0, 2.0, 0.0)
    // Epochs of 2 s at a 10 s interval sustain a stream 5 times faster, not 6
    val twoSec = IndexedSeq.fill(20)(2.0)
    sustains(twoSec, 10.0, 5.0) shouldBe true
    sustains(twoSec, 10.0, 6.0) shouldBe false
    speedup(twoSec, 10.0).map(math.round) shouldBe Some(5L)
    speedup(IndexedSeq.empty, 10.0) shouldBe None
    // A backlog that keeps growing isn't sustained even when p95 fits: 19 short epochs and a long
    // last one leave the last epoch waiting
    val tail = IndexedSeq.fill(19)(1.0) :+ 30.0
    speedup(tail, 10.0).forall(k => queueDelays(tail, 10.0 / k).last <= 10.0 / k) shouldBe true

    crossover(Seq(0.01 -> 0.2, 0.1 -> 0.5, 1.0 -> 1.5)).get shouldBe "32%"
    crossover(Seq(0.01 -> 0.2, 0.1 -> 0.5)) shouldBe Some("> 10%")
    crossover(Seq(0.01 -> 1.2, 0.1 -> 1.5)) shouldBe Some("<= 1.00%")
    crossover(Nil) shouldBe None
    geometricMean(Seq(0.25, 1.0)).map(v => math.round(v * 100)) shouldBe Some(50L)

    // The report of two scales: rows of the reference and L1 at two intervals each
    def row(f: String, sf: Double, i: Long, s: String, a: String, ms: Double, frac: Double) =
      CdpSweepRow(f, sf, 300, i, 7 * i, 7, s, a, 0, ms, Some(ms), ms, frac, Some(i / ms), 0.5)
    val rows =
      for
        (f, sf) <- Seq("sf-a" -> 0.0001, "sf-b" -> 0.001)
        (i, fr) <- Seq(3600L -> 0.01, 86400L -> 0.2)
        s       <- Seq("L0", "L1")
        a       <- CdpBenchSweep.applications :+ "epoch"
      yield row(
        f,
        sf,
        i,
        s,
        a,
        if s == "L0" then
          100.0
        else if i == 3600L then
          30.0
        else
          150.0
        ,
        fr
      )
    val md = CdpBenchSweep.capacityMarkdown(rows, withRatios = true)
    md shouldContain
      "| sf0.0001, 300 events/day | 1h | L1 | 120 | 30.0 | 120 | 60.0 | yes | events (30.0 s) |"
    md shouldContain "| sf0.001, 300 events/day | L1 | events | 1.00%–20% | 0.30–1.50 | 5.74% |"
    md shouldContain "| geo mean |"
    // Rows read back from sweep.tsv as written
    val tsv = Files.createTempFile("sweep", ".tsv")
    Files.writeString(tsv, (CdpSweepRow.header +: rows.map(_.toTsv)).mkString("", "\n", "\n"))
    CdpSweepRow.read(tsv).map(r => (r.fixtureId, r.intervalSec, r.strategy, r.application)) shouldBe
      rows.map(r => (r.fixtureId, r.intervalSec, r.strategy, r.application))
  }

  test(
    "run every epoch in every strategy, agree with the reference, and match the expected state"
  ) {
    requireFullTests(ignore)
    runAndCheck(tinyRun, newRunId("tiny"))
  }

  test("bind a Parquet copy of the tiny fixture to the same raw tables") {
    requireFullTests(ignore)
    val runId = newRunId("tiny-parquet")
    val dir   = Paths.get("target", "cdp-bench", runId, "tiny-parquet")
    Files.createDirectories(dir.resolve("truth"))
    withArm(s"${runId}-convert") { a =>
      Seq(
        "customers",
        "attribute_updates",
        "deletion_requests",
        "snapshot_events",
        "stream_events",
        "truth/identities"
      ).foreach { t =>
        // Relative paths resolve against the arm's work folder
        a.execute(
          s"from '${Paths.get(tinyRun.dataDir, s"${t}.csv").toAbsolutePath}' save to '${dir
              .toAbsolutePath}/${t}.parquet'"
        )
      }
    }
    // A Parquet folder needs a manifest naming the fixture
    intercept[WvletLangException] {
      checkFixture(tinyRun.withDataDir(dir.toString))
    }.getMessage shouldContain "manifest.json"
    Files.writeString(dir.resolve("manifest.json"), s"""{ "fixture_id": "${tinyRun.fixtureId}" }""")
    dataFile(dir.toString, "customers").toString shouldContain ".parquet"
    runAndCheck(tinyRun.withDataDir(dir.toString), runId)
  }

  test("exit the recovery journey and leave the audience on an email unsubscribe") {
    requireFullTests(ignore)
    // A copy of the tiny fixture with one more delivery: c002 unsubscribes at 10:20 (epoch 3)
    val runId = newRunId("unsubscribe")
    val dir   = Paths.get("target", "cdp-bench", runId, "tiny-unsubscribe")
    Files.createDirectories(dir.resolve("truth"))
    Seq(
      "customers.csv",
      "attribute_updates.csv",
      "deletion_requests.csv",
      "snapshot_events.csv",
      "truth/identities.csv"
    ).foreach { f =>
      Files.copy(Paths.get(tinyRun.dataDir, f), dir.resolve(f))
    }
    Files.writeString(
      dir.resolve("stream_events.csv"),
      Files.readString(Paths.get(tinyRun.dataDir, "stream_events.csv")) +
        "e116,,c002,m-0201,email,email_unsubscribe,,,,2026-03-02 10:20:00,2026-03-02 10:21:00\n"
    )
    Files.writeString(dir.resolve("manifest.json"), """{ "fixture_id": "cdp-bench-tiny-unsub" }""")
    val run = tinyRun.withDataDir(dir.toString).withFixtureId("cdp-bench-tiny-unsub")
    withArm(runId, CdpStrategy.L0, run) { ref =>
      withArm(runId, CdpStrategy.L1Retract, run) { inc =>
        Seq(ref, inc).foreach(_.init())
        val oracle = CdpOracle(run)
        try run
            .clock
            .take(4)
            .foreach { e =>
              Seq(ref, inc).foreach { a =>
                a.offer(e)
                a.prep(e)
                a.journey(e)
              }
              val refOutputs = assertAgree(ref, Seq(inc), e)
              oracle.epoch(e)
              CdpOracle.assertAgree(ref.arm, refOutputs, oracle, e)
            }
        finally oracle.close()
        def t(hhmm: String): String = epochSec(s"2026-03-02 ${hhmm}:00").toString
        // c002 entered at 10:00 and opted out at 10:30, so it gets no recovery intent at 11:00
        recoveryState(ref).filter(_.head == "c002") shouldBe
          Seq(Seq("c002", "opted_out", t("10:00"), t("11:00"), t("10:30")))
        recoveryIntents(ref) shouldBe Seq.empty
        audienceMembers(ref).filter(_(0) == "cart_email") shouldBe Seq(Seq("cart_email", "c:c005"))
      }
    }
  }

  test("reach a journey goal through the profile's goal audience") {
    requireFullTests(ignore)
    // A copy of the tiny fixture with two more purchases: c002 buys at 09:50 (epoch 2), before it
    // enters both journeys at 10:00, and c003's device buys anonymously at 10:05 (epoch 3)
    val runId = newRunId("goal")
    val dir   = Paths.get("target", "cdp-bench", runId, "tiny-goal")
    Files.createDirectories(dir.resolve("truth"))
    Seq(
      "customers.csv",
      "attribute_updates.csv",
      "deletion_requests.csv",
      "snapshot_events.csv",
      "truth/identities.csv"
    ).foreach { f =>
      Files.copy(Paths.get(tinyRun.dataDir, f), dir.resolve(f))
    }
    Files.writeString(
      dir.resolve("stream_events.csv"),
      Files.readString(Paths.get(tinyRun.dataDir, "stream_events.csv")) +
        "e117,a-3b7e,c002,s-0201,ios,purchase,sku-2201,18.00,USD,2026-03-02 09:50:00,2026-03-02 09:51:00\n" +
        "e118,a-c18f,,s-0301,android,purchase,sku-3301,2500,JPY,2026-03-02 10:05:00,2026-03-02 10:06:00\n"
    )
    Files.writeString(dir.resolve("manifest.json"), """{ "fixture_id": "cdp-bench-tiny-goal" }""")
    val run = tinyRun.withDataDir(dir.toString).withFixtureId("cdp-bench-tiny-goal")
    withArm(runId, CdpStrategy.L0, run) { ref =>
      withArm(runId, CdpStrategy.L1Retract, run) { inc =>
        Seq(ref, inc).foreach(_.init())
        run
          .clock
          .take(4)
          .foreach { e =>
            Seq(ref, inc).foreach { a =>
              a.offer(e)
              a.prep(e)
              a.journey(e)
            }
            assertAgree(ref, Seq(inc), e)
          }
        def t(hhmm: String): String = epochSec(s"2026-03-02 ${hhmm}:00").toString
        // purchased at 10:30 holds both purchases: c002's from before its entry counts, and so
        // does the anonymous purchase on c003's device, which is c003's profile
        journeyState(ref).filter(r => r.head == "c002" || r.head == "c003") shouldBe
          Seq(
            Seq("c002", "converted", t("10:00"), t("11:00"), t("11:00"), t("10:30")),
            Seq("c003", "converted", t("09:30"), t("10:30"), t("10:30"), t("10:30"))
          )
        intents(ref) shouldBe Seq(Seq("3", "c006", "reminder"), Seq("4", "c004", "reminder"))
        recoveryState(ref).filter(_.head == "c002") shouldBe
          Seq(Seq("c002", "purchased", t("10:00"), t("11:00"), t("10:30")))
        recoveryIntents(ref) shouldBe Seq.empty
      }
    }
  }

  // A copy of the tiny fixture under target/ with some files replaced or extended
  private def variant(runId: String, name: String, replace: Map[String, String]): CdpRun =
    val dir = Paths.get("target", "cdp-bench", runId, name)
    Files.createDirectories(dir.resolve("truth"))
    Seq(
      "customers.csv",
      "attribute_updates.csv",
      "deletion_requests.csv",
      "snapshot_events.csv",
      "stream_events.csv",
      "truth/identities.csv"
    ).foreach { f =>
      replace.get(f) match
        case Some(text) =>
          Files.writeString(dir.resolve(f), text)
        case None =>
          Files.copy(Paths.get(tinyRun.dataDir, f), dir.resolve(f))
    }
    Files.writeString(dir.resolve("manifest.json"), s"""{ "fixture_id": "cdp-bench-${name}" }""")
    tinyRun.withDataDir(dir.toString).withFixtureId(s"cdp-bench-${name}")

  // Run every epoch of `run` in each strategy, checking that they agree with the first and that
  // the first agrees with the oracle after every epoch
  private def runAgreeing(runId: String, run: CdpRun, strategies: Seq[CdpStrategy])(
      check: (CdpEpoch, CdpBenchArm) => Unit
  ): Unit =
    val arms   = strategies.map(s => CdpBenchArm(s, newDbPath(runId, s.name), run))
    val oracle = CdpOracle(run)
    try
      arms.foreach(_.init())
      run
        .clock
        .foreach { e =>
          arms.foreach { a =>
            a.offer(e)
            a.prep(e)
            a.journey(e)
          }
          val refOutputs = assertAgree(arms.head, arms.tail, e)
          oracle.epoch(e)
          CdpOracle.assertAgree(arms.head.arm, refOutputs, oracle, e)
          check(e, arms.head)
        }
    finally
      arms.foreach(_.close())
      oracle.close()

  private def read(f: String): String = Files.readString(Paths.get(tinyRun.dataDir, f))

  test("erase a customer's records up to its request and keep later ones") {
    requireFullTests(ignore)
    // c005 asks for erasure at 11:25 (epoch 5), instead of c003 at 11:45. That erases its CRM record,
    // its events up to then (e005, e113, e108, e109), and the anonymous cart e112 of a-e5c3, the
    // device it logged in on. A retry of e109 at 11:40 (epoch 6) is a later record: it comes back
    // as c005's only event, now a customer without a CRM record, on a-e5c3
    val runId = newRunId("erasure")
    val run   = variant(
      runId,
      "tiny-erasure",
      Map(
        "deletion_requests.csv" -> "customer_id,received_at\nc005,2026-03-02 11:25:00\n",
        "stream_events.csv"     -> (
          read("stream_events.csv") +
            "e109,a-e5c3,c005,s-0108,web,purchase,sku-5120,35.90,EUR,2026-03-02 11:20:27," +
            "2026-03-02 11:40:00\n"
        )
      )
    )
    runAgreeing(runId, run, Seq(CdpStrategy.L0, CdpStrategy.L1, CdpStrategy.L1Retract)) {
      (e, ref) =>
        def keys = components(ref).filter(_.head == "c:c005")
        if e.epoch == 4 then
          // c005 is in both journeys and, with its 10:50 cart, in the cart window
          journeyState(ref).map(_.head) shouldContain "c005"
          cartWindow(ref).map(_(1)) shouldContain "c005"
        if e.epoch == 5 then
          keys shouldBe Seq.empty
          profiles(ref).map(_.head) shouldNotContain "c:c005"
          events(ref).map(_.head).filter(Set("e005", "e108", "e109", "e112", "e113")) shouldBe
            Seq.empty
          cartWindow(ref).map(_(1)) shouldNotContain "c005"
          journeyState(ref).map(_.head) shouldNotContain "c005"
          recoveryState(ref).map(_.head) shouldNotContain "c005"
          ref.stats(e).toMap.apply("erased_customers") shouldBe 1L
        if e.epoch == 6 then
          keys shouldBe Seq(Seq("c:c005", "c:c005 d:a-e5c3"))
          profiles(ref).filter(_.head == "c:c005") shouldBe
            Seq(Seq("c:c005", "c005", "null", "null", "null", "null", "null", "null"))
          profileEvents(ref).filter(_(1) == "c:c005") shouldBe
            Seq(Seq("orders", "c:c005", "e109"), Seq("web", "c:c005", "e109"))
          audienceMembers(ref).filter(_(1) == "c:c005") shouldBe Seq(Seq("purchased", "c:c005"))
    }
  }

  test("pick attribute values by the merge policy") {
    requireFullTests(ignore)
    // One more update: c005 recorded `lapsing` on 2026-02-01, before its CRM record (2026-03-01),
    // arriving at 09:10. With c004's late, older `lapsing` (arrival 11:40), the policies differ at
    // 12:00: by event time c005 is `new` and c004 `active`; by arrival both are `lapsing`; by
    // source priority c005 is `lapsing` and c004 `active`
    val expected = Map(
      "event_time"      -> ("active", "new"),
      "arrival"         -> ("lapsing", "lapsing"),
      "source_priority" -> ("active", "lapsing")
    )
    CdpRun
      .mergePolicies
      .foreach { policy =>
        val runId = newRunId(s"merge-${policy}")
        val run   = variant(
          runId,
          s"tiny-merge-${policy}",
          Map(
            "attribute_updates.csv" -> (
              read("attribute_updates.csv") +
                "c005,lapsing,,,2026-02-01 00:00:00,2026-03-02 09:10:00\n"
            )
          )
        ).withMergePolicy(policy)
        runAgreeing(runId, run, Seq(CdpStrategy.L0, CdpStrategy.L1)) { (e, ref) =>
          if e.epoch == 6 then
            val (c004, c005)             = expected(policy)
            def stage(p: String): String = profiles(ref).find(_.head == p).get(4)
            (stage("c:c004"), stage("c:c005")) shouldBe (c004, c005)
            // c004's email opt-in comes from its 11:20 update under every policy
            profiles(ref).find(_.head == "c:c004").get(7) shouldBe
              epochSec("2026-03-02 11:20:00").toString
            val reachable = audienceMembers(ref).filter(_.head == "email_reachable").map(_(1))
            reachable.contains("c:c004") shouldBe (c004 == "active")
            reachable.contains("c:c005") shouldBe (c005 == "new")
        }
      }
  }

  test("evaluate audience rules given as data, the same in L0 and L1") {
    requireFullTests(ignore)
    // The base audiences plus one audience per rule shape, with members derived by hand for the
    // last epoch (cutoff 12:00, after c003's erasure left c007 as profile c:c007) from
    // expected/profiles.csv, profile_events.csv, and profile_attributes_computed.csv
    val w     = 60 * 60L
    val extra = Seq(
      // An Or of two groups: country JP, or country DE and lifecycle new
      CdpAudienceRule("jp_or_de_new", 1, 1, "attribute", attribute = "country", value = "JP"),
      CdpAudienceRule("jp_or_de_new", 2, 1, "attribute", attribute = "country", value = "DE"),
      CdpAudienceRule(
        "jp_or_de_new",
        2,
        2,
        "attribute",
        attribute = "lifecycle_stage",
        value = "new"
      ),
      // At least three web events ever
      CdpAudienceRule("web_three", 1, 1, "events", eventSource = "web", minCount = 3),
      // A purchase of any source in the last hour
      CdpAudienceRule(
        "recent_buyer",
        1,
        1,
        "events",
        eventSource = "orders",
        windowSec = w,
        minCount = 1
      ),
      // A reference without any purchase
      CdpAudienceRule("reachable_no_order", 1, 1, "audience", ref = "reachable"),
      CdpAudienceRule(
        "reachable_no_order",
        1,
        2,
        "events",
        negate = true,
        eventSource = "orders",
        minCount = 1
      ),
      // A negated reference
      CdpAudienceRule("web_elsewhere", 1, 1, "audience", ref = "web_three"),
      CdpAudienceRule("web_elsewhere", 1, 2, "audience", negate = true, ref = "jp_or_de_new"),
      // A computed attribute of at least a number: 40.00 or more spent ever, in cents
      CdpAudienceRule("big_spender", 1, 1, "computed", attribute = "spend_ever", minCount = 4000),
      // A computed attribute's text: the most frequent product in the window
      CdpAudienceRule("fan_2210", 1, 1, "computed", attribute = "top_product", value = "sku-2210")
    )
    val run   = tinyRun.withAudienceRules(CdpAudienceRules.base(w) ++ extra)
    val runId = newRunId("rules")
    withArm(runId, CdpStrategy.L0, run) { ref =>
      withArm(runId, CdpStrategy.L1, run) { inc =>
        Seq(ref, inc).foreach(_.init())
        run
          .clock
          .foreach { e =>
            Seq(ref, inc).foreach { a =>
              a.offer(e)
              a.prep(e)
              a.journey(e)
            }
            assertAgree(ref, Seq(inc), e)
          }
        // The base audiences keep their hand-derived members
        val base = CdpAudienceRules.names(CdpAudienceRules.base(w)).toSet
        audienceMembers(ref).filter(m => base.contains(m.head)) shouldBe
          expected("audience_members.csv", 6)
        audienceMembers(ref).filterNot(m => base.contains(m.head)) shouldBe
          Seq(
            Seq("big_spender", "c:c001"),
            Seq("fan_2210", "c:c004"),
            Seq("jp_or_de_new", "c:c004"),
            Seq("jp_or_de_new", "c:c005"),
            Seq("jp_or_de_new", "c:c007"),
            Seq("reachable_no_order", "c:c004"),
            Seq("reachable_no_order", "c:c007"),
            Seq("recent_buyer", "c:c005"),
            Seq("web_elsewhere", "c:c001"),
            Seq("web_three", "c:c001"),
            Seq("web_three", "c:c004"),
            Seq("web_three", "c:c005")
          )
        // Every audience has a churn row, an empty one too
        ref.stats(clock.last).map(_._1).count(_.startsWith("audience_entered_")) shouldBe
          CdpAudienceRules.baseCount + 7
      }
    }
  }

  test("refuse audience rules the flows can't evaluate") {
    val base = CdpAudienceRules.base(3600L)
    // A group with only a negated condition
    intercept[WvletLangException] {
      CdpAudienceRules.validate(
        base :+ CdpAudienceRule("no_buyer", 1, 1, "events", negate = true, minCount = 1)
      )
    }
    // A reference to an audience that has references itself
    intercept[WvletLangException] {
      CdpAudienceRules.validate(
        base :+ CdpAudienceRule("nested", 1, 1, "audience", ref = "cart_email")
      )
    }
    // A raw source instead of an event source
    intercept[WvletLangException] {
      CdpAudienceRules.validate(
        base :+ CdpAudienceRule("ios_users", 1, 1, "events", eventSource = "ios", minCount = 1)
      )
    }
    // An attribute profiles don't have
    intercept[WvletLangException] {
      CdpAudienceRules.validate(
        base :+ CdpAudienceRule("by_phone", 1, 1, "attribute", attribute = "phone", value = "x")
      )
    }
    // A computed attribute the run doesn't define
    intercept[WvletLangException] {
      CdpAudienceRules.validate(
        base :+ CdpAudienceRule("loyal", 1, 1, "computed", attribute = "visits", minCount = 3)
      )
    }
  }

  test("refuse computed attributes the flows can't compute") {
    val base = CdpComputedAttributes.base(3600L)
    CdpComputedAttributes.validate(base)
    CdpComputedAttributes.names(base).size shouldBe CdpComputedAttributes.functions.size + 1
    // A repeated name
    intercept[WvletLangException] {
      CdpComputedAttributes.validate(base :+ CdpAttributeDef("last_seen", "count"))
    }
    // A function that reads no field, given one
    intercept[WvletLangException] {
      CdpComputedAttributes.validate(base :+ CdpAttributeDef("n", "count", field = "product_id"))
    }
    // A sum of a text field
    intercept[WvletLangException] {
      CdpComputedAttributes.validate(base :+ CdpAttributeDef("s", "sum", field = "currency"))
    }
    // An unknown function
    intercept[WvletLangException] {
      CdpComputedAttributes.validate(base :+ CdpAttributeDef("m", "median", field = "amount"))
    }
  }

  test("curate generated audiences whose estimated sizes spread over 0.1%-30%") {
    // Candidates of a population of 100,000 keys: event counts at every 1% step of share, and a few
    // attribute values
    val events = (1 to 60).map(i =>
      CdpAudienceCandidate("events", "", "", "web", "page_view", 0, i, (60 - i + 1) * 1000L)
    ) ++
      (1 to 20).map(i => CdpAudienceCandidate("events", "", "", "orders", "", 604800, i, 2000L / i))
    val attrs = Seq(
      CdpAudienceCandidate("attribute", "country", "US", "", "", 0, 0, 40000),
      CdpAudienceCandidate("attribute", "country", "JP", "", "", 0, 0, 5000),
      CdpAudienceCandidate("attribute", "country", "IS", "", "", 0, 0, 120)
    )
    val candidates =
      CdpAudienceCandidate("population", "", "", "", "", 0, 0, 100000) +: (events ++ attrs)
    val rules = CdpAudienceRules.curated(24, 3600L, candidates)
    CdpAudienceRules.names(rules).size shouldBe 24
    CdpAudienceRules.names(rules).take(CdpAudienceRules.baseCount) shouldBe
      CdpAudienceRules.names(CdpAudienceRules.base(3600L))
    // Deterministic for the same candidates
    CdpAudienceRules.curated(24, 3600L, candidates) shouldBe rules
    // Every rule kind and shape appears
    rules.map(_.kind).distinct.sorted shouldBe Seq("attribute", "audience", "events")
    rules.exists(r => r.audience.startsWith("g") && r.grp == 2) shouldBe true
    rules.exists(r => r.audience.startsWith("g") && r.negate) shouldBe true
    // An Or never repeats one event family at two thresholds: the weaker one alone is the same
    rules
      .filter(r => r.kind == "events" && r.audience.startsWith("g"))
      .groupBy(_.audience)
      .values
      .foreach { rs =>
        rs.map(r => (r.eventSource, r.eventType, r.windowSec)).distinct.size shouldBe rs.size
      }
    // A dataset too small for the requested count is refused, not silently short
    intercept[WvletLangException] {
      CdpAudienceRules.curated(500, 3600L, candidates)
    }
  }

  test("an empty tick expires waits and emits intents") {
    withArm(newRunId("empty-tick")) { inc =>
      inc.init()
      clock
        .take(3)
        .foreach { e =>
          inc.offer(e)
          inc.prep(e)
          inc.journey(e)
        }
      // Epoch 3 lands no arrivals
      text(
        inc.rows(s"from cdp.main.landing\nwhere arrival_sec > ${clock(1).cutoff}\nagg _.count as n")
      ) shouldBe Seq(Seq("0"))
      journeyState(inc) shouldBe expectedState(3)
      intents(inc) shouldBe Seq(Seq("3", "c003", "reminder"), Seq("3", "c006", "reminder"))
    }
  }

  test("cap unification passes in the baseline and report what the cap loses") {
    requireFullTests(ignore)
    // Every epoch converges in one pass but epoch 5, where device a-c18f links c003 and c007:
    // pass 1 moves c007 under c003, pass 2 moves e:c007@example.com, and pass 3 adds nothing. A
    // cap of 1 leaves e:c007@example.com on c:c007: one unconverged edge, one split person. B's
    // epoch 5 is incremental, so it stops after pass 2, converged without knowing it
    withArm(newRunId("unify-l0"), CdpStrategy.L0) { ref =>
      withArm(newRunId("unify-b3"), CdpStrategy.B) { b3 =>
        withArm(newRunId("unify-b1"), CdpStrategy.B, tinyRun.withMergeIterations(1)) { b1 =>
          val arms = Seq(ref, b3, b1)
          arms.foreach(_.init())
          clock.foreach { e =>
            arms.foreach { a =>
              a.offer(e)
              a.prep(e)
              a.journey(e)
            }
            assertPrepAgree(ref, b3, e)
            val unconverged =
              if e.epoch == 5 then
                1
              else
                0
            unconvergedEdges(b1) shouldBe unconverged
            splitPersons(ref, b1) shouldBe unconverged
          }
          def passes(a: CdpBenchArm): Seq[Seq[String]] = text(a.rows("""from cdp.main.unify_passes
              |select epoch, pass, updated_count
              |order by epoch, pass""".stripMargin))
          passes(ref) shouldBe
            (1 to 6).flatMap { epoch =>
              if epoch == 5 then
                Seq(Seq("5", "1", "1"), Seq("5", "2", "1"), Seq("5", "3", "0"))
              else
                Seq(Seq(epoch.toString, "1", "0"))
            }
          passes(b3) shouldBe passes(ref).filterNot(_ == Seq("5", "3", "0"))
          passes(b1).filter(_.head == "5") shouldBe Seq(Seq("5", "1", "1"))
          // B refreshes in full at epoch 1 and at epoch 6, which erases c003; epochs 2-5 read
          // only the event pairs that arrived after the last mark
          def marks(a: CdpBenchArm): Seq[Seq[String]] = text(a.rows("""from cdp.main.unify_marks
              |where epoch > 0
              |select epoch, since_sec >= 0 as incremental, source_rows
              |order by epoch""".stripMargin))
          marks(b3).map(_.take(2)) shouldBe
            (1 to 6).map(epoch => Seq(epoch.toString, (epoch != 1 && epoch != 6).toString))
          marks(ref).map(_(1)).distinct shouldBe Seq("false")
          marks(b3)
            .zip(marks(ref))
            .foreach { (b, r) =>
              if b(1) == "true" then
                b(2).toLong < r(2).toLong shouldBe true
              else
                b(2) shouldBe r(2)
            }
        }
      }
    }
  }

  test("lead each source row by the key priority given as run data") {
    // Email first: the six CRM records with an email lead by it, so pass 1 moves each email under
    // its customer (led by the customer's events), pass 2 moves the three phones under those
    // emails, and pass 3 adds nothing. The components keep their smallest leader, the customer
    val run = tinyRun.withKeyPriority(Seq("email", "customer_id", "phone", "anonymous_id"))
    withArm(newRunId("unify-email-first"), CdpStrategy.L0, run) { a =>
      a.init()
      val e = clock.head
      a.offer(e)
      a.prep(e)
      components(a) shouldBe expectedIdentity(e.epoch)
      // The operator labels components by their smallest node; L2-uf must still follow leaders
      withArm(newRunId("unify-email-first-uf"), CdpStrategy.L2UF, run) { uf =>
        uf.init()
        uf.offer(e)
        uf.prep(e)
        def lookup(x: CdpBenchArm): Seq[Seq[String]] = text(x.rows("""from cdp.main.id_lookup
            |select id_type, id, canonical_id
            |order by id_type, id""".stripMargin))
        lookup(uf) shouldBe lookup(a)
      }
      text(a.rows("""from cdp.main.unify_passes
          |select epoch, pass, updated_count
          |order by pass""".stripMargin)) shouldBe
        Seq(Seq("1", "1", "6"), Seq("1", "2", "3"), Seq("1", "3", "0"))
    }
  }

  test("keep persistent ids through merges and report which ids change") {
    // Canonical and persistent ids change together on the tiny fixture. Epoch 4: anonymous device
    // a-e5c3 logs in as c005 and joins its group. Epoch 5: device a-c18f links c007 (created
    // 2026-03-01) to c003 (created 2026-02-27), so c007's two identifiers move to c003's group,
    // whose oldest identifier is c:c003 (its email has the same creation time and sorts after it).
    // Epoch 6 erases c003, so c007's group, now with the device, is named by c:c007 again
    withArm(newRunId("unify-persistent"), CdpStrategy.L0) { a =>
      a.init()
      val changed = clock.map { e =>
        a.offer(e)
        a.prep(e)
        a.journey(e)
        val u = a.unifyEpoch(e)
        (u.canonicalChanged, u.persistentChanged)
      }
      changed shouldBe Seq((0L, 0L), (0L, 0L), (0L, 0L), (1L, 1L), (2L, 2L), (3L, 3L))
      text(a.rows("""from cdp.main.persistent_id_lookup
          |where persistent_id = 'c:c007'
          |select id
          |order by id""".stripMargin)).map(_.head) shouldBe
        Seq("a-c18f", "c007", "c007@example.com")
      text(a.rows("""from cdp.main.unify_master
          |where canonical_id = 'c:c007'
          |select persistent_id, customer_id, ids""".stripMargin)) shouldBe
        Seq(Seq("c:c007", "c007", "3"))
    }
  }

  test("count each segment once per build, and report B's double count after a rule change") {
    // purchased counts orders ever instead of in the window
    val changed = CdpAudienceRules
      .base(tinyRun.windowSec)
      .map(r =>
        if r.audience == "purchased" then
          r.withWindowSec(0)
        else
          r
      )
    def rows(a: CdpBenchArm, q: String): Seq[Seq[String]] = text(a.rows(q))
    val ruleChange                                        =
      "from cdp.main.segment_statistics\nwhere job = 'rule_change'\nselect epoch, segment, size"
    val runs = Seq(CdpStrategy.B, CdpStrategy.L0).map { s =>
      withArm(newRunId(s"statistics-${s.name}"), s) { a =>
        a.init()
        val Seq(e1, e2) = clock.take(2)
        a.offer(e1)
        a.prep(e1)
        a.journey(e1)
        a.offer(e2)
        a.prep(e2)
        // A rule edit while the second build runs: in its period, after the first build's
        // statistics
        a.changeRules(changed, e2.cutoff)
        a.journey(e2)
        (a.auditStatistics(), rows(a, ruleChange))
      }
    }
    val Seq((bAudit, bChange), (l0Audit, l0Change)) = runs
    // B appends the rule change's count to the first build, then its dedupe skips the segment
    // in the second build; L0 replaces the row, and its one pass counts every segment
    bAudit shouldBe Seq((1, "purchased", 2L), (2, "purchased", 0L))
    l0Audit shouldBe Nil
    bChange shouldBe l0Change
    bChange.map(_.take(2)) shouldBe Seq(Seq("1", "purchased"))
  }

  test("refuse a replayed epoch without publishing anything") {
    withArm(newRunId("replay")) { inc =>
      inc.init()
      val e = clock.head
      inc.offer(e)
      inc.prep(e)
      inc.journey(e)
      val before = inc.head
      val state  = journeyState(inc)
      intercept[WvletLangException] {
        inc.prep(e)
      }
      intercept[WvletLangException] {
        inc.journey(e)
      }
      inc.head shouldBe before
      journeyState(inc) shouldBe state
      inc.metrics.takeRight(2).map(_.status) shouldBe Seq("rejected", "rejected")
    }
  }

  test("commit each intent once when a failed journey block is retried") {
    withArm(newRunId("retried-journey")) { inc =>
      inc.init()
      clock
        .take(3)
        .foreach { e =>
          inc.offer(e)
          inc.prep(e)
          inc.journey(e)
        }
      // Epoch 4 issues reminders and a recovery intent; its block fails after both journeys ran
      val e4 = clock(3)
      inc.offer(e4)
      val vPrep = inc.prep(e4)
      intercept[WvletLangException] {
        inc.journey(e4, extraAudit = "from cdp.main.intents\ntest _.size should be 0")
      }
      inc.head shouldBe vPrep
      intents(inc).filter(_.head == "4") shouldBe Seq.empty
      recoveryIntents(inc) shouldBe Seq.empty

      // The retried block commits each intent of the epoch once, in both journeys
      inc.journey(e4) shouldBe vPrep + 1
      // c003's reminder of epoch 3 is still there: its erasure comes in epoch 6
      intents(inc) shouldBe
        (Seq("3", "c003", "reminder") +: readCsv("tiny/expected/intents.csv")._2).filter(
          _.head.toInt <= 4
        )
      recoveryIntents(inc) shouldBe
        readCsv("tiny/expected/recovery_intents.csv")._2.filter(_.head.toInt <= 4)
      Seq(intents(inc), recoveryIntents(inc)).foreach { rows =>
        val keys = rows.map(r => (r(1), r(2)))
        keys.distinct.size shouldBe keys.size
      }
      // A second retry is refused and publishes nothing
      intercept[WvletLangException] {
        inc.journey(e4)
      }
      inc.head shouldBe vPrep + 1
    }
  }

  test("publish none of a journey's writes when a verification fails") {
    withArm(newRunId("failed-audit")) { inc =>
      inc.init()
      clock
        .take(2)
        .foreach { e =>
          inc.offer(e)
          inc.prep(e)
          inc.journey(e)
        }
      val e3 = clock(2)
      inc.offer(e3)
      val vPrep  = inc.prep(e3)
      val state  = journeyState(inc)
      val before = intents(inc)
      // An audit that the epoch's output can't pass: the flow's writes are discarded
      val err = intercept[WvletLangException] {
        inc.journey(e3, extraAudit = "from cdp.main.intents\ntest _.size should be 0")
      }
      err.getMessage shouldContain "should be 0"
      inc.head shouldBe vPrep
      journeyState(inc) shouldBe state
      intents(inc) shouldBe before
      text(inc.rows("from cdp.main.stats\nwhere epoch = 3\nagg _.count as n")) shouldBe
        Seq(Seq("0"))
      recoveryIntents(inc) shouldBe Seq.empty

      // The same epoch then runs and commits once the audit passes
      inc.journey(e3) shouldBe vPrep + 1
      journeyState(inc) shouldBe expectedState(3)
    }
  }

  // Run strategy B's tick over `defs` on the tiny fixture for the first `epochs` epochs
  // Run `defs` in B for `epochs` epochs, with L1-tick beside it keeping B's tick exactly
  private def withTick[A](name: String, defs: Seq[CdpJourneyDef], epochs: Int)(
      body: CdpBenchArm => A
  ): A =
    val run = tinyRun.withJourneyDefs(defs)
    withArm(newRunId(name), CdpStrategy.B, run) { b =>
      withArm(newRunId(s"${name}-l1"), CdpStrategy.L1Tick, run) { c =>
        Seq(b, c).foreach(_.init())
        clock
          .take(epochs)
          .foreach { e =>
            Seq(b, c).foreach { a =>
              a.offer(e)
              a.prep(e)
              a.journey(e)
            }
            assertTickAgree(b, c, e)
          }
      }
      body(b)
    }

  test("evaluate a journey definition with a date wait, a milestone, a jump, and re-entry") {
    requireFullTests(ignore)
    def t(hhmm: String): String = epochSec(s"2026-03-02 ${hhmm}:00").toString
    // Stage a waits until 10:30, then jumps to stage b, which pings and ends. A customer that
    // ended enters again while its cart is known
    val trial = CdpJourneyDef(
      journey = "trial",
      entryAudience = "cart_known",
      reentry = "after_exit",
      stages = Seq(
        CdpJourneyStage(
          stage = "a",
          milestoneAudience = "purchased",
          steps = Seq(
            CdpJourneyStep(
              "hold",
              "wait_date",
              Seq(CdpJourneyBranch("hop")),
              untilSec = t("10:30").toLong
            ),
            CdpJourneyStep("hop", "jump", targetStage = "b")
          )
        ),
        CdpJourneyStage(
          stage = "b",
          steps = Seq(
            CdpJourneyStep("ping", "activation", Seq(CdpJourneyBranch("fin")), action = "ping"),
            CdpJourneyStep("fin", "end")
          )
        )
      )
    )
    withTick("tick-trial", Seq(trial), 6) { b =>
      // Entered at 09:30 and 10:00, released at 10:30, jumped at 11:00 (pinged), and ended at
      // 11:30; c003 was erased at 12:00, c004 entered again at 12:00 with its cart, and c005
      // (entered at 11:00) jumped at 12:00
      CdpJourneyTick.positions(b) shouldBe
        Seq(
          Seq("trial", "c001", t("09:30"), "", "", "", "fin", t("11:30")),
          Seq("trial", "c002", t("10:00"), "", "", "", "fin", t("11:30")),
          Seq("trial", "c004", t("12:00"), "hold", t("12:00"), "", "", ""),
          Seq("trial", "c005", t("11:00"), "ping", t("12:00"), "", "", ""),
          Seq("trial", "c006", t("09:30"), "", "", "", "fin", t("11:30"))
        )
      CdpJourneyTick.actions(b) shouldBe
        Seq("c001", "c002", "c004", "c006").map(c => Seq("4", "trial", c, "ping", "ping")) :+
        Seq("6", "trial", "c005", "ping", "ping")
      // A jump moves the stage-a rows (with c001's and c005's purchase milestones); re-entry
      // moves every row of the earlier run
      val stageA = Seq("stage:a", "step:hold", "step:hop")
      CdpJourneyTick.history(b).map(r => (r(0), r(2), r(3), r(4))) shouldBe (
        ("milestone:a" +: stageA).map(n => ("4", "c001", "jump", n)) ++
          Seq("c002", "c004", "c006").flatMap(c => stageA.map(n => ("4", c, "jump", n))) ++
          Seq("journey", "stage:b", "step:fin", "step:ping").map(n =>
            ("6", "c004", "reentry", n)
          ) ++
          ("milestone:a" +: stageA).map(n => ("6", "c005", "jump", n))
      )
    }
  }

  test(
    "split a journey into A/B buckets by a stable hash in sticky, re-entry, and periodic modes"
  ) {
    def split(mode: String): CdpJourneyDef = CdpJourneyDef(
      journey = s"split_${mode}",
      entryAudience = "cart_known",
      salt = "s",
      stages = Seq(
        CdpJourneyStage(
          stage = "a",
          steps = Seq(
            CdpJourneyStep(
              "ab",
              "ab",
              Seq(
                CdpJourneyBranch("low", "bucket", bucketHi = 50),
                CdpJourneyBranch("high", "bucket", bucketLo = 50)
              ),
              abMode = mode,
              periodSec = 3600
            ),
            CdpJourneyStep("low", "end"),
            CdpJourneyStep("high", "end")
          )
        )
      )
    )
    val modes = Seq("sticky", "reentry", "periodic")
    withTick("tick-split", modes.map(split), 2) { b =>
      // The epoch-1 entrants (09:30) split at epoch 2 (10:00) by the bucket of their hash key
      val entered                   = epochSec("2026-03-02 09:30:00")
      val tick                      = epochSec("2026-03-02 10:00:00")
      def bucket(key: String): Long =
        b.rows(s"from [[1]] as t(x) select hash('${key}') % 100 as b").head.head.toString.toLong
      val want =
        for
          mode     <- modes
          customer <- Seq("c001", "c003", "c006")
        yield
          val suffix =
            mode match
              case "reentry" =>
                s":${entered}"
              case "periodic" =>
                s":${tick - tick % 3600}"
              case _ =>
                ""
          val side =
            if bucket(s"s:${customer}:ab${suffix}") < 50 then
              "low"
            else
              "high"
          (s"split_${mode}", customer, side)
      CdpJourneyTick
        .positions(b)
        .filter(_(7) == tick.toString)
        .map(r => (r(0), r(1), r(6))) shouldBe want.sorted
    }
  }

  test("move a customer parked at a periodic A/B step when a new period starts, in L1-tick too") {
    requireFullTests(ignore)
    // One branch takes buckets [0, 50); a customer in a higher bucket stays until a period's
    // bucket is lower. Buckets of hash('p:<customer>:ab:<period start>') % 100 at 10:00, 11:00,
    // and 12:00: c001 10, c002 57 13, c003 54 5, c004 10, c005 81 (11:00) 40, c006 28
    val periodic = CdpJourneyDef(
      journey = "periodic",
      entryAudience = "cart_known",
      salt = "p",
      stages = Seq(
        CdpJourneyStage(
          stage = "a",
          steps = Seq(
            CdpJourneyStep(
              "ab",
              "ab",
              Seq(CdpJourneyBranch("in", "bucket", bucketHi = 50)),
              abMode = "periodic",
              periodSec = 3600
            ),
            CdpJourneyStep("in", "end")
          )
        )
      )
    )
    withTick("tick-periodic", Seq(periodic), 6) { b =>
      // c003 was erased at epoch 6, with its rows
      CdpJourneyTick.positions(b).map(r => (r(1), r(6), r(7))) shouldBe
        Seq(
          ("c001", "in", "10:00"),
          ("c002", "in", "11:00"),
          ("c004", "in", "10:30"),
          ("c005", "in", "12:00"),
          ("c006", "in", "10:00")
        ).map((c, o, t) => (c, o, epochSec(s"2026-03-02 ${t}:00").toString))
    }
  }

  test("refuse journey definitions the tick can't evaluate") {
    def loop(next: String): CdpJourneyDef = CdpJourneyDef(
      journey = "loop",
      entryAudience = "cart_known",
      stages = Seq(
        CdpJourneyStage(
          "a",
          Seq(
            CdpJourneyStep("wait", "wait_duration", Seq(CdpJourneyBranch("check")), 60),
            CdpJourneyStep("check", "decision", Seq(CdpJourneyBranch(next))),
            CdpJourneyStep("done", "end")
          )
        )
      )
    )
    CdpJourneyDefs.validate(Seq(loop("done")))
    Seq(Seq(loop("wait")) -> "branch back", Seq(loop("nowhere")) -> "not a step", Nil -> "at least")
      .foreach { (defs, msg) =>
        intercept[WvletLangException] {
          CdpJourneyDefs.validate(defs)
        }.getMessage shouldContain msg
      }
  }

  test("refuse to publish a journey tick that fails an integrity check") {
    withArm(newRunId("tick-integrity"), CdpStrategy.B) { b =>
      b.init()
      val e1 = clock.head
      b.offer(e1)
      b.prep(e1)
      b.journey(e1)
      // An open step of a customer with no journey row
      b.execute("""from cdp.main.journey_tick_state
          |concat {
          |  from [['reminder', 'c999', 'step:wait', 0, -1, '']]
          |    as t(journey, customer_id, node, entered_sec, left_sec, outcome)
          |}
          |save to cdp.main.journey_tick_state""".stripMargin)
      val e2 = clock(1)
      b.offer(e2)
      val vPrep  = b.prep(e2)
      val before = CdpJourneyTick.positions(b)
      intercept[WvletLangException] {
        b.journey(e2)
      }
      b.head shouldBe vPrep
      CdpJourneyTick.positions(b) shouldBe before
    }
  }

  test("count anonymous carts as events but keep them out of the cart customers") {
    withArm(newRunId("anonymous")) { inc =>
      inc.init()
      val e = clock.head
      inc.offer(e)
      inc.prep(e)
      text(
        inc.rows("from cdp.main.events\nwhere customer_id is null\nselect event_id, event_type")
      ) shouldBe Seq(Seq("e112", "add_to_cart"))
      cartCustomers(inc) shouldBe expected("cart_customers.csv", 1)
    }
  }

  test("apply the cart window and journey wait given as run parameters") {
    val run = tinyRun.withWindowSec(30 * 60).withWaitSec(30 * 60)
    withArm(newRunId("window-30m"), CdpStrategy.L1, run) { inc =>
      withArm(newRunId("window-30m"), CdpStrategy.L0, run) { full =>
        for a <- Seq(inc, full) do
          a.init()
        run
          .clock
          .take(2)
          .foreach { e =>
            for a <- Seq(inc, full) do
              a.offer(e)
              a.prep(e)
              a.journey(e)
            journeyState(inc) shouldBe journeyState(full)
          }
        def t(hhmm: String): String = epochSec(s"2026-03-02 ${hhmm}:00").toString
        // The 30-minute window drops c006's snapshot cart; c001 converts and c003 is reminded
        // when their 30-minute wait ends at 10:00
        cartCustomers(inc) shouldBe Seq(Seq("c004"))
        journeyState(inc) shouldBe
          Seq(
            Seq("c001", "converted", t("09:30"), t("10:00"), t("10:00"), t("10:00")),
            Seq("c003", "reminded", t("09:30"), t("10:00"), t("10:00"), "-1"),
            Seq("c004", "waiting", t("10:00"), t("10:30"), "-1", "-1")
          )
        intents(inc) shouldBe Seq(Seq("2", "c003", "reminder"))
      }
    }
  }

end CdpBenchTest

/** Readers of a cdp-bench database, shared by the tiny and generated runs */
object CdpBenchTest:
  // Values as text, so the hand-written CSVs compare with engine values of any numeric type
  def text(rows: Seq[Seq[Any]]): Seq[Seq[String]] = rows.map(_.map(v => String.valueOf(v)))

  def journeyState(a: CdpBenchArm, at: String = ""): Seq[Seq[String]] = text(
    a.rows(s"""from cdp.main.journey_state ${at}
         |select customer_id, state, entered_sec, wait_until_sec, exited_sec, goal_sec
         |order by customer_id""".stripMargin)
  )

  def cartCustomers(a: CdpBenchArm, at: String = ""): Seq[Seq[String]] = text(
    a.rows(s"from cdp.main.cart_customers ${at}\nselect customer_id\norder by customer_id")
  )

  def profiles(a: CdpBenchArm): Seq[Seq[String]] = text(a.rows("""from cdp.main.profiles
        |select profile_id, customer_id, email, country, lifecycle_stage, email_opt_in, push_opt_in,
        |  email_opt_in_sec
        |order by profile_id""".stripMargin))

  /** Profile events as (event source, profile id, its event ids sorted and joined by spaces) */
  def profileEvents(a: CdpBenchArm): Seq[Seq[String]] = groupProfileEvents(
    text(a.rows("""from cdp_profile_events
        |select event_source, profile_id, event_id""".stripMargin))
  )

  /** The event sources of the audience build, one behavior table each */
  val behaviors: Seq[String] = Seq("web", "app", "email", "orders")

  /** A behavior table as (profile id, event id) rows */
  def behavior(a: CdpBenchArm, name: String): Seq[Seq[String]] = text(
    a.rows(
      s"from cdp.main.behavior_${name}\nselect profile_id, event_id\norder by profile_id, event_id"
    )
  )

  /** Activities as (profile id, activity index, behavior, event id) rows */
  def activities(a: CdpBenchArm): Seq[Seq[String]] = text(a.rows("""from cdp.main.activities
        |select profile_id, activity_index, behavior, event_id
        |order by profile_id, activity_index, behavior, event_id""".stripMargin))

  /**
    * Activities as (profile id, its activities as `index:behavior:event_id` joined by spaces), as
    * `expected/activities.csv` lists them
    */
  def activitiesShown(a: CdpBenchArm): Seq[Seq[String]] = activities(a)
    .groupBy(_(0))
    .toSeq
    .sortBy(_._1)
    .map((p, rows) => Seq(p, rows.map(r => s"${r(1)}:${r(2)}:${r(3)}").mkString(" ")))

  /** (event source, profile id, event id) rows as [[profileEvents]] shows them */
  def groupProfileEvents(rows: Seq[Seq[String]]): Seq[Seq[String]] = rows
    .groupBy(r => (r(0), r(1)))
    .toSeq
    .sortBy(_._1)
    .map { case ((s, p), rows) =>
      Seq(s, p, rows.map(_(2)).sorted.mkString(" "))
    }

  /** Computed attributes as (profile id, attribute, number, text) rows */
  def attributesComputed(a: CdpBenchArm): Seq[Seq[String]] = text(
    a.rows("""from cdp.main.profile_attributes_computed
        |select profile_id, attribute, num_value, text_value
        |order by profile_id, attribute""".stripMargin)
  )

  /**
    * Computed attributes as the expected files show them: (profile id, its `attribute=value` pairs
    * by attribute, joined by spaces), with times as UTC `HH:mm:ss` and a most frequent value as
    * `value:count`
    */
  def attributesShown(a: CdpBenchArm): Seq[Seq[String]] =
    val functions = a.run.computedAttributes.map(d => d.attribute -> d.function).toMap
    val time      = java.time.format.DateTimeFormatter.ofPattern("HH:mm:ss")
    attributesComputed(a)
      .groupBy(_(0))
      .toSeq
      .sortBy(_._1)
      .map { (p, rows) =>
        val values = rows
          .sortBy(_(1))
          .map { r =>
            val v =
              functions(r(1)) match
                case "first_time" | "last_time" =>
                  java.time.LocalDateTime.ofEpochSecond(r(2).toLong, 0, ZoneOffset.UTC).format(time)
                case "most_frequent" =>
                  s"${r(3)}:${r(2)}"
                case _ =>
                  r(2)
            s"${r(1)}=${v}"
          }
        Seq(p, values.mkString(" "))
      }

  def audienceMembers(a: CdpBenchArm): Seq[Seq[String]] = text(
    a.rows(
      "from cdp.main.audience_members\nselect audience, profile_id\norder by audience, profile_id"
    )
  )

  /** Membership changes of every epoch so far, as (epoch, audience, profile id, change) */
  def audienceChanges(a: CdpBenchArm): Seq[Seq[String]] = text(
    a.rows("""from cdp.main.audience_changes
        |select epoch, audience, profile_id, change
        |order by epoch, audience, profile_id, change""".stripMargin)
  )

  def intents(a: CdpBenchArm): Seq[Seq[String]] = text(
    a.rows("from cdp.main.intents\nselect epoch, customer_id, action\norder by epoch, customer_id")
  )

  def recoveryState(a: CdpBenchArm): Seq[Seq[String]] = text(a.rows("""from cdp.main.recovery_state
        |select customer_id, state, entered_sec, next_sec, exited_sec
        |order by customer_id""".stripMargin))

  def recoveryIntents(a: CdpBenchArm): Seq[Seq[String]] = text(
    a.rows("""from cdp.main.recovery_intents
        |select epoch, customer_id, action, status
        |order by epoch, customer_id""".stripMargin)
  )

  def events(a: CdpBenchArm): Seq[Seq[String]] = text(a.rows("""from cdp.main.events
        |select event_id, customer_id, event_type, event_sec, arrival_sec, sealed_epoch, is_late
        |order by event_id""".stripMargin))

  def identityMap(a: CdpBenchArm): Seq[Seq[String]] = text(a.rows("""from cdp.main.identity_map
        |select key_type, key_value, node, component_id
        |order by node""".stripMargin))

  def idLookup(a: CdpBenchArm): Seq[Seq[String]] = text(a.rows("""from cdp.main.id_lookup
        |select id, id_type, canonical_id
        |order by id_type, id""".stripMargin))

  def persistentIds(a: CdpBenchArm): Seq[Seq[String]] = text(
    a.rows("""from cdp.main.persistent_id_lookup
      |select id, id_type, persistent_id
      |order by id_type, id""".stripMargin)
  )

  def eventsEnriched(a: CdpBenchArm): Seq[Seq[String]] = text(
    a.rows("""from cdp.main.events_enriched
      |select event_id, anonymous_id, customer_id, canonical_id
      |order by event_id""".stripMargin)
  )

  def unifyMaster(a: CdpBenchArm): Seq[Seq[String]] = text(a.rows("""from cdp.main.unify_master
      |select canonical_id, persistent_id, customer_id, ids, first_seen_sec
      |order by canonical_id""".stripMargin))

  def sourceKeyStats(a: CdpBenchArm): Seq[Seq[String]] = text(
    a.rows("""from cdp_unify_source_key_stats
      |select source, key_type, key_rows, distinct_ids
      |order by source, key_type""".stripMargin)
  )

  def resultKeyStats(a: CdpBenchArm): Seq[Seq[String]] = text(
    a.rows("""from cdp_unify_result_key_stats
      |select id_type, ids, canonical_ids, max_ids_per_canonical
      |order by id_type""".stripMargin)
  )

  /** Identity edges whose ends have different canonical ids (each edge once) */
  def unconvergedEdges(a: CdpBenchArm): Long =
    a.rows("from cdp.main.identity_conflicts\nagg _.count as n").head.head.toString.toLong / 2

  /** Components of the reference that a strategy's identity map splits over several ids */
  def splitPersons(ref: CdpBenchArm, a: CdpBenchArm): Long =
    val ids = identityMap(a).map(r => r(2) -> r(3)).toMap
    identityMap(ref).groupBy(_(3)).values.count(c => c.map(r => ids(r(2))).distinct.size > 1)

  /** Components as (component id, its nodes sorted and joined by spaces), ordered by id */
  def components(a: CdpBenchArm): Seq[Seq[String]] = identityMap(a)
    .groupBy(_(3))
    .toSeq
    .sortBy(_._1)
    .map((c, rows) => Seq(c, rows.map(_(2)).sorted.mkString(" ")))

  def cartWindow(a: CdpBenchArm): Seq[Seq[String]] = text(a.rows("""from cdp.main.cart_window
        |select key_type, key_value, last_sec
        |order by key_type, key_value""".stripMargin))

  /** Every output a strategy must agree on with the reference after epoch `e`, by name */
  def outputs(a: CdpBenchArm, e: CdpEpoch): Seq[(String, Any)] =
    // In pipeline order, so the first table that differs is the closest to the cause
    Seq(
      "events"                 -> events(a),
      "identity_map"           -> identityMap(a),
      "id_lookup"              -> idLookup(a),
      "unify_source_key_stats" -> sourceKeyStats(a),
      "unify_result_key_stats" -> resultKeyStats(a),
      "persistent_id_lookup"   -> persistentIds(a),
      "events_enriched"        -> eventsEnriched(a),
      "unify_master"           -> unifyMaster(a),
      "cart_window"            -> cartWindow(a),
      "cart_customers"         -> cartCustomers(a),
      "profiles"               -> profiles(a)
    ) ++ behaviors.map(b => s"behavior_${b}" -> behavior(a, b)) ++
      Seq(
        "activities"                  -> activities(a),
        "profile_attributes_computed" -> attributesComputed(a),
        "audience_members"            -> audienceMembers(a),
        "audience_changes"            -> audienceChanges(a),
        "journey_state"               -> journeyState(a),
        "intents"                     -> intents(a),
        "recovery_state"              -> recoveryState(a),
        "recovery_intents"            -> recoveryIntents(a),
        "stats"                       -> a.stats(e)
      )

  /**
    * Fail unless every arm's outputs equal the reference's after epoch `e`, naming the first table
    * and row that differ. Returns the reference's outputs
    */
  def assertAgree(ref: CdpBenchArm, arms: Seq[CdpBenchArm], e: CdpEpoch): Seq[(String, Any)] =
    val want = outputs(ref, e)
    arms.foreach { a =>
      outputs(a, e)
        .zip(want)
        .foreach { case ((name, got), (_, w)) =>
          if got != w then
            val (g, r) = (asRows(got), asRows(w))
            val row    = g.diff(r).headOption.orElse(r.diff(g).headOption)
            throw AssertionError(
              s"${a.arm} differs from ${ref.arm} at epoch ${e.epoch} in ${name}: ${g.size} vs ${r
                  .size} rows, first difference ${row.getOrElse("in order")}"
            )
        }
    }
    want

  /**
    * An arm's insert statistics of run `epoch`: the customer counts, and each segment's size,
    * sorted
    */
  def insertStatistics(a: CdpBenchArm, epoch: Int): (Seq[Long], Seq[(String, Long)]) =
    val customers = a
      .rows(s"from cdp.main.audience_statistics\nwhere epoch = ${epoch}\nselect size")
      .map(_.head.toString.toLong)
    val segments =
      a.rows(s"from cdp.main.segment_statistics\nwhere epoch = ${epoch}\nselect segment, size")
        .map(r => (r(0).toString, r(1).toString.toLong))
        .sorted
    (customers, segments)

  /** The insert statistics an epoch's statistics imply: the profiles, and each audience's size */
  def statisticsOf(stats: Seq[(String, Long)]): (Seq[Long], Seq[(String, Long)]) = (
    stats.filter(_._1 == "profiles_total").map(_._2),
    stats
      .collect {
        case (m, v)
            if m.startsWith("audience_") && !m.startsWith("audience_entered_") &&
              !m.startsWith("audience_exited_") =>
          (m.stripPrefix("audience_"), v)
      }
      .sorted
  )

  /**
    * The outputs of the prep step. B computes them with L0's flows but caps unification, so they
    * equal L0's wherever its cap reaches the fixpoint (the tiny and CI datasets)
    */
  val prepOutputs: Set[String] =
    Set(
      "events",
      "identity_map",
      "id_lookup",
      "unify_source_key_stats",
      "unify_result_key_stats",
      "persistent_id_lookup",
      "events_enriched",
      "unify_master",
      "cart_window",
      "cart_customers",
      "profiles",
      "activities",
      "profile_attributes_computed",
      "audience_members",
      "audience_changes"
    ) ++ behaviors.map(b => s"behavior_${b}")

  /** The journey tick's tables and their columns */
  val tickColumns: Seq[(String, Seq[String])] = Seq(
    "journey_tick_state" ->
      Seq("journey", "customer_id", "node", "entered_sec", "left_sec", "outcome"),
    "journey_tick_history" ->
      Seq("epoch", "journey", "customer_id", "kind", "node", "entered_sec", "left_sec", "outcome"),
    "journey_tick_actions" -> Seq("epoch", "journey", "customer_id", "step", "action")
  )

  /** Assert the journey tick's tables of `c` equal `b`'s after epoch `e`, row for row */
  def assertTickAgree(b: CdpBenchArm, c: CdpBenchArm, e: CdpEpoch): Unit = tickColumns.foreach {
    (t, cols) =>
      def rows(a: CdpBenchArm): Seq[Seq[String]] = a
        .rows(s"from cdp.main.${t}\nselect ${cols.mkString(", ")}")
        .map(_.map(String.valueOf))
        .sortBy(_.mkString("\t"))
      if rows(c) != rows(b) then
        throw AssertionError(s"${c.arm} differs from ${b.arm} at epoch ${e.epoch} in ${t}")
  }

  /**
    * The last scoped tick's reach: (customers in its scope, customers with tick state before it,
    * those of them in its scope). Read after the tick, so state customers are those with rows then
    */
  def tickScope(c: CdpBenchArm): (Long, Long, Long) =
    def n(q: String): Long = c.rows(s"${q}\nagg _.count as n").head.head.toString.toLong
    val state              = "from cdp.main.journey_tick_state\nselect distinct customer_id"
    (
      n("from cdp.main.journey_tick_scope"),
      n(state),
      n(
        "from cdp.main.journey_tick_state as s\njoin cdp.main.journey_tick_scope as c" +
          " on s.customer_id = c.customer_id\nselect distinct s.customer_id"
      )
    )

  /** Fail unless `b`'s prep outputs equal the reference's after epoch `e` */
  def assertPrepAgree(ref: CdpBenchArm, b: CdpBenchArm, e: CdpEpoch): Unit =
    val want = outputs(ref, e).filter((n, _) => prepOutputs(n))
    outputs(b, e)
      .filter((n, _) => prepOutputs(n))
      .zip(want)
      .foreach { case ((name, got), (_, w)) =>
        if got != w then
          throw AssertionError(s"${b.arm} differs from ${ref.arm} at epoch ${e.epoch} in ${name}")
      }

  /** The tables and columns of [[outputs]], for fingerprints */
  val outputColumns: Seq[(String, Seq[String])] = Seq(
    "events" ->
      Seq(
        "event_id",
        "customer_id",
        "event_type",
        "event_sec",
        "arrival_sec",
        "sealed_epoch",
        "is_late"
      ),
    "identity_map"         -> Seq("key_type", "key_value", "node", "component_id"),
    "id_lookup"            -> Seq("id", "id_type", "canonical_id"),
    "persistent_id_lookup" -> Seq("id", "id_type", "persistent_id"),
    "events_enriched"      -> Seq("event_id", "anonymous_id", "customer_id", "canonical_id"),
    "unify_master" -> Seq("canonical_id", "persistent_id", "customer_id", "ids", "first_seen_sec"),
    "cart_window"  -> Seq("key_type", "key_value", "last_sec"),
    "cart_customers" -> Seq("customer_id"),
    "profiles"       ->
      Seq(
        "profile_id",
        "customer_id",
        "email",
        "country",
        "lifecycle_stage",
        "email_opt_in",
        "push_opt_in",
        "email_opt_in_sec"
      ),
    "behavior_web"                -> Seq("profile_id", "event_id"),
    "behavior_app"                -> Seq("profile_id", "event_id"),
    "behavior_email"              -> Seq("profile_id", "event_id"),
    "behavior_orders"             -> Seq("profile_id", "event_id"),
    "activities"                  -> Seq("profile_id", "activity_index", "behavior", "event_id"),
    "profile_attributes_computed" -> Seq("profile_id", "attribute", "num_value", "text_value"),
    "audience_members"            -> Seq("audience", "profile_id"),
    "audience_changes"            -> Seq("epoch", "audience", "profile_id", "change"),
    "journey_state"               ->
      Seq("customer_id", "state", "entered_sec", "wait_until_sec", "exited_sec", "goal_sec"),
    "intents"          -> Seq("epoch", "customer_id", "action"),
    "recovery_state"   -> Seq("customer_id", "state", "entered_sec", "next_sec", "exited_sec"),
    "recovery_intents" -> Seq("epoch", "customer_id", "action", "status")
  )

  /**
    * Fail unless every arm agrees with the reference after epoch `e`: the same fingerprint of every
    * output table and the same statistics. Cheaper than [[assertAgree]] at scale; when the tables
    * are small, a mismatch is located with [[assertAgree]]
    */
  def assertAgreeByFingerprint(ref: CdpBenchArm, arms: Seq[CdpBenchArm], e: CdpEpoch): Unit =
    def all(a: CdpBenchArm): Seq[(String, Any)] =
      outputColumns.map((t, cols) => t -> a.fingerprint(t, cols)) :+ ("stats" -> a.stats(e))
    val want = all(ref)
    arms.foreach { a =>
      all(a)
        .zip(want)
        .find((g, w) => g != w)
        .foreach { case ((name, got), (_, w)) =>
          val small = want.forall {
            case (_, (n: Long, _)) =>
              n < 100000
            case _ =>
              true
          }
          if small then
            assertAgree(ref, Seq(a), e)
          throw AssertionError(
            s"${a.arm} differs from ${ref.arm} at epoch ${e.epoch} in ${name}: ${got} vs ${w}"
          )
        }
    }

  private def asRows(v: Any): Seq[Any] =
    v match
      case s: Seq[?] =>
        s
      case other =>
        Seq(other)

end CdpBenchTest
