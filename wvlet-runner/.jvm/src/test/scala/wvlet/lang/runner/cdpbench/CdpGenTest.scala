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
import java.nio.file.Path
import java.nio.file.Paths

/**
  * The cdp-bench generator: deterministic rows, calibration targets, the arrival model, the
  * manifest check, and a generated dataset through both arms of the harness
  */
class CdpGenTest extends UniTest:
  import CdpBenchArm.*

  /**
    * The dataset CI generates to files: 100 people, with an arrival rate above the history's so a
    * one-week run sees carts, journeys, retries, and late events
    */
  private val ciParams = CdpGenParams(scaleFactor = 0.0001).withStreamEventsPerDay(300)

  private def tmpDir(name: String): Path =
    val p = Paths.get("target", "cdp-bench-gen-test", s"${name}-${System.nanoTime()}")
    Files.createDirectories(p.getParent)
    p

  private lazy val calibration: CdpRows =
    val p = CdpGenParams(scaleFactor = CdpGenTargets.calibrationScale)
    CdpGen(p).generate(0, p.people)

  test("name a dataset by scale, seed, and non-default parameters") {
    CdpGenParams(1.0).fixtureId shouldBe "cdp-bench-sf1-s1"
    ciParams.withSeed(7).fixtureId shouldBe "cdp-bench-sf0.0001-s7-r300"
    CdpGenParams(10).withStreamEventsPerDay(500).withHorizonDays(14).fixtureId shouldBe
      "cdp-bench-sf10-s1-r500-h14"
    CdpGenParams(1.0).people shouldBe 1_000_000L
    ciParams.people shouldBe 100L
  }

  test("generate the same rows for the same parameters, and a range of people on its own") {
    val p     = ciParams.withScaleFactor(0.0003)
    val whole = CdpGen(p).generate(0, 300)
    CdpDataset.lines(CdpGen(p).generate(0, 300)).toSeq shouldBe CdpDataset.lines(whole).toSeq
    val part                         = CdpGen(p).generate(100, 200)
    def ids(r: CdpRows): Set[String] = r.identities.map(_.personId).toSet
    val inPart                       = ids(part)
    inPart.foreach(_.stripPrefix("P").toLong >= 100 shouldBe true)
    whole.customers.filter(c => part.customers.exists(_.customerId == c.customerId)) shouldBe
      part.customers
    whole.identities.filter(i => inPart.contains(i.personId)) shouldBe part.identities
    val partEvents = part.snapshot.map(_.eventId).toSet ++ part.stream.map(_.eventId)
    whole.snapshot.filter(e => partEvents.contains(e.eventId)) shouldBe part.snapshot
    whole.stream.filter(e => partEvents.contains(e.eventId)) shouldBe part.stream
    // Another seed gives other rows
    CdpDataset.lines(CdpGen(p.withSeed(2)).generate(0, 300)).toSeq shouldNotBe
      CdpDataset.lines(whole).toSeq
  }

  test("hit every calibration target at the calibration scale") {
    val observed = calibration.stats.observed.toMap
    CdpGenTargets
      .targets
      .foreach { t =>
        val v = observed(t.name)
        if math.abs(v - t.value) > t.tolerance then
          fail(s"${t.name} = ${v}, outside ${t.value} +- ${t.tolerance} (${t.source})")
      }
  }

  test("hold deliveries back during outages and release them in a burst") {
    val gen    = CdpGen(CdpGenParams(scaleFactor = CdpGenTargets.calibrationScale))
    val stream = calibration.stream
    gen.outages.nonEmpty shouldBe true
    gen
      .outages
      .foreach { (start, end) =>
        stream.count(e => e.receivedSec >= start && e.receivedSec < end) shouldBe 0
        // The 2 minutes after an outage carry its backlog: more than any 2 minutes before it
        val burst  = stream.count(e => e.receivedSec >= end && e.receivedSec < end + 120)
        val before = stream.count(e => e.receivedSec >= start - 120 && e.receivedSec < start)
        (burst > before) shouldBe true
      }
    val stats = calibration.stats
    // Every 1m and 5m tick inside an outage is empty, so empty ticks are at least that many
    for i <- Seq(60L, 300L) do
      val origin = gen.params.originSec
      val inside =
        gen.outages.map((s, e) => ((e - origin) / i - ((s - origin + i - 1) / i)).max(0)).sum
      val empty = stats.ticks(i).count(_ == 0)
      (empty >= inside && inside > 0) shouldBe true
    // Smaller intervals see more late events: an event's time falls before more cutoffs
    val obs = stats.observed.toMap
    (obs("late_share_5m") > obs("late_share_1h") && obs("late_share_1h") > 0) shouldBe true
    (obs("duplicate_rate") > 0) shouldBe true
    // Mobile batches arrive hours late
    (obs("delay_over_1h_share") > 0.02) shouldBe true
  }

  test("stitch anonymous devices to customers when they log in, and follow the funnel order") {
    val events = calibration.snapshot ++ calibration.stream
    val logins = events.filter(_.eventType == "login")
    logins.nonEmpty shouldBe true
    // Some devices browse anonymously before their login and are identified afterwards
    val stitched = logins.count { l =>
      events.exists(e =>
        e.anonymousId == l.anonymousId && e.customerId == null && e.eventSec < l.eventSec
      )
    }
    (stitched > 0) shouldBe true
    // A purchase follows a checkout, which follows a cart, in the same session
    val bySession = events.groupBy(_.sessionId)
    events
      .filter(_.eventType == "purchase")
      .foreach { p =>
        val types = bySession(p.sessionId).map(_.eventType).toSet
        (types.contains("checkout") && types.contains("add_to_cart")) shouldBe true
        p.amount.isDefined shouldBe true
        (p.currency != null) shouldBe true
      }
    // Messages carry the customer, and every type of the schema appears
    events.filter(_.source == "email").forall(_.customerId != null) shouldBe true
    events.map(_.eventType).toSet shouldBe
      Set(
        "login",
        "page_view",
        "product_view",
        "add_to_cart",
        "checkout",
        "purchase",
        "email_send",
        "email_open",
        "email_click",
        "email_unsubscribe",
        "push_send",
        "push_open"
      )
  }

  test("write Parquet files and a manifest with pinned row counts and checksum") {
    val dir = tmpDir("ci")
    val m   = CdpDataset.write(ciParams, dir.resolve(s"cdp-bench-sf${ciParams.scaleText}"))
    val ds  = dir.resolve(s"cdp-bench-sf${ciParams.scaleText}")
    Files.exists(ds.resolve("manifest.json")) shouldBe true
    CdpDataset.readManifest(ds).flatMap(CdpDataset.field(_, "fixture_id")) shouldBe
      Some(ciParams.fixtureId)
    for t <- CdpDataset.tables do
      Files.isDirectory(ds.resolve(t)) shouldBe true
    m.rows shouldBe CdpGenTest.ciRows
    m.checksum shouldBe CdpGenTest.ciChecksum
    // A second run writes the same values; an existing folder is never overwritten
    CdpDataset.write(ciParams, dir.resolve("again")).checksum shouldBe m.checksum
    intercept[WvletLangException] {
      CdpDataset.write(ciParams, ds)
    }
  }

  test("refuse a dataset whose manifest names another fixture") {
    val dir = tmpDir("mismatch")
    CdpDataset.write(ciParams, dir)
    val run = generatedRun(dir, 86400L, 3600L, 3600L)
    run.fixtureId shouldBe ciParams.fixtureId
    run.epochs shouldBe 7
    val err = intercept[WvletLangException] {
      checkFixture(run.withFixtureId(ciParams.withSeed(2).fixtureId))
    }
    err.getMessage shouldContain ciParams.fixtureId
    checkFixture(run)
  }

  test("run a generated dataset through every strategy, agreeing after every epoch") {
    val dir      = tmpDir("arms")
    val manifest = CdpDataset.write(ciParams, dir)
    val run      = generatedRun(dir, 12 * 3600L, 12 * 3600L, 12 * 3600L)
    val runId    = s"gen-${System.nanoTime()}"
    val arms     = CdpStrategy.all.map(s => CdpBenchArm(s, newDbPath(runId, s.name), run))
    val ref      = arms.head
    val oracle   = CdpOracle(run)
    try
      arms.foreach(_.init())
      run.epochs shouldBe 14
      val scores = Seq.newBuilder[CdpIdentityScore]
      run
        .clock
        .foreach { e =>
          arms.foreach { a =>
            a.offer(e)
            a.prep(e)
            a.journey(e)
          }
          val refOutputs = CdpBenchTest.assertAgree(ref, arms.tail, e)
          oracle.epoch(e)
          CdpOracle.assertAgree(ref.arm, refOutputs, oracle, e)
          arms.foreach(a => scores += a.identityScore(e.epoch))
        }
      // The run saw the stream's duplicates, late events, journey transitions, and identity links
      val last  = run.clock.last
      val stats = ref.stats(last).toMap
      info(s"generated run statistics at epoch 14: ${stats}")
      (stats("late_events") > 0) shouldBe true
      (stats("intents_total") > 0) shouldBe true
      // Audience members entered the recovery journey; the cap suppressed some intents
      (stats.getOrElse("recovery_sent", 0L) > 0) shouldBe true
      (stats.getOrElse("recovery_suppressed", 0L) > 0) shouldBe true
      val accepted = stats("events_total") - manifest.rows.toMap.apply("snapshot_events")
      (stats("arrivals_sealed") > accepted) shouldBe true
      // Keys belong to one person each, so components never merge people; devices that haven't
      // logged in yet keep recall below 1
      val score = ref.identityScore(last.epoch)
      info(f"identity at epoch 14: precision ${score.precision}%.4f, recall ${score.recall}%.4f")
      score.precision shouldBe 1.0
      (score.recall > 0.5 && score.recall < 1.0) shouldBe true
      // Freshness of both stages of every epoch, with lags measured from arrival and event time;
      // L1 appends events without rewriting them
      arms.foreach { a =>
        a.freshness.size shouldBe 2 * run.epochs
        a.freshness.forall(f => f.endToEndLag.zip(f.pipelineLag).forall(_ >= _)) shouldBe true
      }
      (ref.freshness.map(_.pipelineLag.size).sum > 0) shouldBe true
      arms(1)
        .maintenance
        .filter(m => m.table == "events" && m.epoch > 0)
        .forall(m => m.rowsDeleted == 0 && m.rowsCarried > 0) shouldBe true
      writeMetrics(runId, run, arms, scores.result())
    finally
      arms.foreach(_.close())
      oracle.close()
    end try
  }

end CdpGenTest

object CdpGenTest:
  /** Row counts of the CI dataset; a change to generated values updates them and the checksum */
  val ciRows: Seq[(String, Long)] = Seq(
    "customers"         -> 67L,
    "attribute_updates" -> 0L,
    "snapshot_events"   -> 839L,
    "stream_events"     -> 1960L,
    "truth/identities"  -> 280L
  )

  val ciChecksum: String = "dda811d3706175359498501b604e6ad2bdf196d90efe02c34f4431f47447e74f"
