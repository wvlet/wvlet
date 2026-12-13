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
import scala.jdk.CollectionConverters.*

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
  private val ciParams = CdpBenchSweep.ciParams

  private def tmpDir(name: String): Path =
    val p = Paths.get("target", "cdp-bench-gen-test", s"${name}-${System.nanoTime()}")
    Files.createDirectories(p.getParent)
    p

  private lazy val calibration: CdpRows =
    val p = CdpGenParams(scaleFactor = CdpGenTargets.calibrationScale)
    CdpGen(p).generate(0, p.people)

  test("name a dataset by scale, seed, and non-default parameters") {
    CdpGenParams(1.0).fixtureId shouldBe "cdp-bench-sf1-s1"
    ciParams.withSeed(7).fixtureId shouldBe "cdp-bench-sf0.0001-s7-r300-x0.05"
    CdpGenParams(10).withStreamEventsPerDay(500).withHorizonDays(14).fixtureId shouldBe
      "cdp-bench-sf10-s1-r500-h14"
    CdpGenParams(1.0).people shouldBe 1_000_000L
    CdpGenParams(1.0)
      .withOutOfOrderGroup(4)
      .withDelayedShare(0.01)
      .withTailShare(0)
      .fixtureId shouldBe "cdp-bench-sf1-s1-g4-d0.01x21600-t0"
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
    val partCustomers = part.customers.map(_.customerId).toSet
    whole.updates.filter(u => partCustomers.contains(u.customerId)) shouldBe part.updates
    whole.deletions.filter(d => partCustomers.contains(d.customerId)) shouldBe part.deletions
    val partEvents = part.snapshot.map(_.eventId).toSet ++ part.stream.map(_.eventId)
    whole.snapshot.filter(e => partEvents.contains(e.eventId)) shouldBe part.snapshot
    whole.stream.filter(e => partEvents.contains(e.eventId)) shouldBe part.stream
    whole.orderLines.filter(l => partEvents.contains(l.orderId)) shouldBe part.orderLines
    whole.orderUpdates.filter(u => partEvents.contains(u.orderId)) shouldBe part.orderUpdates
    // The catalog and campaigns don't depend on the people
    CdpGen(p).reference.catalog shouldBe CdpGen(ciParams).reference.catalog
    CdpGen(p).reference.campaigns shouldBe CdpGen(ciParams).reference.campaigns
    // Another seed gives other rows
    CdpDataset.lines(CdpGen(p.withSeed(2)).generate(0, 300)).toSeq shouldNotBe
      CdpDataset.lines(whole).toSeq
  }

  test("add reference data without moving the values of the other tables") {
    val gen  = CdpGen(ciParams)
    val rows = gen.generate(0, ciParams.people)
    // The tables as they were before reference data: events without their campaign
    def f(v: Any): String =
      v match
        case null | None =>
          ""
        case Some(x) =>
          x.toString
        case other =>
          other.toString
    def line(t: String, values: Iterator[Any]): String = values.map(f).mkString(s"${t}|", "|", "")
    val before                                         =
      rows.customers.map(c => line("customers", c.productIterator)) ++
        rows.updates.map(u => line("attribute_updates", u.productIterator)) ++
        rows.deletions.map(d => line("deletion_requests", d.productIterator)) ++
        rows.snapshot.map(e => line("snapshot_events", e.productIterator.take(11))) ++
        rows.stream.map(e => line("stream_events", e.productIterator.take(11))) ++
        rows.identities.map(i => line("identities", i.productIterator))
    val md = java.security.MessageDigest.getInstance("SHA-256")
    before.foreach(l => md.update(s"${l}\n".getBytes(java.nio.charset.StandardCharsets.UTF_8)))
    CdpDataset.checksum(Seq(md.digest())) shouldBe CdpGenTest.ciChecksumBeforeReference

    // Message events name one of their week's campaigns, and only they do
    val events    = rows.snapshot ++ rows.stream
    val campaigns = gen.reference.campaigns.map(_.campaignId).toSet
    events.foreach { e =>
      (e.campaignId != null) shouldBe (e.source == "email" || e.source == "push")
      if e.campaignId != null then
        campaigns.contains(e.campaignId) shouldBe true
    }
    // Every order line belongs to a purchase, its first line to the purchase's product
    val purchases = events.filter(_.eventType == "purchase").map(e => e.eventId -> e).toMap
    rows
      .orderLines
      .foreach { l =>
        purchases.contains(l.orderId) shouldBe true
        (l.receivedSec > purchases(l.orderId).eventSec - 3600) shouldBe true
        if l.lineNo == 1 then
          l.productId shouldBe purchases(l.orderId).productId
      }
    purchases.keySet shouldBe rows.orderLines.map(_.orderId).toSet
    rows.orderUpdates.foreach(u => purchases.contains(u.orderId) shouldBe true)
    // At the calibration scale, returns of history orders arrive during the horizon
    val origin            = ciParams.originSec
    val calibrationOrders = (calibration.snapshot ++ calibration.stream)
      .filter(_.eventType == "purchase")
      .map(e => e.eventId -> e.eventSec)
      .toMap
    calibration
      .orderUpdates
      .exists(u =>
        u.status == "returned" && u.receivedSec > origin && calibrationOrders(u.orderId) < origin
      ) shouldBe true
    calibration.orderUpdates.exists(_.status == "cancelled") shouldBe true
    val first = gen.reference.catalog.groupBy(_.productId).map((id, vs) => id -> vs.head.category)
    val recategorized =
      gen
        .reference
        .catalog
        .filter(v => v.receivedSec > origin && v.category != first(v.productId))
        .map(_.productId)
        .toSet
    // The incremental case needs a recategorization during the run of a product its people touched
    val touched =
      events.filter(_.productId != null).map(_.productId).toSet ++ rows.orderLines.map(_.productId)
    (recategorized & touched).nonEmpty shouldBe true
    gen.reference.catalog.map(_.productId).toSet.size shouldBe CdpGen.Products
    gen.reference.campaigns.exists(c => c.receivedSec > origin) shouldBe true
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

  test("deliver events late, out of order, from skewed clocks and bots, never before their time") {
    val obs = calibration.stats.observed.toMap
    (obs("delay_over_1d_share") > 0) shouldBe true
    (obs("skewed_event_share") > 0) shouldBe true
    (calibration.stats.bots > 0) shouldBe true
    // A skewed clock moves the recorded time, but never past the first delivery
    (calibration.snapshot ++ calibration.stream).forall(e => e.eventSec <= e.receivedSec) shouldBe
      true
    // Bot sessions: anonymous views spaced exactly BotGapSec apart, never a cart
    val botSessions = (calibration.snapshot ++ calibration.stream)
      .groupBy(_.sessionId)
      .values
      .map(_.distinctBy(_.eventId).sortBy(_.eventSec))
      .filter(es =>
        es.size == CdpGen.BotViewsPerSession + 1 &&
          es.sliding(2).forall(w => w(1).eventSec - w(0).eventSec == CdpGen.BotGapSec)
      )
    botSessions.nonEmpty shouldBe true
    botSessions.flatten.forall(e => e.customerId == null && e.eventType.endsWith("view")) shouldBe
      true
    // A larger out-of-order group delivers more events before an earlier event of their session
    val p                              = CdpGenParams(0.001)
    def share(q: CdpGenParams): Double = CdpGen(q)
      .generate(0, q.people)
      .stats
      .observed
      .toMap
      .apply("arrival_out_of_order_share")
    val shuffled = p.withOutOfOrderGroup(8)
    (share(shuffled) > 2 * share(p)) shouldBe true
    // Generation refuses a delivery before an event's true time; outages still hold deliveries
    val gen  = CdpGen(shuffled)
    val rows = gen.generate(0, shuffled.people)
    gen
      .outages
      .foreach((start, end) =>
        rows.stream.count(e => e.receivedSec >= start && e.receivedSec < end) shouldBe 0
      )
    // A bot's horizon traffic follows the stream rate
    def botStream(q: CdpGenParams): Long = CdpGen(q).generate(0, q.people).stats.botEvents
    (botStream(p.withStreamEventsPerDay(10)) < botStream(p)) shouldBe true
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
        "push_open",
        "logout"
      )
  }

  test("merge people through shared, recycled, junk, and duplicate keys") {
    val (components, rounds, mixed) = CdpGenTest.components(
      CdpGenTest.identityGraph(calibration),
      calibration.identities
    )
    info(
      s"identity at the calibration scale: ${components} components, ${mixed} with keys of " +
        s"more than one person, ${rounds} rounds of min-label propagation to converge"
    )
    (mixed > 0) shouldBe true
    val ci          = CdpGen(ciParams).generate(0, ciParams.people)
    val (_, _, ci2) = CdpGenTest.components(CdpGenTest.identityGraph(ci), ci.identities)
    (ci2 > 0) shouldBe true
    // Duplicate accounts, shared and junk keys, and updates that arrive late and out of order
    val obs = calibration.stats.observed.toMap
    (obs("attribute_update_out_of_order_share") > 0) shouldBe true
    val ids = calibration.customers.map(_.customerId).toSet
    calibration.updates.forall(u => ids.contains(u.customerId)) shouldBe true
    (calibration.customers.map(_.email).count(CdpGen.JunkEmails.contains) > 1) shouldBe true
    ci.updates.nonEmpty shouldBe true
    // The CI dataset has deletion requests, each for one of its customers
    ci.deletions.nonEmpty shouldBe true
    val ciIds = ci.customers.map(_.customerId).toSet
    ci.deletions.forall(d => ciIds.contains(d.customerId)) shouldBe true
  }

  test("report what a unification pass cap loses at the calibration scale") {
    val (g, edges)    = CdpUnifyModel.graph(calibration)
    val (stats, caps) = CdpUnifyModel.report(g, edges, 12)
    info(s"unification at the calibration scale: ${stats}")
    caps.foreach(c => info(s"  ${c}"))
    // A cap at the fixpoint loses nothing; one pass leaves edges unconverged, and each more pass
    // leaves no more of them
    caps
      .filter(_.cap >= stats.passesToFixpoint)
      .forall(c => c.unconvergedEdges == 0 && c.splitPersons == 0) shouldBe true
    (caps.head.unconvergedEdges > 0) shouldBe true
    caps.map(_.unconvergedEdges).sliding(2).forall(p => p(0) >= p(1)) shouldBe true
    (stats.passesToFixpoint <= CdpRun.defaultFixpointPasses) shouldBe true
  }

  test("write Parquet files and a manifest with pinned row counts and checksum") {
    val dir = tmpDir("ci")
    val m   = CdpDataset.write(ciParams, dir.resolve(s"cdp-bench-sf${ciParams.scaleText}"))
    val ds  = dir.resolve(s"cdp-bench-sf${ciParams.scaleText}")
    Files.exists(ds.resolve("manifest.json")) shouldBe true
    CdpDataset.readManifest(ds).flatMap(CdpDataset.field(_, "fixture_id")) shouldBe
      Some(ciParams.fixtureId)
    for t <- CdpDataset.allTables do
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

  test("keep the curated rules of the CI dataset under the default segment complexity") {
    val dir = tmpDir("rules")
    CdpDataset.write(ciParams, dir)
    val run   = generatedRun(dir, 12 * 3600L, 12 * 3600L, 12 * 3600L).withAudiences(24)
    val runId = s"rules-${System.nanoTime()}"
    val arm   = CdpBenchArm(CdpStrategy.L0, newDbPath(runId, CdpStrategy.L0.name), run)
    try
      arm.init()
      CdpGenTest.digest(CdpAudienceRules.saveStatement(arm.audienceRules)) shouldBe
        CdpGenTest.ciRulesDigest
    finally
      arm.close()
  }

  test("evaluate medium-complexity audiences the same in every strategy, B, and DuckDB") {
    requireFullTests(ignore)
    checkComplexity(CdpSegmentComplexity.medium, probe = true)
  }

  test("evaluate complex audiences with chains of references level by level, as B does") {
    requireFullTests(ignore)
    checkComplexity(CdpSegmentComplexity.complex)
  }

  // Every strategy and B over the CI dataset with 24 audiences curated at `complexity`: each
  // strategy equals L0 after every epoch, L0 equals the oracle, and B's query of every audience
  // gives the same members on L-Store and DuckDB; the L* strategies evaluate one level per step
  // of reference depth
  private def checkComplexity(complexity: CdpSegmentComplexity, probe: Boolean = false): Unit =
    val dir = tmpDir(complexity.name)
    CdpDataset.write(ciParams, dir)
    val run = generatedRun(dir, 86400L, 12 * 3600L, 12 * 3600L)
      .withAudiences(24)
      .withSegmentComplexity(complexity)
      .withSegmentProbe(probe)
    val runId    = s"${complexity.name}-${System.nanoTime()}"
    val arms     = CdpStrategy.all.map(s => CdpBenchArm(s, newDbPath(runId, s.name), run))
    val ref      = arms.head
    val baseline = CdpBenchArm(CdpStrategy.B, newDbPath(runId, CdpStrategy.B.name), run)
    val oracle   = CdpOracle(run)
    try
      (arms :+ baseline).foreach(_.init())
      (arms :+ baseline).foreach(_.audienceRules shouldBe ref.audienceRules)
      val shapes = CdpSegmentQueries
        .shapes(ref.audienceRules, 0L, run.segmentWindow)
        .filter(_.audience.startsWith("g"))
      (shapes.map(_.conditions).max > 2) shouldBe true
      (shapes.map(_.anySource).sum > 0) shouldBe true
      CdpAudienceRules.refDepths(ref.audienceRules).values.max shouldBe complexity.refDepth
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
          // Levels 0 to the depth each added audiences, and the last left none pending
          arms.foreach { a =>
            CdpChecks
              .text(a.rows("from cdp.main.audience_levels\nselect level, pending\norder by level"))
              .map(_.head) shouldBe (0 to complexity.refDepth).map(_.toString)
            CdpChecks
              .text(a.rows("from cdp.main.audience_levels\nwhere added = 0 or pending = 0"))
              .size shouldBe 1
          }
        }
      val checked = segments.result()
      checked.map(_.audience).distinct.size shouldBe 24
      // Most generated audiences have members at the last epoch
      val last = checked.filter(r => r.epoch == run.epochs && r.windowMode == "cutoff")
      (last.count(r => r.audience.startsWith("g") && r.members > 0) > 8) shouldBe true
      // Every arm timed its insert statistics as a step of its own after each journey
      (arms :+ baseline).foreach { a =>
        a.metrics.filter(_.step == "statistics").map(_.epoch) shouldBe run.clock.map(_.epoch)
      }
      // B's segment and count queries were compiled for every segment after every epoch, and
      // probed when asked
      val costs = baseline.segmentCosts.toSeq
      costs.size shouldBe 24 * run.epochs
      costs.forall(c => c.planNodes > 0 && c.countPlanNodes > c.planNodes) shouldBe true
      costs.forall(_.probeMs.isDefined) shouldBe probe
      arms.forall(_.segmentCosts.isEmpty) shouldBe true
      val path = writeMetrics(runId, run, arms :+ baseline, Nil)
      Files.readAllLines(path.resolveSibling("segment_shapes.tsv")).size shouldBe 25
      Files.readAllLines(path.resolveSibling("segment_cost.tsv")).size shouldBe costs.size + 1
      info(
        s"cdp-bench ${complexity.name} segment shapes: ${path.resolveSibling("segment_shapes.tsv")}"
      )
    finally
      (arms :+ baseline).foreach(_.close())
      oracle.close()
    end try

  end checkComplexity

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

  test("sweep audience counts and complexities into a segment scaling report") {
    requireFullTests(ignore)
    val dir = tmpDir("segment-sweep")
    CdpDataset.write(ciParams, dir)
    val opts = CdpSweepOptions(
      intervals = Seq(86400L),
      horizons = Map(86400L -> 2 * 86400L),
      strategies = CdpBenchSweep.strategiesNamed(Seq("B", "L1")),
      audiences = Seq(7, 12),
      segmentComplexities = Seq(CdpSegmentComplexity.simple, CdpSegmentComplexity.medium)
    )
    val path = CdpBenchSweep.run(ciParams, dir, opts, info(_))
    path.getFileName.toString shouldBe "segment_scaling.tsv"
    val rows = CdpSegmentScaling.read(path.resolveSibling("segment_cells.tsv"))
    rows.map(r => (r.audiences, r.complexity)).distinct.size shouldBe 4
    rows.map(_.strategy).distinct.sorted shouldBe Seq("B", "L0", "L1")
    rows.forall(r => r.epochs == 2 && r.segmentationMs > 0 && r.statisticsMs > 0) shouldBe true
    // Only B compiles a query per segment; more audiences give longer query text in total
    rows.filter(_.strategy != "B").forall(_.compileMs == 0) shouldBe true
    val b = rows.filter(r => r.strategy == "B" && r.complexity == "medium").sortBy(_.audiences)
    (b.last.queryChars > b.head.queryChars && b.forall(_.compileMs > 0)) shouldBe true
    val report = Files.readAllLines(path).asScala.toSeq
    report.size shouldBe rows.size + 1
    // Each strategy and complexity has a slope over its two audience counts
    report.tail.forall(_.split("\t", -1).takeRight(2).forall(_.nonEmpty)) shouldBe true
    info(s"cdp-bench segment scaling: ${path}")
  }

  test("run a generated dataset through every strategy, agreeing after every epoch") {
    requireFullTests(ignore)
    val dir      = tmpDir("arms")
    val manifest = CdpDataset.write(ciParams, dir)
    // Curated audiences beyond the base seven, so L1 maintains generated rules too; the oracle
    // checks the base ones. A small activity cap, so merges and erasures change ranks at the cap
    val run = generatedRun(dir, 12 * 3600L, 12 * 3600L, 12 * 3600L)
      .withAudiences(24)
      .withSimCadences(Seq(2, 4))
      .withActivityCap(3)
    val runId    = s"gen-${System.nanoTime()}"
    val arms     = CdpStrategy.all.map(s => CdpBenchArm(s, newDbPath(runId, s.name), run))
    val ref      = arms.head
    val baseline = CdpBenchArm(CdpStrategy.B, newDbPath(runId, CdpStrategy.B.name), run)
    val l1Tick   = CdpBenchArm(CdpStrategy.L1Tick, newDbPath(runId, CdpStrategy.L1Tick.name), run)
    val ticks    = Seq(baseline, l1Tick)
    val oracle   = CdpOracle(run)
    try
      (arms ++ ticks).foreach(_.init())
      val sim       = CdpJourneySim(baseline, (1 +: run.simCadences).distinct)
      val liveTicks = Seq.newBuilder[CdpJourneySimRow]
      val findings  = Seq.newBuilder[CdpJourneyFinding]
      val scopes    = Seq.newBuilder[(Long, Long, Long)]
      run.epochs shouldBe 14
      val scores = Seq.newBuilder[CdpIdentityScore]
      val churn  = Seq.newBuilder[(Int, Long, Long)]
      run
        .clock
        .foreach { e =>
          (arms ++ ticks).foreach { a =>
            a.offer(e)
            a.prep(e)
            a.journey(e)
          }
          val refOutputs = CdpChecks.assertAgree(ref, arms.tail, e)
          // B: L0's prep, so the same prep outputs; its journey tick's differences are findings
          CdpChecks.assertPrepAgree(ref, baseline, e)
          findings ++= CdpJourneyTick.findings(ref, baseline, e)
          liveTicks ++= CdpJourneySim.report(baseline, e)
          val vBaseline = baseline.head
          sim.tick(e)
          baseline.head shouldBe vBaseline
          // L1-tick: L1's prep, and B's tick evaluated for its scope only, equal to B's
          CdpChecks.assertPrepAgree(ref, l1Tick, e)
          CdpChecks.assertTickAgree(baseline, l1Tick, e)
          scopes += CdpChecks.tickScope(l1Tick)
          oracle.epoch(e)
          CdpOracle.assertAgree(ref.arm, refOutputs, oracle, e)
          arms.foreach(a => scores += a.identityScore(e.epoch))
          arms.foreach(_.recordState(e))
          val u = ref.stateMetrics.last.unify
          churn += ((e.epoch, u.canonicalChanged, u.persistentChanged))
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
      // Shared devices, emails, and phones and junk values merge people, so precision is below 1;
      // devices that haven't logged in yet keep recall below 1
      val score = ref.identityScore(last.epoch)
      info(f"identity at epoch 14: precision ${score.precision}%.4f, recall ${score.recall}%.4f")
      (score.precision > 0.8 && score.precision < 1.0) shouldBe true
      (score.recall > 0.5 && score.recall < 1.0) shouldBe true
      // Freshness of both stages of every epoch, with lags measured from arrival and event time;
      // L1 rewrites events without the erased ones in every epoch that sealed data
      arms.foreach { a =>
        a.freshness.size shouldBe 2 * run.epochs
        a.freshness.forall(f => f.endToEndLag.zip(f.pipelineLag).forall(_ >= _)) shouldBe true
      }
      (ref.freshness.map(_.pipelineLag.size).sum > 0) shouldBe true
      arms(1)
        .maintenance
        .filter(m => m.table == "events" && m.refreshAction == "incremental")
        .forall(m => m.rowsCarried == 0 && m.rowsInserted == m.rowsTotal) shouldBe true
      // A recategorization puts in L1's scope the profiles that touched the product, beyond those
      // with events in the epoch; the reference change counts are the same in every strategy
      val references = arms.map(a => a.strategy -> a.stateMetrics.map(_.reference)).toMap
      references.values.map(_.map(r => (r.products, r.campaigns, r.orders))).toSet.size shouldBe 1
      val l1References = references(CdpStrategy.L1).tail
      info(s"cdp-bench L1 reference scope per epoch: ${l1References.mkString(" ")}")
      l1References.exists(r =>
        r.products > 0 && r.campaigns == 0 && r.orders == 0 && r.referenceAdded > 0 &&
          r.scopeProfiles > r.eventProfiles
      ) shouldBe true
      references(CdpStrategy.L0).forall(_.referenceProfiles == 0) shouldBe true
      // Entries agree by construction; B issued actions and reached outcomes
      val found = findings.result()
      found.filter(f => f.metric == "entries" && f.differs) shouldBe Nil
      (found.filter(_.metric.startsWith("action:")).map(_.b).sum > 0) shouldBe true
      // Identifiers whose canonical or persistent id changed since the previous epoch, in L0
      val changes = churn.result()
      info(s"cdp-bench id changes (epoch, canonical, persistent): ${changes.mkString(" ")}")
      info(s"cdp-bench journey findings: ${CdpJourneyTick.writeFindings(runId, found)}")
      // The simulation at cadence 1 is the live tick; at a slower cadence, waits due between
      // ticks are released late
      val simulated = sim.rows.toSeq
      simulated.filter(_.cadence == 1) shouldBe liveTicks.result()
      val totals            = CdpJourneySim.totals(simulated)
      def lag(k: Int): Long =
        totals
          .collect { case (`k`, _, "wait_lag_sec", n) =>
            n
          }
          .sum
      (lag(2) > lag(1)) shouldBe true
      info(s"cdp-bench journey simulation: ${CdpJourneySim.write(runId, simulated)}")
      sim.close()
      // After the first epoch, the scoped tick skips customers whose journeys can't move
      val reach = scopes.result()
      (reach.tail.map(_._3).sum < reach.tail.map(_._2).sum) shouldBe true
      info(
        s"cdp-bench journey tick cost: ${CdpJourneyTick.writeCost(runId, baseline, l1Tick, reach)}"
      )
      writeMetrics(runId, run, arms ++ ticks, scores.result())
    finally
      (arms ++ ticks).foreach(_.close())
      oracle.close()
    end try
  }

end CdpGenTest

object CdpGenTest:
  /** The identity graph of all rows as `cdp_identity_edges` builds it at the last epoch */
  def identityGraph(rows: CdpRows): Map[String, Seq[String]] =
    val edges = Seq.newBuilder[(String, String)]
    rows
      .customers
      .foreach { c =>
        edges += s"c:${c.customerId}" -> s"c:${c.customerId}"
        if c.email != null then
          edges += s"c:${c.customerId}" -> s"e:${c.email}"
        if c.phone != null then
          edges += s"c:${c.customerId}" -> s"p:${c.phone}"
      }
    (rows.snapshot ++ rows.stream).foreach { e =>
      if e.anonymousId != null then
        edges += s"d:${e.anonymousId}" -> s"d:${e.anonymousId}"
      if e.customerId != null then
        edges += s"c:${e.customerId}" -> s"c:${e.customerId}"
      if e.anonymousId != null && e.customerId != null then
        edges += s"d:${e.anonymousId}" -> s"c:${e.customerId}"
    }
    val all = edges.result().distinct
    (all ++ all.map(_.swap)).groupMap(_._1)(_._2).view.mapValues(_.distinct).toMap

  /**
    * Components of the graph; the rounds min-label propagation needs (the largest distance from a
    * component's smallest node); and the components whose keys belong to more than one person
    */
  def components(g: Map[String, Seq[String]], truth: Seq[CdpIdentity]): (Int, Int, Int) =
    val prefix = Map(
      "customer_id"  -> "c:",
      "anonymous_id" -> "d:",
      "email"        -> "e:",
      "phone"        -> "p:"
    )
    val owner  = truth.map(t => s"${prefix(t.keyType)}${t.keyValue}" -> t.personId).toMap
    val seen   = scala.collection.mutable.Set.empty[String]
    var n      = 0
    var rounds = 0
    var mixed  = 0
    g.keys
      .toSeq
      .sorted
      .foreach { start =>
        if !seen.contains(start) then
          // Keys sort ascending, so the first unseen key is its component's smallest node
          n += 1
          var frontier = Seq(start)
          var depth    = 0
          val people   = scala.collection.mutable.Set.empty[String]
          seen += start
          while frontier.nonEmpty do
            frontier.foreach(k => owner.get(k).foreach(people += _))
            val next = frontier.flatMap(g(_)).filterNot(seen.contains).distinct
            next.foreach(seen += _)
            if next.nonEmpty then
              depth += 1
            frontier = next
          rounds = math.max(rounds, depth)
          if people.size > 1 then
            mixed += 1
      }
    (n, rounds, mixed)

  end components

  /** Row counts of the CI dataset; a change to generated values updates them and the checksum */
  val ciRows: Seq[(String, Long)] = Seq(
    "customers"         -> 68L,
    "attribute_updates" -> 5L,
    "deletion_requests" -> 6L,
    "snapshot_events"   -> 840L,
    "stream_events"     -> 1951L,
    "order_lines"       -> 19L,
    "order_updates"     -> 0L,
    "truth/identities"  -> 389L,
    "products"          -> 36500L,
    "campaigns"         -> 78L
  )

  val ciChecksum: String = "9e49c75806a81e87f5aa39707a1d81cb7b9f642f6df5d898b1a58baebde74690"

  /** The checksum of the CI dataset's tables before reference data; their values haven't moved */
  val ciChecksumBeforeReference: String =
    "a5369cd74a16da10a822feb5eddfbadefaaae1b1c7294ceceb3c1a3e8a61a06c"

  /** The SHA-256 of the CI dataset's 24 curated audiences under the `simple` complexity */
  val ciRulesDigest: String = "7a616e3718b0fda7841c90ee667db39af632e6dcf84e52854b6d727d2686ff8d"

  def digest(s: String): String =
    java
      .security
      .MessageDigest
      .getInstance("SHA-256")
      .digest(s.getBytes(java.nio.charset.StandardCharsets.UTF_8))
      .map(b => f"${b & 0xff}%02x")
      .mkString

end CdpGenTest
