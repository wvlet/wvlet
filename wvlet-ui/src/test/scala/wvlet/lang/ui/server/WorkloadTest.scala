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
package wvlet.lang.ui.server

import wvlet.lang.api.v1.flow.FlowApi.FlowGraphFlow
import wvlet.lang.api.v1.flow.FlowApi.FlowGraphStage
import wvlet.lang.api.v1.flow.FlowApi.FlowRunSummary
import wvlet.lang.api.v1.flow.FlowApi.StageRunInfo
import wvlet.lang.api.v1.frontend.ClusterInfo
import wvlet.lang.api.v1.frontend.HeapInfo
import wvlet.lang.api.v1.frontend.MemoryPoolInfo
import wvlet.lang.api.v1.frontend.QueryCounts
import wvlet.lang.api.v1.frontend.ThreadPoolLoad
import wvlet.lang.api.v1.query.QueryStatus
import wvlet.lang.api.v1.query.QuerySummary
import wvlet.uni.test.UniTest

import java.time.Instant

class WorkloadTest extends UniTest:
  private val now = Instant.ofEpochMilli(10_000_000L)

  private def q(
      id: String,
      text: String,
      runMillis: Option[Long],
      status: QueryStatus = QueryStatus.FINISHED,
      session: Option[String] = Some("agent-a"),
      agoMillis: Long = 1000L,
      error: Option[String] = None
  ): QuerySummary =
    val created = now.minusMillis(agoMillis)
    QuerySummary(
      queryId = id,
      status = status,
      sessionId = session,
      queryHead = text,
      createdAt = created,
      startedAt = Some(created),
      runMillis = runMillis,
      errorMessage = error
    )

  test("should compute the median and MAD of a baseline") {
    Baseline.median(Seq(3.0, 1.0, 2.0)) shouldBe 2.0
    Baseline.median(Seq(1.0, 2.0, 3.0, 10.0)) shouldBe 2.5
    val b = Baseline.of(Seq(100.0, 110.0, 90.0, 105.0, 95.0, 1000.0)).get
    // One outlier moves neither the median nor the MAD much
    b.median shouldBe 102.5
    b.mad shouldBe 7.5
    b.count shouldBe 6
    Baseline.of(Nil) shouldBe None
  }

  test("should grade a value by its distance from the median in MADs") {
    val b = Baseline(100.0, 10.0, 10)
    b.deviation(95.0) shouldBe Deviation.Usual
    b.deviation(50.0) shouldBe Deviation.Usual
    b.deviation(120.0) shouldBe Deviation.Slow
    b.deviation(131.0) shouldBe Deviation.Anomalous
    Baseline(100.0, 10.0, 2).deviation(500.0) shouldBe Deviation.Unknown
    Baseline(100.0, 150.0, 10).isUnstable shouldBe true
  }

  test("should keep a band for a perfectly steady history") {
    val b = Baseline.of(Seq(200.0, 200.0, 200.0)).get
    b.mad shouldBe 10.0
  }

  test("should mask literals and comments in signatures") {
    Signature.of("from orders where id = 42 and name = 'it''s'") shouldBe
      "from orders where id = ? and name = ?"
    Signature.of("-- report\nfrom   t1\n  where x > 3.5") shouldBe "from t1 where x > ?"
    Signature.of("from t where x = 'a--b' and y = 1") shouldBe "from t where x = ? and y = ?"
    Signature.of("from t where day = '2026-11-27'") shouldBe
      Signature.of("from t where day = '2026-11-28'")
  }

  test("should not take a quote in a comment or a cut string for the start of a string") {
    Signature.of("-- don't count tests\nfrom t where name = 'a'") shouldBe "from t where name = ?"
    Signature.of("from t where name = 'a long te") shouldBe "from t where name = ?"
    Signature.of("from t where x = \"don't\" and y = 'a'") shouldBe
      "from t where x = \"don't\" and y = ?"
    Signature.of("from t where x = \"\"\"a \"-- b\"\"\" and y = 1") shouldBe
      "from t where x = \"\"\"a \"-- b\"\"\" and y = ?"
    Signature.of("from `it's` where cost$ = 1") shouldBe "from `it's` where cost$ = ?"
  }

  test("should group queries by client and signature") {
    val qs = Seq(
      q("1", "from t where id = 1", Some(10)),
      q("2", "from t where id = 2", Some(12)),
      q("3", "from u", Some(100), session = Some("agent-b")),
      q("4", "from t where id = 3", None, status = QueryStatus.RUNNING, agoMillis = 10)
    )
    val clients = Workload.clients(qs)
    clients.map(_.client) shouldBe Seq("agent-a", "agent-b")
    val sigs = clients.head.signatures
    sigs.map(_.signature) shouldBe Seq("from t where id = ?")
    sigs.head.queries.map(_.queryId) shouldBe Seq("4", "1", "2")
    sigs.head.running shouldBe 1
    // Only finished runs form the baseline
    sigs.head.baseline.get.count shouldBe 2
    Workload.clientOf(q("5", "x", None, session = None)) shouldBe Workload.NoSession
  }

  test("should count events per minute, oldest first") {
    val times = Seq(now.minusSeconds(10), now.minusSeconds(20), now.minusSeconds(70))
    Workload.perMinute(times, now, 3) shouldBe Seq(0.0, 1.0, 2.0)
  }

  test("should compare a flow's latest run with earlier successful runs only") {
    def run(id: String, start: Long, ms: Long, state: String = "success") = FlowRunSummary(
      id,
      "f",
      "f()",
      state,
      startedAtMillis = start,
      finishedAtMillis = Some(start + ms)
    )
    val h =
      Workload.flowHistories(
        Seq(
          run("4", 400, 9000),
          run("3", 300, 100),
          run("2", 200, 110),
          run("1", 100, 90),
          run("0", 0, 5, "failed")
        ),
        now.toEpochMilli
      )(FlowKey("f"))
    h.latest.map(_.runId) shouldBe Some("4")
    h.baseline.get.median shouldBe 100.0
    h.baseline.get.count shouldBe 3
  }

  private def stageRun(
      start: Long,
      stage: StageRunInfo,
      state: String = "success"
  ): FlowRunSummary = FlowRunSummary(
    s"r${start}",
    "f",
    "f",
    state,
    startedAtMillis = start,
    stages = List(stage)
  )

  private def timed(start: Long, ms: Long, rows: Option[Long], state: String = "success") =
    StageRunInfo(
      "a",
      state,
      1,
      startedAtMillis = Some(start),
      finishedAtMillis = Some(start + ms),
      rows = rows
    )

  test("should compare a stage with its earlier successes, also those in failed flow runs") {
    val h =
      StageStats.histories(
        Seq(
          stageRun(600, timed(600, 9000, None, "failed"), "failed"),
          stageRun(500, timed(500, 100, Some(7)), "failed"),
          stageRun(400, timed(400, 5000, None, "failed"), "failed"),
          stageRun(300, timed(300, 110, Some(5))),
          stageRun(200, timed(200, 90, Some(3))),
          // Recorded before stages had timings
          stageRun(100, StageRunInfo("a", "success", 1))
        )
      )("a")
    h.latest.map(_.run.runId) shouldBe Some("r600")
    h.baseline.map(_.median) shouldBe Some(100.0)
    h.baseline.map(_.count) shouldBe Some(3)
    // The latest run has no row count yet
    h.lastRows shouldBe Some(7L)
    StageStats.histories(Seq(stageRun(1, timed(1, 1, None)).copy(stages = Nil))) shouldBe Map.empty
    // Absent from the latest flow run: every success is an earlier one
    val absent =
      StageStats.histories(
        Seq(
          stageRun(400, timed(400, 1, None)).copy(stages = Nil),
          stageRun(300, timed(300, 9, None))
        )
      )("a")
    absent.baseline.map(_.count) shouldBe Some(1)
  }

  test("should scale edge widths by the logarithm of rows") {
    StageStats.edgeWidth(None) shouldBe StageStats.DefaultEdgeWidth
    StageStats.edgeWidth(Some(0L)) shouldBe StageStats.MinEdgeWidth
    StageStats.edgeWidth(Some(Long.MaxValue)) shouldBe StageStats.MaxEdgeWidth
    val ws = Seq(1L, 1000L, 1000000L, 1000000000L).map(n => StageStats.edgeWidth(Some(n)))
    ws shouldBe ws.sorted.distinct
  }

  test("should show an input rate only for a working stage with a counted input") {
    val in      = Some(timed(0, 100, Some(5000)))
    val running = StageRunInfo("b", "running", 1, startedAtMillis = Some(100L))
    StageStats.inputRate(in, Some(running), 2100L) shouldBe Some(2500.0)
    StageStats.inputRate(in, Some(running), 100L) shouldBe None
    StageStats.inputRate(None, Some(running), 2100L) shouldBe None
    StageStats.inputRate(in.map(_.copy(rows = None)), Some(running), 2100L) shouldBe None
    StageStats.inputRate(in, Some(running.copy(state = "success")), 2100L) shouldBe None
    StageStats.inputRate(in, Some(running.copy(waitingSinceMillis = Some(100L))), 2100L) shouldBe
      None
  }

  test("should keep the rate labels into a stage apart, also from the next row's") {
    for n <- 1 to FlowLayout.MaxRateLabels do
      val ys = FlowLayout.rateLabelOffsets(n)
      ys.size shouldBe n
      // The widest edge passes between the labels
      ys.forall(y =>
        math.abs(y) - FlowLayout.RateLabelH / 2 >= StageStats.MaxEdgeWidth / 2
      ) shouldBe true
      ys.zip(ys.drop(1)).forall((a, b) => b - a >= FlowLayout.RateLabelH) shouldBe true
      (ys.last - ys.head + FlowLayout.RateLabelH <= FlowsView.RowH) shouldBe true
  }

  test("should not claim a usual time from too few runs") {
    SloBar.describe(5000L, Some(Baseline(4000.0, 200.0, 2))) shouldBe
      "5.0 s · too few earlier runs to compare (2)"
    SloBar.describe(5000L, Some(Baseline(4000.0, 200.0, 3))) shouldContain "usual 4.0 s"
  }

  test("should tint a running bar only past a usable band") {
    val b = Some(Baseline(100.0, 10.0, 5))
    SloBar.lateTone(105L, b) shouldBe ""
    SloBar.lateTone(120L, b) shouldBe " wv-slo--late-warn"
    SloBar.lateTone(140L, b) shouldBe " wv-slo--late-bad"
    SloBar.lateTone(140L, Some(Baseline(100.0, 10.0, 2))) shouldBe ""
    SloBar.lateTone(140L, None) shouldBe ""
  }

  test("should describe a stage in one line") {
    val ok = Some(timed(0, 21600, Some(1500000)))
    StageStats.describe(ok, 0L, full = true) shouldBe "success · 21.6 s · 1.5M rows"
    StageStats.describe(ok, 0L, full = false) shouldBe "21.6 s · 1.5M rows"
    StageStats.describe(Some(StageRunInfo("a", "success", 1)), 0L, full = false) shouldBe "success"
    StageStats.describe(
      Some(StageRunInfo("a", "running", 2, startedAtMillis = Some(0L))),
      3000L,
      full = false
    ) shouldBe "running · 3.0 s · ×2"
    StageStats.describe(None, 0L, full = false) shouldBe "no run yet"
  }

  test("should format counts compactly") {
    Seq(0L, 850L, 12345L, 999960L, 4500000L).map(Fmt.compact) shouldBe
      Seq("0", "850", "12.3K", "1.0M", "4.5M")
  }

  test("should lay out a flow from its sources to its outputs") {
    val flow = FlowGraphFlow(
      "revenue",
      "revenue.wv",
      List(
        FlowGraphStage("enriched", inputs = List("orders", "customers")),
        FlowGraphStage("daily", inputs = List("enriched")),
        FlowGraphStage("by_region", inputs = List("enriched")),
        FlowGraphStage("report", inputs = List("daily"), dependsOn = List("by_region"))
      )
    )
    val layout = FlowLayout.of(flow)
    val nodes  = layout.nodes.map(n => n.id -> n).toMap
    nodes("orders").isSource shouldBe true
    nodes("orders").column shouldBe 0
    nodes("customers").row shouldBe 1
    nodes("enriched").column shouldBe 1
    nodes("daily").column shouldBe 2
    nodes("by_region").row shouldBe 1
    nodes("report").column shouldBe 3
    layout.nodes.filter(_.isOutput).map(_.id) shouldBe Seq("report")
    layout.edges shouldContain LaneEdge("by_region", "report", isControl = true)
    layout.edges shouldContain LaneEdge("orders", "enriched", isControl = false)
    layout.columns shouldBe 4
  }

  test("should place a table next to the first stage that reads it") {
    val layout = FlowLayout.of(
      FlowGraphFlow(
        "web",
        "web.wv",
        List(
          FlowGraphStage("sessions", inputs = List("web_events")),
          FlowGraphStage("segments", inputs = List("sessions", "customers"))
        )
      )
    )
    layout.nodes.map(n => n.id -> n.column).toMap shouldBe
      Map("web_events" -> 0, "sessions" -> 1, "customers" -> 1, "segments" -> 2)
  }

  test("should start a flow without external inputs in the first column") {
    val layout = FlowLayout.of(
      FlowGraphFlow(
        "f",
        "f.wv",
        List(FlowGraphStage("a"), FlowGraphStage("b", dependsOn = List("a")))
      )
    )
    layout.nodes.map(n => n.id -> n.column) shouldBe Seq("a" -> 0, "b" -> 1)
  }

  test("should raise attention cards for failures and slow runs") {
    val history = (1 to 6).map(i => q(s"h${i}", "from t where id = 1", Some(100L + i)))
    val slow    = q(
      "slow",
      "from t where id = 9",
      None,
      status = QueryStatus.RUNNING,
      agoMillis = 5000
    )
    val failed = q(
      "bad",
      "from u",
      None,
      status = QueryStatus.FAILED,
      error = Some("Column not found: x")
    )
    val cards = Attention.of(history :+ slow :+ failed, None, Map.empty, now)
    cards.map(_.id) shouldBe Seq("query-failed-bad", "query-slow-slow")
    cards.head.detail shouldContain "Column not found: x"
    cards(1).actions shouldContain AttentionAction.CancelQuery("slow")
  }

  test("should raise a card for a flow run far slower than earlier runs") {
    def run(id: String, start: Long, ms: Long) = FlowRunSummary(
      id,
      "daily",
      "daily()",
      "success",
      startedAtMillis = start,
      finishedAtMillis = Some(start + ms)
    )
    val runs  = Seq(run("4", 400, 5000), run("3", 300, 100), run("2", 200, 110), run("1", 100, 90))
    val cards = Attention.of(Nil, None, Workload.flowHistories(runs, now.toEpochMilli), now)
    cards.map(_.id) shouldBe Seq("flow-slow-4")
    cards.head.title shouldBe "Flow daily took far longer than usual"
  }

  test("should stay quiet about a delay that nobody notices") {
    val history = (1 to 6).map(i => q(s"h${i}", "from t where id = 1", Some(20L)))
    val slower  = q(
      "slower",
      "from t where id = 9",
      None,
      status = QueryStatus.RUNNING,
      agoMillis = 24
    )
    Attention.of(history :+ slower, None, Map.empty, now) shouldBe Nil
  }

  test("should show all queries of a status each time a card asks for them") {
    val state = ConsoleState(ServerConnection())
    state.session  := Some("a")
    state.statuses := Set(QueryStatus.QUEUED)
    state.showAll(QueryStatus.QUEUED)
    state.showAll(QueryStatus.QUEUED)
    state.statuses.get shouldBe Set(QueryStatus.QUEUED)
    state.session.get shouldBe None
  }

  test("should tell flows of the same name in different projects apart") {
    def run(id: String, project: Option[String], start: Long, ms: Long, state: String = "success") =
      FlowRunSummary(
        id,
        "daily",
        "daily()",
        state,
        startedAtMillis = start,
        finishedAtMillis = Some(start + ms),
        project = project
      )
    val slow = (1 to 4).map(i => run(s"a${i}", Some("a"), i, 9000))
    val fast = (1 to 4).map(i => run(s"b${i}", Some("b"), i, 100 + i))
    val runs =
      slow ++ fast ++
        Seq(
          run("a5", Some("a"), 100, 10, "failed"),
          run("b5", Some("b"), 200, 100),
          run("folder", None, 300, 100)
        )
    val flows = Workload.flowHistories(runs, now.toEpochMilli)
    flows.keySet shouldBe
      Set(FlowKey("daily"), FlowKey("daily", Some("a")), FlowKey("daily", Some("b")))
    flows(FlowKey("daily", Some("b"))).baseline.get.median < 200 shouldBe true

    // The later success of the other project doesn't hide the failure
    val cards = Attention.of(Nil, None, flows, now)
    cards.map(_.id) shouldBe Seq("flow-failed-a5")
    cards.head.title shouldBe "Flow a/daily failed"
    cards.head.actions shouldContain AttentionAction.OpenFlow(FlowKey("daily", Some("a")))
  }

  test("should stay quiet when everything runs as usual") {
    val qs = (1 to 6).map(i => q(s"h${i}", "from t", Some(100L)))
    Attention.of(qs, None, Map.empty, now) shouldBe Nil
  }

  test("should count a flow that runs or waits as on time, until it takes far longer than usual") {
    def history(state: String, ms: Long) =
      val old = (1 to 5).map(i =>
        FlowRunSummary(s"o${i}", "f", "f()", "success", i * 1000L, Some(i * 1000L + 100))
      )
      val last = FlowRunSummary("last", "f", "f()", state, now.toEpochMilli - ms)
      Workload.flowHistories(old :+ last, now.toEpochMilli)(FlowKey("f"))
    def onTime(state: String, ms: Long) = Workload.isOnTime(history(state, ms), now.toEpochMilli)
    onTime("running", 100) shouldBe true
    onTime("running", 60_000) shouldBe false
    // It waits, whatever the time
    onTime("queued", 60_000) shouldBe true
    onTime("failed", 100) shouldBe false
    onTime("cancelled", 100) shouldBe false
  }

  test("should not count canceled queries as failed") {
    val g = SignatureGroup(
      "from t",
      Seq(
        q("a", "from t", None, status = QueryStatus.CANCELED),
        q("b", "from t", None, status = QueryStatus.FAILED)
      ),
      None
    )
    g.failed shouldBe 1
    ClientGroup("agent-a", g.queries, Seq(g)).failed shouldBe 1
  }

  test("should raise cards for a failed flow run and for the state of the server") {
    val run = FlowRunSummary(
      "r1",
      "daily",
      "daily()",
      "failed",
      startedAtMillis = now.toEpochMilli - 5000,
      stages = List(StageRunInfo("load", "failed", 1, error = Some("Disk full\nat x")))
    )
    val waiting = Seq(40_000L, 60_000L).map(ms =>
      q(s"w${ms}", s"from t${ms}", None, status = QueryStatus.QUEUED, agoMillis = ms).copy(
        startedAt = None,
        queuedMillis = ms
      )
    )
    val cluster = ClusterInfo(
      "1",
      "s",
      now,
      0,
      8,
      QueryCounts(4, 2, 0, 4, 100),
      MemoryPoolInfo(92, Some(100), None, 4, 2, None),
      ThreadPoolLoad(4, 4, 2),
      ThreadPoolLoad(8, 8, 0),
      HeapInfo(1, 1, 1)
    )
    val cards = Attention.of(
      waiting,
      Some(cluster),
      Workload.flowHistories(Seq(run), now.toEpochMilli),
      now
    )
    cards.map(_.severity).map(_.rank) shouldBe Seq(0, 1, 1, 2)
    cards.head.title shouldBe "Flow daily failed at load"
    cards.head.detail shouldContain "Disk full"
    cards.head.detail.contains("at x") shouldBe false
    val queued = cards.find(_.tag == "queue").get
    queued.id shouldBe "queued-w60000"
    queued.detail shouldContain "4 of 4 slots are busy"
    cards.find(_.id == "memory-pool").get.title shouldContain "92% of the pool"
    cards.last.title shouldContain "stopped 2 queries"
    // Below the limit, and nothing killed
    val calm = cluster.copy(memoryPool = MemoryPoolInfo(89, Some(100), None, 4, 0, None))
    Attention.of(Nil, Some(calm), Map.empty, now) shouldBe Nil
  }

  test("should raise a dismissed card again once its cause was gone for a while") {
    val seen = Attention.stillDismissed(Map("memory-pool" -> 0L), Set("memory-pool"), 50_000)
    seen shouldBe Map("memory-pool" -> 50_000L)
    // A pool that moves around the limit doesn't bring it back each time
    Attention.stillDismissed(seen, Set.empty, 100_000) shouldBe seen
    Attention.stillDismissed(seen, Set.empty, 110_000) shouldBe Map.empty
  }

end WorkloadTest
