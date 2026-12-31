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
package wvlet.lang.engine.dispatch

import wvlet.lang.api.v1.query.PastRun
import wvlet.lang.api.v1.query.PlanFeatures
import wvlet.lang.api.v1.query.QueryEngine
import wvlet.lang.api.v1.query.QueryOutcome
import wvlet.lang.api.v1.query.ResourceUsage
import wvlet.uni.test.UniTest

import scala.concurrent.duration.*

class DispatchPolicyTest extends UniTest:
  import QueryEngine.Cluster
  import QueryEngine.Local

  private val GB      = 1L << 30
  private val now     = 100.days.toMillis
  private val policy  = DispatchPolicy()
  private val trials  = DispatchPolicy(DispatchOptions(trials = true))
  private val tenGB   = PlanFeatures(scans = 2, joins = 1).withInputBytes(10 * GB)
  private val engines = Seq(
    EngineCandidate(Local, Some(4000)),
    EngineCandidate(Cluster, Some(3000), startMillis = 750)
  )

  // The first is the newest one
  private def history(rs: PastRun*): Seq[PastRun] = rs
    .zipWithIndex
    .map((r, i) => r.copy(number = rs.size - i, endedAt = now - (i + 1).hours.toMillis))

  private def ran(engine: QueryEngine, millis: Long, features: PlanFeatures = tenGB): PastRun =
    PastRun(engine, QueryOutcome.FINISHED, 1, 0, Some(millis), features)

  private def ended(engine: QueryEngine, outcome: QueryOutcome): PastRun = PastRun(
    engine,
    outcome,
    1,
    0,
    Some(1000),
    tenGB
  )

  private def request(runs: Seq[PastRun], features: PlanFeatures = tenGB): DispatchRequest =
    DispatchRequest(Local, engines, features, runs, Nil, now)

  private def choose(runs: PastRun*): DispatchChoice = policy.choose(request(history(runs*)))

  test("should keep the default engine without history") {
    val c = choose()
    c.engine shouldBe Local
    c.reason shouldBe DispatchReason.NoHistory
    policy.choose(request(Nil).copy(candidates = engines.take(1))).reason shouldBe
      DispatchReason.OnlyEngine
  }

  test("should move to an engine that was clearly faster") {
    val c = choose(ran(Cluster, 2000), ran(Local, 6000))
    c.engine shouldBe Cluster
    c.reason shouldBe DispatchReason.Faster
    c.explain shouldBe
      "cluster: faster in past runs; cluster 2000 ms (1 run), local 6000 ms (1 run)"
    choose(ran(Cluster, 5700), ran(Local, 6000)).engine shouldBe Local
    // A few milliseconds aren't worth it
    choose(ran(Cluster, 20), ran(Local, 60)).engine shouldBe Local
  }

  test("should not depend on the order of the history") {
    val runs = history(ran(Cluster, 2000), ran(Cluster, 9000), ran(Local, 6000), ran(Local, 3000))
    runs.permutations.map(rs => policy.choose(request(rs))).toSet.size shouldBe 1
  }

  test("should run a query elsewhere after it ran out of memory or time") {
    Seq(QueryOutcome.OUT_OF_MEMORY, QueryOutcome.TIMED_OUT).foreach { outcome =>
      val c = choose(ended(Local, outcome), ran(Local, 1000), ran(Cluster, 9000))
      c.engine shouldBe Cluster
      c.reason shouldBe DispatchReason.AvoidsFailure
      // Also without a run there
      choose(ended(Local, outcome)).engine shouldBe Cluster
      // And after successful runs elsewhere
      choose(ran(Cluster, 9000), ended(Local, outcome)).engine shouldBe Cluster
    }
  }

  test("should not blame an engine for other failures") {
    Seq(QueryOutcome.FAILED, QueryOutcome.CANCELED).foreach { outcome =>
      choose(ended(Local, outcome), ran(Local, 1000), ran(Cluster, 9000)).engine shouldBe Local
      // They don't hide an earlier one either
      choose(ended(Local, outcome), ended(Local, QueryOutcome.OUT_OF_MEMORY)).engine shouldBe
        Cluster
    }
  }

  test("should come back to an engine some time after its failure and some runs elsewhere") {
    def after(d: FiniteDuration, failures: Int, elsewhere: Int) =
      val runs =
        Seq.fill(elsewhere)(ran(Cluster, 9000)) ++
          Seq.fill(failures)(ended(Local, QueryOutcome.OUT_OF_MEMORY).copy(endedAt = -1))
      val at = history(runs*).map(r =>
        if r.isEngineFailure then
          r.copy(endedAt = now - d.toMillis)
        else
          r
      )
      policy.choose(request(at)).engine
    after(29.days, 1, 5) shouldBe Cluster
    after(31.days, 1, 5) shouldBe Local
    after(31.days, 2, 5) shouldBe Cluster
    // A query that runs once a month
    after(31.days, 1, 0) shouldBe Cluster
    after(31.days, 1, 1) shouldBe Cluster
  }

  test("should not clear a failure by a run on a much smaller input") {
    val small = tenGB.withInputBytes(GB)
    val runs  = history(
      ran(Local, 400, small),
      ran(Cluster, 9000),
      ended(Local, QueryOutcome.OUT_OF_MEMORY)
    )
    policy.choose(request(runs)).engine shouldBe Cluster
    policy.choose(request(runs, small)).engine shouldBe Local
  }

  test("should not move to an engine that lacks the memory for a larger input") {
    val used  = ResourceUsage(peakMemoryBytes = Some(3 * GB))
    val runs  = history(ran(Cluster, 2000).copy(resources = used), ran(Local, 6000))
    val small = engines.map(_.copy(memoryLimitBytes = Some(4 * GB)))
    policy.choose(request(runs).copy(candidates = small)).engine shouldBe Cluster
    val large = request(runs, tenGB.withInputBytes(100 * GB)).copy(candidates = small)
    policy.choose(large).engine shouldBe Local
  }

  test("should repeat a comparison that shows that the default engine became faster") {
    val before               = Seq.fill(9)(ran(Cluster, 3000)) ++ Seq.fill(9)(ran(Local, 6000))
    def next(runs: PastRun*) = choose(runs ++ before*)
    next(ran(Local, 1000)).reason shouldBe DispatchReason.Refresh
    next(ran(Local, 1000), ran(Local, 1000)).engine shouldBe Local
    next(Seq.fill(3)(ran(Local, 1000))*).reason shouldBe DispatchReason.NoClearGain
    // It was only one unusual run
    next(ran(Local, 6000), ran(Local, 1000)).engine shouldBe Cluster
  }

  test("should come back to an engine for a much smaller input, but not right after its failure") {
    val small  = tenGB.withInputBytes(GB)
    val failed = ended(Local, QueryOutcome.OUT_OF_MEMORY)
    policy.choose(request(history(failed), small)).engine shouldBe Cluster
    val runs = history(ran(Cluster, 9000), failed, ran(Local, 4000))
    policy.choose(request(runs, small)).engine shouldBe Local
    policy.choose(request(runs)).engine shouldBe Cluster
  }

  test("should take the engine whose failure is oldest when all failed") {
    val c = choose(
      ended(Local, QueryOutcome.OUT_OF_MEMORY),
      ended(Cluster, QueryOutcome.OUT_OF_MEMORY)
    )
    c.engine shouldBe Cluster
    c.reason shouldBe DispatchReason.AllFailed
  }

  test("should not follow one or two unusual runs, but a lasting change") {
    val before = Seq.fill(6)(ran(Cluster, 2000)) ++ Seq.fill(3)(ran(Local, 6000))
    val slow   = ran(Cluster, 20000)
    choose(slow +: before*).engine shouldBe Cluster
    choose(slow +: slow +: before*).engine shouldBe Cluster
    choose(slow +: slow +: slow +: before*).engine shouldBe Local
  }

  test("should stay on the default engine when another one's times vary much") {
    val local = Seq.fill(3)(ran(Local, 6000))
    choose(Seq(2000L, 30000L, 2100L, 25000L).map(ran(Cluster, _)) ++ local*).engine shouldBe Local
  }

  test("should scale past times by the size of the input") {
    // The cluster's start doesn't pay off for a small input, but for a large one
    val runs = history(ran(Cluster, 1250), ran(Local, 1000))
    policy.choose(request(runs)).engine shouldBe Local
    val c = policy.choose(request(runs, tenGB.withInputBytes(100 * GB)))
    c.engine shouldBe Cluster
    c.predictions.map(p => p.engine -> p.millis.round) shouldBe Seq(Cluster -> 5750, Local -> 10000)
    // Unknown sizes aren't guessed
    policy.choose(request(runs, tenGB.noInputBytes())).predictions.map(_.millis.round) shouldBe
      Seq(1000, 1250)
  }

  test("should predict CPU time and memory on their own") {
    def usage(millis: Long, cpu: Long, memory: Option[Long]) = ran(Local, millis).copy(resources =
      ResourceUsage(cpuNanos = Some(cpu), peakMemoryBytes = memory)
    )
    val c = choose(usage(9000, 50, Some(GB)), usage(1000, 50, None), usage(3000, 60, Some(GB)))
    val p = c.predictions.find(_.engine == Local).get
    p.millis shouldBe 3000.0
    p.cpuNanos shouldBe Some(50.0)
    p.peakMemoryBytes shouldBe Some(GB.toDouble)
    choose(ran(Local, 10)).predictions.head.peakMemoryBytes shouldBe None
  }

  test("should try another engine only when asked, and only for early runs of longer queries") {
    val first = history(ran(Local, 6000))
    policy.choose(request(first)).engine shouldBe Local
    val c = trials.choose(request(first))
    c.engine shouldBe Cluster
    c.reason shouldBe DispatchReason.Trial
    trials.choose(request(Nil)).engine shouldBe Local
    trials.choose(request(history(ran(Local, 90)))).engine shouldBe Local
    trials.choose(request(history(Seq.fill(3)(ran(Local, 6000))*))).engine shouldBe Local
    // Not one that is expected to take much longer
    val slow = engines.updated(1, EngineCandidate(Cluster, Some(40000)))
    trials.choose(request(first).copy(candidates = slow)).engine shouldBe Local
  }

  test("should not expect the start of an engine to take longer with the work") {
    // The rule expected 200 ms on the local engine, and 750 + 350 ms on the cluster
    val rule = Seq(
      EngineCandidate(Local, Some(200)),
      EngineCandidate(Cluster, Some(1100), startMillis = 750)
    )
    val c = trials.choose(request(history(ran(Local, 1600))).copy(candidates = rule))
    c.predictions.find(_.engine == Cluster).get.millis shouldBe 750.0 + 350 * 8
    c.engine shouldBe Cluster
    c.reason shouldBe DispatchReason.Trial
    // The faster a run on the cluster, the faster the local engine is expected to be
    val local = Seq(400L, 749L, 751L, 1100L, 3000L).map { ms =>
      val d = trials.choose(request(history(ran(Cluster, ms))).copy(candidates = rule))
      d.predictions.find(_.engine == Local).get.millis
    }
    local shouldBe local.sorted
  }

  test(
    "should not try an engine again, or for the first time, for the wait before its first worker"
  ) {
    def engine(waitMillis: Double, runs: PastRun*): QueryEngine =
      val candidates = Seq(
        EngineCandidate(Local, Some(5000)),
        EngineCandidate(Cluster, Some(4000), waitMillis = waitMillis)
      )
      trials.choose(request(history(runs*)).copy(candidates = candidates)).engine
    // The cluster ran as estimated, so its wait isn't a surprise
    engine(21000, ran(Cluster, 4000), ran(Local, 5000)) shouldBe Local
    // The first run would take 25 seconds
    engine(21000, ran(Local, 5000)) shouldBe Local
    engine(0, ran(Local, 5000)) shouldBe Cluster
  }

  test("should end the trials with the third run, however many engines there are") {
    val trino = QueryEngine("trino")
    val all   = engines :+ EngineCandidate(trino, Some(4000))
    // The run on Trino took far longer than the rule makes expect, which may have been unusual
    val runs = Seq(ran(trino, 30_000), ran(Cluster, 3000), ran(Local, 4000))
    trials.choose(request(history(runs*)).copy(candidates = all)).engine shouldBe Cluster
  }

  test("should try an unknown engine late only for a query that takes long") {
    val trino                      = QueryEngine("trino")
    val unknown                    = Seq(EngineCandidate(Local), EngineCandidate(trino))
    def next(millis: Long, n: Int) =
      trials
        .choose(request(history(Seq.fill(n)(ran(Local, millis))*)).copy(candidates = unknown))
        .engine
    next(300, 1) shouldBe trino
    next(300, 5) shouldBe Local
    next(3000, 5) shouldBe trino
  }

  test("should try each engine once when nothing predicts their times") {
    val hive               = QueryEngine.sql("hive", "batch")
    val unknown            = Seq(Local, Cluster, hive).map(EngineCandidate(_))
    def next(rs: PastRun*) = trials.choose(request(history(rs*)).copy(candidates = unknown))
    val c                  = next(ran(Local, 6000))
    c.engine shouldBe Cluster
    c.reason shouldBe DispatchReason.Trial
    next(ran(Cluster, 2000), ran(Local, 6000)).engine shouldBe hive
    next(ran(hive, 90000), ran(Cluster, 2000), ran(Local, 6000)).engine shouldBe Cluster
    for o <- Seq(QueryOutcome.OUT_OF_MEMORY, QueryOutcome.FAILED) do
      next(ended(hive, o), ran(Cluster, 2000), ran(Local, 6000)).engine shouldBe Cluster
    // A run that also used another engine isn't among the runs, but counts as a try
    val mixed = request(history(ran(Local, 6000))).copy(tried = Set(Local, Cluster))
    trials.choose(mixed).engine shouldBe Local
    trials.choose(mixed.copy(candidates = unknown)).engine shouldBe hive
    trials.choose(mixed.copy(candidates = unknown.take(2))).engine shouldBe Local
    // Not for a short query, or without being asked
    next(ran(Local, 90)).engine shouldBe Local
    policy.choose(request(history(ran(Local, 6000))).copy(candidates = unknown)).engine shouldBe
      Local
    // An engine without an estimate beside those with one may be far slower
    val some = request(history(ran(Cluster, 2000), ran(Local, 6000)))
    trials.choose(some.copy(candidates = engines :+ EngineCandidate(hive))).engine shouldBe Cluster
  }

  test("should repeat a run that was unusually long before learning from it") {
    val c = trials.choose(request(history(ran(Cluster, 2000), ran(Local, 60000))))
    c.engine shouldBe Local
    c.reason shouldBe DispatchReason.Trial
  }

  test("should compare the default engine again after many runs elsewhere") {
    def after(n: Int) = policy.choose(
      request(history(Seq.fill(n)(ran(Cluster, 4000)) ++ Seq(ran(Local, 5000))*))
    )
    after(10).reason shouldBe DispatchReason.Faster
    after(30).engine shouldBe Local
    after(30).reason shouldBe DispatchReason.Refresh
    // Also if only the latest runs on each engine are kept
    val runs = history(Seq.fill(30)(ran(Cluster, 4000)) ++ Seq(ran(Local, 5000))*)
    policy.choose(request(runs.take(10) :+ runs.last)).reason shouldBe DispatchReason.Refresh
  }

  test("should learn from similar queries that both engines ran") {
    val similar = (1 to 6).flatMap(i =>
      history(ran(Local, 20000 + i * 100), ran(Cluster, 3000 + i * 10))
    )
    val c = policy.choose(request(Nil).copy(similar = similar))
    c.engine shouldBe Cluster
    c.reason shouldBe DispatchReason.PredictedFaster
    // Not from queries of another shape
    val other = similar.map(r => r.copy(features = r.features.copy(joins = 8)))
    policy.choose(request(Nil).copy(similar = other)).engine shouldBe Local
    // Nor when it doesn't fit the memory there
    val large = similar.map(_.copy(resources = ResourceUsage(peakMemoryBytes = Some(8 * GB))))
    val small = engines.map(_.copy(memoryLimitBytes = Some(4 * GB)))
    policy.choose(request(Nil).copy(similar = large, candidates = small)).engine shouldBe Local
  }

  test("should run the default engine once when a predicted gain didn't come true") {
    val similar = (1 to 6).flatMap(i => history(ran(Local, 20000 + i), ran(Cluster, 3000 + i)))
    val r       = request(history(ran(Cluster, 60000))).copy(similar = similar)
    policy.choose(r).engine shouldBe Local
    policy.choose(r.copy(runs = history(ran(Cluster, 3100)))).engine shouldBe Cluster
  }

  test("should not depend on the order of similar queries") {
    val similar = (1 to 9).map(i => ran(Cluster, 1000).copy(endedAt = i)) ++
      (1 to 9).map(i => ran(Cluster, 20000).copy(endedAt = 100 + i)) ++
      (1 to 9).map(i => ran(Local, 9000).copy(endedAt = i))
    Seq(similar, similar.reverse)
      .map(s => policy.choose(request(Nil).copy(similar = s)))
      .distinct
      .size shouldBe 1
  }

  test("should forget old runs") {
    val runs = history(ran(Cluster, 2000), ran(Local, 6000)).map(r =>
      r.copy(endedAt = now - 90.days.toMillis)
    )
    policy.choose(request(runs)).reason shouldBe DispatchReason.NoHistory
  }

end DispatchPolicyTest
