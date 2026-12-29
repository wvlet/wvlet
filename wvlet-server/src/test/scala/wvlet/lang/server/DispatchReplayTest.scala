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
package wvlet.lang.server

import wvlet.lang.api.v1.query.PlanFeatures
import wvlet.lang.api.v1.query.QueryEngine
import wvlet.lang.api.v1.query.QueryOutcome
import wvlet.lang.api.v1.query.QueryUsage
import wvlet.uni.test.UniTest

class DispatchReplayTest extends UniTest:
  private def measured(
      template: String,
      engine: String,
      millis: Long,
      outcome: QueryOutcome = QueryOutcome.FINISHED,
      rows: String = "a",
      limited: Boolean = false
  ): Seq[MeasuredRun] = Seq("p1", "p2").map(p =>
    MeasuredRun(
      template,
      p,
      engine,
      1,
      QueryUsage(
        Seq(QueryEngine(engine)),
        outcome,
        wallMillis = Some(millis),
        features = Some(PlanFeatures(scans = 1, inputBytes = Some(1L << 30)))
      ),
      rows = Option.when(outcome == QueryOutcome.FINISHED && !limited)(rows),
      limited = limited
    )
  )

  private def replayed(runs: Seq[MeasuredRun], default: String): Map[String, ReplayResult] =
    DispatchReplay(runs, default)
      .replay(runs.map(_.engine).toSet, _ => true, 2000, 1)
      .map(r => r.policy -> r)
      .toMap

  test("should compare each engine alone and the learned choices with the best engine") {
    val r = replayed(
      measured("a", "trino", 10_000) ++ measured("a", "local", 1_000) ++
        measured("b", "trino", 2_000) ++ measured("b", "local", 20_000),
      default = "trino"
    )
    (r("only trino").overBest > 1.5) shouldBe true
    (r("only local").overBest > 1.5) shouldBe true
    // Without trials nothing tells how fast the other engine is
    r("learned").engines.keySet shouldBe Set("trino")
    (r("learned, trials").overBest < 1.1) shouldBe true
    (r("learned, trials").regressions < 10) shouldBe true
  }

  test("should add the time of a run elsewhere to one that fails") {
    val r = replayed(
      measured("a", "local", 5_000, QueryOutcome.OUT_OF_MEMORY) ++ measured("a", "hive", 60_000),
      default = "local"
    )
    val alone = r("only local")
    alone.millis / alone.queries shouldBe 65_000.0
    alone.bestMillis / alone.queries shouldBe 60_000.0
    (r("learned").repeatedFailures < 5) shouldBe true
    (r("learned").overBest < 1.01) shouldBe true
  }

  test("should count a run that was stopped at the time limit as a failure") {
    val r = replayed(
      measured("a", "hive", 30_000, QueryOutcome.CANCELED, limited = true) ++
        measured("a", "local", 1_000),
      default = "hive"
    )
    (r("learned").overBest < 1.2) shouldBe true
  }

  test("should leave out an engine that returns other rows or can't run a query") {
    val runs =
      measured("a", "local", 1_000) ++ measured("a", "trino", 1_000) ++
        measured("a", "hive", 10, rows = "b") ++ measured("b", "local", 1_000) ++
        measured("b", "trino", 10, QueryOutcome.FAILED)
    val replay = DispatchReplay(runs, "local")
    replay.excluded shouldBe
      Map(("a", "hive") -> "other rows", ("b", "trino") -> "fails", ("b", "hive") -> "not measured")
    replay.candidates shouldBe Map("a" -> Seq("local", "trino"), "b" -> Seq("local"))
    // The rows of the default engine count, not those of the most engines
    DispatchReplay(runs, "hive").candidates("a") shouldBe Seq("hive")
  }

  test("should know the input of a query when only one engine's runs tell it") {
    val cluster = measured("a", "cluster", 2_000).map(r =>
      r.copy(usage = r.usage.copy(features = Some(PlanFeatures(scans = 1))))
    )
    val r = replayed(measured("a", "local", 4_000) ++ cluster, default = "local")
    // Without the input it has no estimate for the cluster, and never tries it
    val engines = r("learned, trials").engines
    (engines("cluster") > engines("local") * 10) shouldBe true
  }

  test("should hold out the same queries at every scale") {
    DispatchReplay.isHeldOut("tpch-1/q3") shouldBe DispatchReplay.isHeldOut("tpch-100/q3")
    val heldOut = (1 to 22).count(i => DispatchReplay.isHeldOut(s"tpch-1/q${i}"))
    (heldOut > 11) shouldBe true
    (heldOut < 20) shouldBe true
  }

  test("should read the runs that were written") {
    val r = measured("a", "local", 5).head
    val f = java.nio.file.Files.createTempFile("runs", ".jsonl")
    java.nio.file.Files.writeString(f, s"${MeasuredRun.toJson(r)}\n")
    MeasuredRun.read(Seq(f)) shouldBe Seq(r)
  }

  test("should take results that differ only in rounding as the same") {
    val lines = Map(
      "a" -> Seq("A|25.51|1.0"),
      "b" -> Seq("A|25.5078|1.0"),
      "c" -> Seq("A|25.62|1.0"),
      "d" -> Seq("A|25.51|1.0", "B|1.0|1.0")
    )
    DispatchReplay.isSameButRounded(lines("a"), lines("b")) shouldBe true
    DispatchReplay.isSameButRounded(lines("a"), lines("c")) shouldBe false
    DispatchReplay.isSameButRounded(lines("a"), lines("d")) shouldBe false
    DispatchReplay.isSameButRounded(Seq("0.0612"), Seq("0.0648")) shouldBe false
    DispatchReplay.isSameButRounded(Seq("0.001235"), Seq("0.00123461")) shouldBe true
    DispatchReplay.isSameButRounded(Seq("1.0"), Seq("1.04")) shouldBe false
    DispatchReplay.isSameButRounded(
      Seq("A|25.5", "B|38.27"),
      Seq("A|25.5022", "B|38.2688")
    ) shouldBe true
    DispatchReplay.isSameButRounded(Seq("25.5|0.05"), Seq("25.4994|0.0500022")) shouldBe true
    DispatchReplay.isSameButRounded(Seq("3"), Seq("4")) shouldBe false
    DispatchReplay.isSameButRounded(Seq("99998"), Seq("99999")) shouldBe false
    val runs = Seq("a", "b", "c", "d").flatMap(h => measured("q", s"on-${h}", 1, rows = h))
    DispatchReplay.mergeRounded(runs, lines).map(r => r.engine -> r.rows.get).distinct shouldBe
      Seq("on-a" -> "a", "on-b" -> "a", "on-c" -> "c", "on-d" -> "d")
  }

end DispatchReplayTest
