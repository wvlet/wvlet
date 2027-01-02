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
package wvlet.lang.engine.generated

import wvlet.lang.engine.plan.Optimization
import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.nio.file.Path
import scala.collection.mutable

/**
  * Runs generated queries with every optimizer rule on and with the rules that fired turned off
  * ([[RuleAblation]]). PRs run the first seeds; `WVLET_DIFF_FULL=1` runs every fixed seed,
  * `WVLET_DIFF_CASES=<n>` fresh ones, and `WVLET_DIFF_SEED=<n>` replays one
  */
class RuleAblationTest extends UniTest:
  wvlet.uni.log.Logger("wvlet.lang.compiler").setLogLevel(wvlet.uni.log.LogLevel.ERROR)

  private val runner          = DifferentialRunner()
  override def afterAll: Unit = runner.close()

  private val full   = sys.env.get("WVLET_DIFF_FULL").contains("1")
  private val replay = sys.env.get("WVLET_DIFF_SEED").map(_.toLong)
  private val cases  = sys.env.get("WVLET_DIFF_CASES").map(_.toInt)
  private val seeds  =
    (replay, cases) match
      case (Some(s), _) =>
        Seq(s)
      case (None, Some(n)) =>
        val base = System.nanoTime()
        (0 until n).map(base + _)
      case _ if full =>
        (0 until QueryGenerator.BaseSeeds).map(_.toLong) ++ QueryGenerator.correlatedSeeds(200) ++
          QueryGenerator.sharingSeeds(2000)
      case _ =>
        (0 until 300).map(_.toLong) ++ QueryGenerator.sharingSeeds(40) ++
          QueryGenerator.correlatedSeeds(20)

  private val routes = Seq(Route.Sql, Route.Flow)

  /** The rules that fire on the fixed seeds, each on at least one query that holds */
  private val checkedRules = Set(
    "aggregate_input_rows",
    "collapse_window_frames",
    "commute_filtered_left_joins",
    "commute_left_joins",
    "factor_or",
    "footer_min_max",
    "group_key_semi_joins",
    "implied_join_equalities",
    "join_key_filters",
    "or_implied_filters",
    "outer_to_inner",
    "prune_columns",
    "push_down_filters",
    "push_scan_filters",
    "reduce_semi_joins",
    "reduce_window_keys",
    "reorder_joins",
    "self_join_aggregate"
  )

  test("read which rules need others") {
    (RuleAblation.needs.size >= 5) shouldBe true
    RuleAblation
      .needs
      .foreach { (r, ns) =>
        (r +: ns.toSeq).foreach(n => Optimization.fromName(n).nonEmpty shouldBe true)
      }
    // Turning off a rule turns off the rules that need it
    RuleAblation.closure(Set("runtime_join_filters")) shouldContain "row_join_filters"
    RuleAblation.closure(Set("parallel_outer_tail")) shouldContain "smaller_outer_builds"
    RuleAblation.closure(Set("reorder_joins")) shouldContain "commute_left_joins"
  }

  test("hold for seed 2087, sorted by a double key that is 4.9E-324 next to 0.0") {
    val q = QueryGenerator.fromSeed(2087)
    for route <- routes do
      RuleAblation.check(runner, q, route, Storage.Parquet) match
        case AblationOutcome.Holds(_) =>
        case o                        =>
          fail(s"${route.label}: ${o}")
  }

  test("return the same rows with the fired rules turned off") {
    val counts   = mutable.TreeMap.empty[(String, String), Int]
    val rules    = mutable.TreeMap.empty[String, Int]
    val failures = mutable.ArrayBuffer.empty[String]
    val start    = System.nanoTime()
    for
      seed  <- seeds
      route <- routes
    do
      val q = QueryGenerator.fromSeed(seed)
      val o = RuleAblation.check(runner, q, route, Storage.Parquet)
      counts((route.label, o.label)) = counts.getOrElse((route.label, o.label), 0) + 1
      o match
        case AblationOutcome.Holds(fired) =>
          fired.foreach(r => rules(r) = rules.getOrElse(r, 0) + 1)
        case _ =>
      if o.isFailure then
        failures +=
          s"seed ${seed}, ${route.label}: ${o}\n  ${runner
              .text(q, route, Storage.Parquet)
              .getOrElse(q.toString)}"
    val millis = (System.nanoTime() - start) / 1000000
    val text   =
      s"${seeds.size} seeds from ${seeds.headOption.getOrElse("-")} in ${millis} ms\n" +
        counts
          .map { case ((r, o), n) =>
            s"  ${r}: ${n} ${o}"
          }
          .mkString("\n") + "\nrules checked (queries that hold):\n" +
        rules.map((r, n) => s"  ${r}: ${n}").mkString("\n") + "\n" + failures.mkString("\n")
    val path = Path.of("target/generated-queries/ablation.txt")
    Files.createDirectories(path.getParent)
    Files.writeString(path, text)
    info(text.linesIterator.take(40).mkString("\n"))
    if failures.nonEmpty then
      fail(text)
    // The rules must be checked, not only skipped
    if replay.isEmpty && cases.isEmpty then
      routes.foreach { r =>
        val held = counts.getOrElse((r.label, "holds"), 0)
        (r.label, held * 2 >= seeds.size) shouldBe (r.label, true)
      }
      if full then
        checkedRules.diff(rules.keySet) shouldBe Set.empty
  }

  test("notice other rows without the rules") {
    val found = (0 until 100).exists { seed =>
      RuleAblation.check(
        runner,
        QueryGenerator.fromSeed(seed),
        Route.Sql,
        Storage.Parquet,
        reference = SeededFaults.dropWhere
      ) match
        case _: AblationOutcome.Differs =>
          true
        case _ =>
          false
    }
    found shouldBe true
  }

end RuleAblationTest
