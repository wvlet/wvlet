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

import wvlet.uni.test.UniTest
import wvlet.uni.test.fuzz.Reduce

import java.nio.file.Files
import java.nio.file.Path
import scala.collection.mutable

/**
  * Checks generated queries with TLP and NoREC ([[MetamorphicOracle]]) on each route: the engine's
  * SQL and flow, and the SQL generated from the flow on DuckDB. PRs run the first seeds;
  * `WVLET_DIFF_FULL=1` runs every fixed seed, `WVLET_DIFF_CASES=<n>` fresh ones, and
  * `WVLET_DIFF_SEED=<n>` replays one
  */
class MetamorphicOracleTest extends UniTest:
  wvlet.uni.log.Logger("wvlet.lang.compiler").setLogLevel(wvlet.uni.log.LogLevel.ERROR)

  private val QuickSeeds      = 300
  private val QuickCorrelated = 20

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
        (0 until QueryGenerator.BaseSeeds).map(_.toLong) ++ QueryGenerator.sharingSeeds(2000) ++
          QueryGenerator.correlatedSeeds(200) ++ QueryGenerator.aggregatedSeeds(200)
      case _ =>
        (0 until QuickSeeds).map(_.toLong) ++ QueryGenerator.sharingSeeds(40) ++
          QueryGenerator.correlatedSeeds(QuickCorrelated) ++
          QueryGenerator.aggregatedSeeds(QuickCorrelated)

  private val routes = Seq(Route.Sql, Route.Flow, Route.GenSql)

  test("hold TLP and NoREC on generated queries") {
    val counts   = mutable.TreeMap.empty[(String, String), Int]
    val reasons  = mutable.TreeMap.empty[(String, String), Int]
    val failures = mutable.ArrayBuffer.empty[String]
    val start    = System.nanoTime()
    for
      (seed, q) <- seeds.iterator.map(s => s -> QueryGenerator.fromSeed(s))
      oracle    <- MetamorphicOracle.values
      route     <- routes
    do
      val o   = MetamorphicOracle.check(runner, oracle, q, route, Storage.Parquet)
      val via = s"${oracle.label} ${route.label}"
      counts((via, o.label)) = counts.getOrElse((via, o.label), 0) + 1
      o match
        case MetamorphicOutcome.NotApplicable(r) =>
          reasons((via, r)) = reasons.getOrElse((via, r), 0) + 1
        case MetamorphicOutcome.PartFails(m) =>
          val r = m.take(60)
          reasons((via, r)) = reasons.getOrElse((via, r), 0) + 1
        case _ =>
      if o.isFailure && failures.size < 20 then
        val small = reduce(oracle, q, route, o.signature)
        failures +=
          s"seed ${seed}, ${via}: ${o}\n  reduced: ${runner
              .text(small, route, Storage.Parquet)
              .getOrElse(small.toString)}"
    val millis = (System.nanoTime() - start) / 1000000
    val text   =
      s"${seeds.size} seeds from ${seeds.headOption.getOrElse("-")} in ${millis} ms\n" +
        counts
          .map { case ((v, o), n) =>
            s"  ${v}: ${n} ${o}"
          }
          .mkString("\n") + "\nnot applicable or failing parts, by reason:\n" +
        reasons
          .map { case ((v, r), n) =>
            s"  ${v}: ${n} ${r}"
          }
          .mkString("\n") + "\n" + failures.mkString("\n")
    val path = Path.of("target/generated-queries/metamorphic.txt")
    Files.createDirectories(path.getParent)
    Files.writeString(path, text)
    info(text.linesIterator.take(30).mkString("\n"))
    if failures.nonEmpty then
      fail(text)
    // Each oracle must judge queries on each route, not only skip them
    for
      oracle <- MetamorphicOracle.values
      route  <- routes
    do
      val held = counts.getOrElse((s"${oracle.label} ${route.label}", "holds"), 0)
      if replay.isEmpty && cases.isEmpty then
        (held >= seeds.size / 10) shouldBe true
  }

  test("notice a dropped filter") {
    val faulty = DifferentialRunner(fault = SeededFaults.dropWhere)
    try MetamorphicOracle
        .values
        .foreach { oracle =>
          val found = (0 until 100).exists { seed =>
            MetamorphicOracle
              .check(faulty, oracle, QueryGenerator.fromSeed(seed), Route.Sql, Storage.Parquet)
              .isInstanceOf[MetamorphicOutcome.Violated]
          }
          found shouldBe true
        }
    finally faulty.close()
  }

  /** The smallest query that breaks the oracle the same way */
  private def reduce(oracle: MetamorphicOracle, q: Query, route: Route, signature: String): Query =
    def fails(x: Query): Boolean =
      x.isValid &&
        MetamorphicOracle.check(runner, oracle, x, route, Storage.Parquet).signature == signature
    Reduce.shrink(q, fails, 500)(using QueryShrink.query)

end MetamorphicOracleTest
