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
package wvlet.lang.oltp.sim

import wvlet.uni.test.UniTest

/**
  * Runs the OLTP simulation over a fixed set of seeds of each workload and the seeds of past bugs,
  * or over the seeds in `OLTP_SIM_SEEDS` (a seed, a list `1,5,9`, or a range `100-200`) of the
  * workload in `OLTP_SIM_WORKLOAD` (`txns` by default) to replay a failure.
  */
class OltpSimulationTest extends UniTest:
  import OltpSimulationTest.*

  private val givenSeeds: Option[String] = sys.env.get(OltpSim.seedsEnv)

  private val runs: Seq[(SimWorkload, Long)] =
    givenSeeds match
      case Some(s) =>
        val w = sys.env.get(OltpSim.workloadEnv).map(SimWorkload.parse).getOrElse(SimWorkload.Txns)
        parseSeeds(s).map(w -> _)
      case None =>
        (
          (0L until 20L).map(SimWorkload.Records -> _) ++
            (0L until 30L).map(SimWorkload.Txns -> _) ++ regressions
        ).distinct

  private def parseSeeds(s: String): Seq[Long] = s
    .split(",")
    .toSeq
    .map(_.trim)
    .filter(_.nonEmpty)
    .flatMap { part =>
      part.split("-") match
        case Array(a, b) =>
          a.toLong to b.toLong
        case _ =>
          Seq(part.toLong)
    }

  test("should keep every invariant on each seed") {
    runs.nonEmpty shouldBe true
    val results  = runs.map((w, s) => OltpSim.run(s, w))
    val failures = results.filterNot(_.ok)
    failures.foreach(r => warn(r.report))
    if failures.nonEmpty then
      fail(
        s"${failures.size} of ${runs.size} runs failed; first: ${failures
            .head
            .report
            .linesIterator
            .take(3)
            .mkString(" / ")}"
      )
    // A single seed may draw no crashes or conflicts, so only the fixed seeds have floors
    if givenSeeds.isEmpty then
      results
        .groupBy(_.workload)
        .foreach { (w, rs) =>
          val sum = rs.map(_.counts).reduce(_ + _)
          info(s"${rs.size} runs of ${w.label}: ${sum}")
          (w, sum.epochs > 2 * rs.size) shouldBe (w, true)
          (w, sum.ackedLength > 500) shouldBe (w, true)
          (w, sum.crashes > 10) shouldBe (w, true)
          if w == SimWorkload.Txns then
            (sum.committed > 500) shouldBe true
            (sum.rejected > 50) shouldBe true
        }
  }

  test("should replay the same history from the same seed") {
    runs
      .take(3)
      .appendedAll(runs.filter(_._1 == SimWorkload.Txns).take(3))
      .foreach { (w, s) =>
        val a = OltpSim.run(s, w)
        val b = OltpSim.run(s, w)
        (a.digest, a.events) shouldBe (b.digest, b.events)
      }
  }

  test("should differ between seeds") {
    OltpSim.run(1).digest shouldNotBe OltpSim.run(2).digest
  }

end OltpSimulationTest

object OltpSimulationTest:
  /**
    * Seeds that found bugs, kept in every run: txns 1 (a log node lost its unsynced first log
    * folder), records 78 and txns 1245 (overlapping archive segments). The truncate that mixed two
    * epochs' logs has a unit test in `ReplicatedCommitLogTest`: its seed stopped reproducing it
    * once the simulator's schedule changed.
    */
  val regressions: Seq[(SimWorkload, Long)] = Seq(
    SimWorkload.Txns    -> 1L,
    SimWorkload.Records -> 78L,
    SimWorkload.Txns    -> 1245L
  )
