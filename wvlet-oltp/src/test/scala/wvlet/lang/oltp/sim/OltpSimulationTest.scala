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
  * Runs the OLTP simulation over a fixed set of seeds, or over the seeds in `OLTP_SIM_SEEDS` (a
  * seed, a list `1,5,9`, or a range `100-200`) to replay a failure.
  */
class OltpSimulationTest extends UniTest:
  private val seeds: Seq[Long] = sys
    .env
    .get(OltpSim.seedsEnv)
    .map(parseSeeds)
    .getOrElse(((0L until 40L) ++ OltpSimulationTest.regressions).distinct)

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
    val failures = seeds.map(OltpSim.run(_)).filterNot(_.ok)
    failures.foreach(r => warn(r.report))
    if failures.nonEmpty then
      fail(
        s"${failures.size} of ${seeds.size} seeds failed; first: ${failures
            .head
            .report
            .linesIterator
            .take(3)
            .mkString(" / ")}"
      )
  }

  test("should replay the same history from the same seed") {
    seeds
      .take(5)
      .foreach { s =>
        val a = OltpSim.run(s)
        val b = OltpSim.run(s)
        (a.digest, a.events) shouldBe (b.digest, b.events)
      }
  }

  test("should differ between seeds") {
    OltpSim.run(1).digest shouldNotBe OltpSim.run(2).digest
  }

end OltpSimulationTest

object OltpSimulationTest:
  /**
    * Seeds that found bugs, kept in every run: 1 (a log node lost its unsynced first log folder)
    * and 78 (overlapping archive segments). The truncate that mixed two epochs' logs has a unit
    * test in `ReplicatedCommitLogTest`: its seed stopped reproducing it once the simulator's
    * schedule changed.
    */
  val regressions: Seq[Long] = Seq(1L, 78L)
