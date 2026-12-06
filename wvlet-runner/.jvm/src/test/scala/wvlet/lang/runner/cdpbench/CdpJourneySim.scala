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

import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.Paths
import scala.collection.mutable.ListBuffer

/**
  * One count of a journey tick at a cadence (1 is the live tick of `B`): `entries`,
  * `in_step:<step>`, `outcome:<o>`, `action:<a>`, `wait_released`, or `wait_lag_sec`, as
  * `cdp_journey_tick_report` counts them
  */
case class CdpJourneySimRow(cadence: Int, epoch: Int, journey: String, metric: String, n: Long)

/**
  * The journey simulation: strategy `B`'s definitions ticked every k-th epoch on L-Store branches
  * of `B`'s database, so `main` never sees a simulated tick. After `B`'s journey of an epoch, each
  * due cadence creates a branch from `main`, replaces the tick tables with its own state from its
  * previous branch (empty at its first tick), drops the customers erased in the epochs it skipped,
  * runs the tick and its integrity checks, reads the report, and drops the previous branch
  */
class CdpJourneySim(b: CdpBenchArm, cadences: Seq[Int]):
  require(cadences.forall(_ > 0), s"cadences must be positive: ${cadences}")
  require(cadences.distinct.size == cadences.size, s"cadences must be distinct: ${cadences}")

  /** Every simulated tick's report, in order */
  val rows: ListBuffer[CdpJourneySimRow] = ListBuffer.empty

  // Each cadence's latest branch and the cutoff it ticked at
  private val last = collection.mutable.Map.empty[Int, (String, Long)]

  private val tables = Seq("journey_tick_state", "journey_tick_history", "journey_tick_actions")

  /** Simulate the ticks due at epoch `e`, after `B`'s journey of `e` committed */
  def tick(e: CdpEpoch): Unit = cadences.filter(e.epoch % _ == 0).foreach(simulate(e, _))

  private def simulate(e: CdpEpoch, k: Int): Unit =
    val branch = s"sim_${k}_${e.epoch}"
    val prev   = last.get(k)
    // A table's rows at the cadence's previous tick, without the customers erased since
    def restore(t: String): String =
      prev match
        case Some((p, since)) =>
          s"""from cdp.main.${t} at branch ${p}
           |where customer_id not in (
           |  from cdp.main.erasures where erased_sec > ${since} select customer_id
           |)
           |save to cdp.main.${t}""".stripMargin
        case None =>
          s"from cdp.main.${t}\nlimit 0\nsave to cdp.main.${t}"
    val tick = CdpBenchArm.flowSucceeds(
      s"cdp_journey_tick(epoch = ${e.epoch}, cutoff = ${e.cutoff}, scoped = false)"
    )
    // Branch statements act on the session's current database
    b.execute(s"use cdp\ncreate branch ${branch}\nuse branch ${branch}")
    try
      b.step(e.epoch, s"simulate-${k}")(s"""${tables.map(restore).mkString("\n")}
             |transaction {
             |  ${tick.replace("\n", "\n  ")}
             |
             |  ${CdpBenchArm.tickIntegrityChecks.replace("\n", "\n  ")}
             |}""".stripMargin)
      rows ++= CdpJourneySim.report(b, e, k)
      prev.foreach((p, _) => b.execute(s"drop branch ${p}"))
      last(k) = (branch, e.cutoff)
    finally
      // A failed tick keeps its branch for inspection; the session leaves it either way
      b.execute("use branch main\nuse database wvlet")

  end simulate

  /** Drop the cadences' latest branches */
  def close(): Unit =
    last.values.foreach((p, _) => b.execute(s"use cdp\ndrop branch ${p}\nuse database wvlet"))
    last.clear()

end CdpJourneySim

object CdpJourneySim:
  /** The report of the tick of epoch `e` on the arm's current branch, as cadence `k` */
  def report(b: CdpBenchArm, e: CdpEpoch, k: Int = 1): Seq[CdpJourneySimRow] = b
    .rows(s"from cdp_journey_tick_report(${e.epoch}, ${e.cutoff})")
    .map(r =>
      CdpJourneySimRow(k, e.epoch, String.valueOf(r(0)), String.valueOf(r(1)), r(2).toString.toLong)
    )

  /**
    * Totals per cadence, journey, and metric over the ticks, without the `in_step` levels, which
    * count customers at a tick rather than what it did
    */
  def totals(rows: Seq[CdpJourneySimRow]): Seq[(Int, String, String, Long)] =
    rows
      .filterNot(_.metric.startsWith("in_step:"))
      .groupMapReduce(r => (r.cadence, r.journey, r.metric))(_.n)(_ + _)
      .toSeq
      .map { case ((k, j, m), n) =>
        (k, j, m, n)
      }
      .sorted

  /**
    * Write the ticks as `journey_simulation.tsv` and the totals as `journey_cadences.tsv` in the
    * run's folder; returns the two paths
    */
  def write(runId: String, rows: Seq[CdpJourneySimRow]): (Path, Path) =
    val dir = Paths.get("target", "cdp-bench", runId)
    Files.createDirectories(dir)
    val ticks = dir.resolve("journey_simulation.tsv")
    Files.writeString(
      ticks,
      rows
        .sortBy(r => (r.cadence, r.epoch, r.journey, r.metric))
        .map(r => s"${r.cadence}\t${r.epoch}\t${r.journey}\t${r.metric}\t${r.n}")
        .mkString("cadence\tepoch\tjourney\tmetric\tn\n", "\n", "\n")
    )
    val sums = dir.resolve("journey_cadences.tsv")
    Files.writeString(
      sums,
      totals(rows)
        .map((k, j, m, n) => s"${k}\t${j}\t${m}\t${n}")
        .mkString("cadence\tjourney\tmetric\ttotal\n", "\n", "\n")
    )
    (ticks, sums)

end CdpJourneySim
