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

/**
  * One count of an epoch and journey in the reference (`L0`, the hand-written journeys) and the
  * baseline (`B`, the tick over definitions): `entries`, `action:<action>`, or `outcome:<outcome>`
  * (`goal`, `exit`, or an end step)
  */
case class CdpJourneyFinding(epoch: Int, journey: String, metric: String, reference: Long, b: Long):
  def differs: Boolean = reference != b

/** Reads strategy `B`'s journey tick and compares it with the reference's journeys */
object CdpJourneyTick:
  private def str(v: Any): String = String.valueOf(v)

  private def time(v: Any): String =
    val s = str(v)
    if s == "-1" || s == "null" then
      ""
    else
      s

  /**
    * Each customer's position in each journey, as (journey, customer, entered, open step, entered
    * the step, first milestone, outcome, left), times as epoch seconds or empty when unset
    */
  def positions(a: CdpBenchArm): Seq[Seq[String]] =
    val rows = a.rows(
      "from cdp.main.journey_tick_state\nselect journey, customer_id, node, entered_sec, left_sec, outcome"
    )
    rows
      .groupBy(r => (str(r(0)), str(r(1))))
      .toSeq
      .sortBy(_._1)
      .map { case ((journey, customer), rs) =>
        def node(r: Seq[Any]): String = str(r(2))
        val j                         = rs.find(node(_) == "journey")
        val step      = rs.find(r => node(r).startsWith("step:") && str(r(4)) == "-1")
        val milestone =
          rs.filter(node(_).startsWith("milestone:")).map(_(3).toString.toLong).minOption
        Seq(
          journey,
          customer,
          j.map(r => time(r(3))).getOrElse(""),
          step.map(node(_).stripPrefix("step:")).getOrElse(""),
          step.map(r => time(r(3))).getOrElse(""),
          milestone.map(_.toString).getOrElse(""),
          j.map(r => str(r(5))).getOrElse(""),
          j.map(r => time(r(4))).getOrElse("")
        )
      }

  end positions

  /** The recorded actions, as (epoch, journey, customer, step, action) */
  def actions(a: CdpBenchArm): Seq[Seq[String]] = a
    .rows("""from cdp.main.journey_tick_actions
        |select epoch, journey, customer_id, step, action
        |order by epoch, journey, customer_id, step""".stripMargin)
    .map(_.map(str))

  /** The history rows, as (epoch, journey, customer, kind, node, entered, left, outcome) */
  def history(a: CdpBenchArm): Seq[Seq[String]] = a
    .rows("""from cdp.main.journey_tick_history
        |select epoch, journey, customer_id, kind, node, entered_sec, left_sec, outcome
        |order by epoch, journey, customer_id, node""".stripMargin)
    .map(_.map(str))

  private def counts(a: CdpBenchArm, query: String): Map[(String, String), Long] =
    a.rows(query).map(r => (str(r(0)), str(r(1))) -> r(2).toString.toLong).toMap

  // The reference's counts of epoch `e`, from the hand-written journeys' tables. A recovery
  // purchase is the journey's goal and an opt-out its exit
  private def referenceCounts(a: CdpBenchArm, e: CdpEpoch): Map[(String, String), Long] = counts(
    a,
    s"""from cdp.main.journey_state
       |where entered_sec = ${e.cutoff}
       |select 'reminder' as journey, 'entries' as metric
       |concat {
       |  from cdp.main.journey_state
       |  where exited_sec = ${e.cutoff}
       |  select 'reminder' as journey, 'outcome:' + state as metric
       |}
       |concat {
       |  from cdp.main.intents
       |  where epoch = ${e.epoch}
       |  select 'reminder' as journey, 'action:' + action as metric
       |}
       |concat {
       |  from cdp.main.recovery_state
       |  where entered_sec = ${e.cutoff}
       |  select 'recovery' as journey, 'entries' as metric
       |}
       |concat {
       |  from cdp.main.recovery_state
       |  where exited_sec = ${e.cutoff}
       |  select if state = 'purchased' then 'goal'
       |    else if state = 'opted_out' then 'exit' else state as outcome
       |  select 'recovery' as journey, 'outcome:' + outcome as metric
       |}
       |concat {
       |  from cdp.main.recovery_intents
       |  where epoch = ${e.epoch}
       |  select 'recovery' as journey, 'action:' + action as metric
       |}
       |group by journey, metric
       |agg _.count as n""".stripMargin
  )

  // B's counts of epoch `e`, from the tick's tables
  private def tickCounts(a: CdpBenchArm, e: CdpEpoch): Map[(String, String), Long] = counts(
    a,
    s"""from cdp.main.journey_tick_state
       |where node = 'journey' and entered_sec = ${e.cutoff}
       |select journey, 'entries' as metric
       |concat {
       |  from cdp.main.journey_tick_state
       |  where node = 'journey' and left_sec = ${e.cutoff}
       |  select journey, 'outcome:' + outcome as metric
       |}
       |concat {
       |  from cdp.main.journey_tick_actions
       |  where epoch = ${e.epoch}
       |  select journey, 'action:' + action as metric
       |}
       |group by journey, metric
       |agg _.count as n""".stripMargin
  )

  /**
    * The counts of epoch `e` in the reference and in `B`, every metric either has, with entries of
    * every journey (0 when none)
    */
  def findings(ref: CdpBenchArm, b: CdpBenchArm, e: CdpEpoch): Seq[CdpJourneyFinding] =
    val r       = referenceCounts(ref, e)
    val t       = tickCounts(b, e)
    val entries = b.run.journeys.map(j => (j.journey, "entries"))
    (r.keySet ++ t.keySet ++ entries)
      .toSeq
      .sorted
      .map((j, m) =>
        CdpJourneyFinding(e.epoch, j, m, r.getOrElse((j, m), 0L), t.getOrElse((j, m), 0L))
      )

  /** Write findings as `journey_findings.tsv` in the run's folder */
  def writeFindings(runId: String, findings: Seq[CdpJourneyFinding]): Path =
    val p = Paths.get("target", "cdp-bench", runId, "journey_findings.tsv")
    Files.createDirectories(p.getParent)
    Files.writeString(
      p,
      findings
        .map(f => s"${f.epoch}\t${f.journey}\t${f.metric}\t${f.reference}\t${f.b}\t${f.differs}")
        .mkString("epoch\tjourney\tmetric\treference\tb\tdiffers\n", "\n", "\n")
    )
    p

  /**
    * Write the incremental tick's cost beside `B`'s as `journey_tick_cost.tsv` in the run's folder:
    * per epoch, each arm's journey step time in milliseconds (compile and execute), and the scoped
    * tick's reach as [[CdpBenchTest.tickScope]] gives it
    */
  def writeCost(
      runId: String,
      b: CdpBenchArm,
      incremental: CdpBenchArm,
      scopes: Seq[(Long, Long, Long)]
  ): Path =
    def ms(a: CdpBenchArm): Seq[Double] =
      a.metrics.filter(_.step == "journey").map(m => m.compileMs + m.executeMs).toSeq
    val p = Paths.get("target", "cdp-bench", runId, "journey_tick_cost.tsv")
    Files.createDirectories(p.getParent)
    Files.writeString(
      p,
      ms(b)
        .zip(ms(incremental))
        .zip(scopes)
        .zipWithIndex
        .map { case (((x, y), (scope, state, in)), i) =>
          f"${i + 1}\t${x}%.1f\t${y}%.1f\t${scope}\t${state}\t${in}"
        }
        .mkString(
          s"epoch\t${b.arm}_ms\t${incremental.arm}_ms\tscope\tstate_customers\tstate_in_scope\n",
          "\n",
          "\n"
        )
    )
    p

end CdpJourneyTick
