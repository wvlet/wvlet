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
package wvlet.lang.cli

import wvlet.lang.api.v1.flow.StageState
import wvlet.lang.engine.vector.ValueOps
import wvlet.lang.runner.FlowRunRecord
import wvlet.lang.runner.StageRunRecord

/** The text of `wvlet flow session list` and `wvlet flow session show` */
private[cli] object FlowRunReport:

  /** One line per run */
  def list(runs: List[FlowRunRecord], now: Long): String =
    runs
      .map { r =>
        val elapsed = r.finishedAtMillis.fold("-")(f => s"${f - r.startedAtMillis}ms")
        f"${r.runId}%-28s ${r.flowName}%-24s ${stateText(r, now)}%-10s started: ${timeText(
            r.startedAtMillis
          )} (${elapsed})\n"
      }
      .mkString

  /** A run and its stages */
  def show(r: FlowRunRecord, now: Long): String =
    val header =
      List(
        s"run:      ${r.runId}",
        s"flow:     ${r.flowCallForm}",
        s"state:    ${stateText(r, now)}"
      ) ++ r.runTimeMillis.map(t => s"run_time: ${timeText(t)}") ++
        List(s"started:  ${timeText(r.startedAtMillis)}") ++
        r.finishedAtMillis.map(f => s"finished: ${timeText(f)}")
    val stages = r
      .stages
      .map { s =>
        val error = s.error.fold("")(e => s" - ${e}")
        // A polling `wait until` sensor is shown distinctly from running query work
        val waiting =
          s.waitingSinceMillis
            .fold("") { since =>
              val lastPoll =
                s.lastPollAtMillis.fold("")(p => s", last poll ${ageText(now - p)} ago")
              s" [waiting for ${ageText(now - since)}${lastPoll}]"
            }
        f"  stage ${s.name}%-24s ${s.state}%-14s attempts: ${s.attempts}${metrics(
            r,
            s,
            now
          )}${waiting}${error}"
      }
    (header ++ stages).map(_ + "\n").mkString

  /** As `java.time.Instant` prints it: `2026-01-02T03:04:05.678Z` */
  private[cli] def timeText(millis: Long): String =
    val seconds = Math.floorDiv(millis, 1000L)
    val ms      = Math.floorMod(millis, 1000L).toInt
    val text    = ValueOps.formatTimestamp(seconds * ValueOps.MicrosPerSecond).replace(' ', 'T')
    if ms == 0 then
      s"${text}Z"
    else
      f"${text}.${ms}%03dZ"

  private def ageText(millis: Long): String =
    val seconds = (millis / 1000).max(0L)
    if seconds < 60 then
      s"${seconds}s"
    else if seconds < 3600 then
      s"${seconds / 60}m${seconds % 60}s"
    else
      s"${seconds / 3600}h${(seconds % 3600) / 60}m"

  // A stage's run time, down to milliseconds since many stages take less than a second
  private def stageTimeText(millis: Long): String =
    val ms = millis.max(0L)
    if ms < 1000 then
      s"${ms}ms"
    else if ms < 60000 then
      // Truncated to one decimal, so 59.99s doesn't print as 60.0s
      s"${ms / 1000}.${ms % 1000 / 100}s"
    else if ms < 3600000 then
      f"${ms / 60000}m${ms % 60000 / 1000}%02ds"
    else
      f"${ms / 3600000}h${ms % 3600000 / 60000}%02dm"

  private def stateText(r: FlowRunRecord, now: Long): String =
    if r.isStaleAt(now) then
      s"${r.state} (stale)"
    else
      r.state

  // The recorded time and rows of a stage. A missing value prints nothing, as it is unknown
  private def metrics(r: FlowRunRecord, s: StageRunRecord, now: Long): String =
    val time = s
      .startedAtMillis
      .flatMap { start =>
        s.finishedAtMillis match
          case Some(finish) =>
            Some(s"  duration: ${stageTimeText(finish - start)}")
          case None =>
            // An unfinished stage of a finished or crashed run has no known end
            val isActive =
              r.effectiveStateAt(now) == FlowRunRecord.STATE_RUNNING &&
                StageState.fromString(s.state).exists(!_.isTerminal)
            Option.when(isActive)(s"  elapsed: ${stageTimeText(now - start)}")
      }
    val rows = s.rows.map(n => s"  rows: ${countText(n)}")
    time.getOrElse("") + rows.getOrElse("")

  private def countText(n: Long): String = n.toString.reverse.grouped(3).mkString(",").reverse

end FlowRunReport
