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
package wvlet.lang.runner

import wvlet.lang.connector.Connector
import wvlet.uni.log.LogSupport
import wvlet.uni.util.ULID

import scala.util.control.NonFatal

/**
  * Retention sweep over recorded flow runs, used by the scheduler daemon (and `--once` runs) to
  * keep the run store and the run-scoped `__wv_flow_*` tables from growing without bound.
  *
  * A sweep performs two steps:
  *
  *   1. *Finalize* stale running records: a record still in the `running` state whose liveness
  *      lease has expired belongs to a dead process and is marked as failed, so it becomes subject
  *      to retention like any other terminal run.
  *   1. *Delete* terminal records beyond the retention policy — a per-flow `keep_runs: N` cap (the
  *      N most recent terminal runs are kept) and/or an age TTL — dropping their run-scoped tables.
  *      The most recent terminal run of each flow is always kept, and so is the most recent one
  *      that wasn't skipped, because cross-flow dependencies read them through `latestRunOf` (`if
  *      X.failed`) and `latestExecutedRunOf` (`depends on X`).
  *
  * Only runs of work folders are swept; runs of deployed projects are left to the server.
  */
object FlowRunRetention extends LogSupport:

  /** The outcome of a retention sweep */
  case class SweepSummary(finalizedStale: Int, deletedRuns: Int)

  /**
    * Run one retention sweep.
    *
    * @param keepRunsOf
    *   Per-flow `keep_runs:` cap (None keeps an unlimited number of runs)
    * @param ttlMillis
    *   Age limit of terminal records, measured against their finish time (falling back to the start
    *   time)
    */
  def sweep(
      store: FlowRunStore,
      connector: Connector,
      keepRunsOf: String => Option[Int] = _ => None,
      ttlMillis: Option[Long] = None,
      nowMillis: Long = System.currentTimeMillis()
  ): SweepSummary =
    val all = store.list().filter(_.project.isEmpty)

    val finalized =
      all
        .filter(_.isStaleAt(nowMillis))
        .flatMap(r => finalizeStale(store, r, nowMillis).map(r.runId -> _))
        .toMap

    val terminal = all.map(r => finalized.getOrElse(r.runId, r)).filter(_.isTerminal)
    var deleted  = 0
    terminal
      .groupBy(_.flowName)
      .foreach { (flowName, runs) =>
        val newestFirst    = runs.sortBy(_.startedAtMillis)(using Ordering[Long].reverse)
        val keep           = keepRunsOf(flowName)
        val latestExecuted = newestFirst.find(_.state != FlowRunRecord.STATE_SKIPPED).map(_.runId)
        // Rank 1 (the latest terminal run) is never deleted
        newestFirst
          .zipWithIndex
          .drop(1)
          .foreach { (r, idx) =>
            val rank    = idx + 1
            val overCap = keep.exists(rank > _)
            val expired = ttlMillis.exists(ttl =>
              r.finishedAtMillis.getOrElse(r.startedAtMillis) < nowMillis - ttl
            )
            if (overCap || expired) && !latestExecuted.contains(r.runId) then
              if remove(store, connector, r) then
                deleted += 1
          }
      }

    if finalized.nonEmpty || deleted > 0 then
      info(
        s"Retention sweep: finalized ${finalized.size} stale run(s), deleted ${deleted} old run(s)"
      )
    SweepSummary(finalized.size, deleted)

  end sweep

  /**
    * Deletes every terminal run of work folders and drops its tables; with `includeStale`, also the
    * running ones whose lease expired. Returns the number of deleted runs
    */
  def clean(
      store: FlowRunStore,
      connector: Connector,
      includeStale: Boolean,
      nowMillis: Long = System.currentTimeMillis()
  ): Int =
    val runs = store
      .list()
      .filter(_.project.isEmpty)
      .flatMap { r =>
        if r.isTerminal then
          Some(r)
        else if includeStale && r.isStaleAt(nowMillis) then
          finalizeStale(store, r, nowMillis)
        else
          None
      }
    runs.count(remove(store, connector, _))

  /**
    * Drops the tables of a finished run, then its record. Takes the run first, as a skipped one,
    * which can't be resumed: a run that somebody resumed since it was read is left alone, and the
    * record stays for the next sweep when a table can't be dropped
    */
  private def remove(store: FlowRunStore, connector: Connector, r: FlowRunRecord): Boolean =
    val taken = r.copy(
      state = FlowRunRecord.STATE_SKIPPED,
      leaseExpiresAtMillis = None,
      owner = Some(ULID.newULIDString)
    )
    try
      if store.start(taken, seen = Some(r)) then
        FlowExecutor.dropRunTables(connector, r.runId, r.stages.map(_.name))
        store.delete(r.runId)
        true
      else
        info(s"Run ${r.runId} of flow ${r.flowName} stays: it changed since it was read")
        false
    catch
      case NonFatal(e) =>
        warn(s"Failed to remove run ${r.runId} of flow ${r.flowName}: ${e.getMessage}")
        false

  /**
    * Ends the stale run `r` as failed by taking it from its process, which may only be paused. None
    * when the run changed since it was read, such as when its process woke up
    */
  private def finalizeStale(
      store: FlowRunStore,
      r: FlowRunRecord,
      nowMillis: Long
  ): Option[FlowRunRecord] =
    val failed = r.copy(
      state = FlowRunRecord.STATE_FAILED,
      finishedAtMillis = Some(nowMillis),
      leaseExpiresAtMillis = None,
      owner = Some(ULID.newULIDString)
    )
    if store.start(failed, seen = Some(r)) then
      warn(s"Finalized stale run ${r.runId} of flow ${r.flowName} as failed (lease expired)")
      Some(failed)
    else
      info(s"Run ${r.runId} of flow ${r.flowName} goes on: it changed since it was read")
      None

end FlowRunRetention
