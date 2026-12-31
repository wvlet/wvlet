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
package wvlet.lang.cdpbench

import java.nio.file.Paths

/** Runs one cell of a sweep: every strategy over the horizon, checked against the reference */
object CdpSweepCellRun:

  /**
    * Run the cell `run` of the sweep cell folder `runId` and write its metrics. With `resumable`,
    * the cell is stored after every unit ([[CdpCellStore]]) and continues from what an earlier
    * process stored. `prior` is the progress of the sweep's previous cell, from which `budget`
    * expects the times of the first units. Returns None when the budget ended before the cell did
    */
  def run(
      runId: String,
      run: CdpRun,
      strategies: Seq[CdpStrategy],
      keep: Boolean,
      resumable: Boolean,
      budget: CdpSweepBudget,
      prior: CdpCellProgress,
      log: String => Unit
  ): Option[CdpSweepCell] =
    val dir                       = Paths.get("target", "cdp-bench", runId)
    def dbPath(s: String): String = CdpBenchArm.newDbPath(runId, s)
    // A failed or unfinished cell keeps its databases
    def deleteDatabases(): Unit =
      if !keep then
        strategies.foreach(s => CdpCellStore.deleteArm(dbPath(s.name)))
    val store = Option.when(resumable)(CdpCellStore(dir, CdpCellIdentity.of(run, strategies)))
    store.flatMap(_.finished) match
      case Some(cell) =>
        log(s"${runId}: finished before")
        // In case the process that finished it was killed before it deleted these
        store.foreach(_.dropCheckpoint())
        deleteDatabases()
        return Some(cell)
      case None =>
    var progress  = store.fold(CdpCellProgress())(_.progress)
    val units     = CdpSweepUnit.all(strategies.map(_.name), run.epochs)
    val remaining = units.drop(progress.done.size)
    if remaining.nonEmpty && !budget.allows(remaining, progress, prior) then
      return None

    val arms = strategies.map { s =>
      val path = dbPath(s.name)
      progress.lastEpoch(s.name) match
        case Some(epoch) =>
          val state = store.get.restoreArm(s.name, epoch, path)
          val arm   = CdpBenchArm(s, path, run)
          arm.restore(state)
          arm
        case None =>
          // A process killed during this init may have left a part of it
          if resumable then
            CdpCellStore.deleteArm(path)
          CdpBenchArm(s, path, run)
    }
    if progress.done.nonEmpty then
      val epoch = remaining.find(_.strategy.isDefined).map(_.epoch)
      arms.foreach(_.restartEpoch = epoch)
      log(s"${runId}: continuing after ${progress.done.size} of ${units.size} units")
    val byName  = arms.map(a => a.arm -> a).toMap
    val ref     = arms.head
    val checked = arms.tail.filterNot(_.strategy == CdpStrategy.baseline)
    val clock   = run.clock

    def runUnit(unit: CdpSweepUnit): Unit =
      unit.strategy match
        case Some(s) if unit.epoch == 0 =>
          byName(s).init()
        case Some(s) =>
          val a = byName(s)
          val e = clock(unit.epoch - 1)
          a.offer(e)
          a.prep(e)
          a.journey(e)
          a.probe(e)
          a.recordState(e)
        case None =>
          CdpChecks.assertAgreeByFingerprint(ref, checked, clock(unit.epoch - 1))
          if unit.epoch % 50 == 0 then
            log(s"${runId}: epoch ${unit.epoch} of ${run.epochs}")

    val cell =
      try
        var left = remaining
        while left.nonEmpty && budget.allows(left, progress, prior) do
          val unit = left.head
          val t0   = System.nanoTime()
          runUnit(unit)
          for
            st <- store
            s  <- unit.strategy
          do
            st.saveArm(byName(s), unit.epoch)
          // The check reads the statistics of a lazy strategy, which is a measured step of its epoch
          if unit.strategy.isEmpty then
            for
              st <- store
              a  <- arms
              if a.strategy.lazyStats
            do
              st.saveCheckedState(a, unit.epoch)
          progress = progress.add(unit, (System.nanoTime() - t0) / 1e9)
          store.foreach(_.saveProgress(progress))
          budget.finishedUnit()
          left = left.tail
        left.headOption match
          case Some(next) =>
            log(
              s"${runId}: stopped before ${next
                  .strategy
                  .fold("the check")(identity)} of epoch ${next.epoch} of ${run.epochs}, ${progress
                  .done
                  .size} of ${units.size} units done"
            )
            None
          case None =>
            val cell = finish(runId, run, arms, checked, progress)
            store.foreach(_.finish(cell))
            Some(cell)
      finally
        arms.foreach(_.close())
    if cell.isDefined then
      deleteDatabases()
    cell

  end run

  // The checks and metrics files of a cell whose epochs are done
  private def finish(
      runId: String,
      run: CdpRun,
      arms: Seq[CdpBenchArm],
      checked: Seq[CdpBenchArm],
      progress: CdpCellProgress
  ): CdpSweepCell =
    val ref = arms.head
    // Concurrent probes finish an epoch late, so every epoch's probes are compared at the end
    arms.foreach(_.finishProbes())
    run.clock.foreach(e => CdpProbeCheck.assertAgree(ref, checked, e.epoch))
    CdpBenchArm.writeMetrics(runId, run, arms, Nil)
    CdpSweepCell(
      run,
      progress.wallSec,
      arms.flatMap(_.metrics),
      arms.flatMap(_.flowMetrics),
      arms.flatMap(_.stateMetrics),
      arms.flatMap(_.segmentCosts),
      ref.ruleStream,
      ref.initialRules,
      arms.flatMap(_.probeRows),
      progress
    )

end CdpSweepCellRun
