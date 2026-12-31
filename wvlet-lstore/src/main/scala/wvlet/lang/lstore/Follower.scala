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
package wvlet.lang.lstore

import wvlet.lang.api.StatusCode

/**
  * Tails `log/` and applies each batch to a [[LogState]] in seq order. A writer reads its own
  * writes by catching up until `appliedSeq` reaches the seq its commit returned. It reads batches
  * and truncation marks ([[LogTruncationMarks]]) by their known names, never listing `log/`.
  */
class Follower(
    storage: LogStorage,
    val state: LogState,
    // Reads several log paths, in parallel where the platform can
    readAll: Option[Seq[String] => Seq[Option[Array[Byte]]]] = None,
    // A missing batch after a batch younger than this, or after a check this recent that showed
    // none, is the head; otherwise the truncation marks tell
    gapCheckMillis: Long = Follower.DefaultGapCheckMillis,
    clock: () => Long = () => System.currentTimeMillis()
):
  // When a check last showed that no batch follows the applied seq. An opener starts from a point
  // the log follows (a root it checked, or none when the log starts at 1), which counts as one
  @volatile
  private var checkedAt: Option[Long] = Some(clock())

  // The truncation marks read so far
  @volatile
  private var marks: LogTruncationMarks.Seen = LogTruncationMarks.Empty

  /**
    * Applies every batch after `appliedSeq` that is in the log now, and returns the new
    * `appliedSeq`. Storage errors propagate; batches applied before one stay applied.
    *
    * A missing batch is the head unless the log was truncated past it, which only happens to
    * batches older than garbage collection's grace period ([[LogStorage.GraceMillis]]): a batch
    * after the applied one is no older than it. So when the applied batch is younger than
    * `gapCheckMillis`, or a check that recent showed no next batch, a missing batch is the head.
    * Otherwise the truncation marks tell, since a truncation puts one before deleting: a horizon
    * above the next batch fails the catch-up instead of letting a writer take a deleted seq.
    */
  def catchUp(): Long =
    var next  = state.appliedSeq + 1
    var batch = readNext(next)
    while batch.isDefined do
      state.applyNext(LogBatchCodec.decode(batch.get), next)
      next += 1
      batch = readNext(next)
    state.appliedSeq

  private def readNext(next: Long): Option[Array[Byte]] =
    val batch = storage.read(LogStorage.logPath(next))
    // Also for a batch that is there: a writer suspended for days may have put it under the name
    // of a deleted one
    checkNotDeleted(next)
    batch

  // Commit times may run ahead of the clock in a burst, so a time after `now` is recent too
  private def recent(time: Long, now: Long): Boolean =
    gapCheckMillis > 0 && time != Long.MinValue && now - time < gapCheckMillis

  /** Fails when a truncation may have deleted `next`, which was just read */
  private def checkNotDeleted(next: Long): Unit =
    val now = clock()
    if !recent(state.appliedTimeMillis, now) && !checkedAt.exists(recent(_, now)) then
      marks = LogTruncationMarks.readAfter(storage, marks, readAll)
      if marks.deleted(next) then
        throw StatusCode
          .UNEXPECTED_STATE
          .newException(
            s"The log was truncated past version ${next - 1} of this process (a truncation " +
              s"deleted batches below ${marks.horizon}): open the database again"
          )
      checkedAt = Some(now)

  /**
    * Applies the whole tail after `appliedSeq` and returns the new `appliedSeq`, for opening, when
    * the tail may be long: reads the next batches by name in windows read together, from
    * [[Follower.FirstWindow]] up to `maxWindow` while each window is full, instead of one read per
    * seq or a listing. A batch found after one that is missing, also when read again, means batches
    * are missing; the first missing batch is the head by [[catchUp]]'s rule. `first`, a seq and the
    * batches after it the opener already read, is the first window when the applied seq is that seq
    */
  def catchUpProbing(
      maxWindow: Int = 256,
      first: Option[(Long, IndexedSeq[Option[Array[Byte]]])] = None
  ): Long =
    val read   = readAll.getOrElse((ps: Seq[String]) => ps.map(storage.read))
    var window = Follower.FirstWindow.min(maxWindow).max(1)
    var opened = first.filter((seq, found) => seq == state.appliedSeq && found.nonEmpty)
    opened.foreach((_, found) => window = found.size)
    var done = false
    // The start may be a root the opener couldn't check against truncation (an older one, when the
    // latest can't be read), so only a recent batch or a check of its own tells the head
    checkedAt = None
    // Without a root the log must start at 1; marks tell an empty log from a truncated
    var fromStart = state.appliedSeq == 0
    while !done do
      val from  = state.appliedSeq
      val found = withoutGaps(
        from,
        opened.fold(read((1 to window).map(i => LogStorage.logPath(from + i))))(_._2),
        read
      )
      opened = None
      val n = found.takeWhile(_.isDefined).size
      if fromStart && n == 0 then
        val now = clock()
        marks = LogTruncationMarks.readAfter(storage, marks, readAll)
        if marks.count > 0 then
          throw StatusCode
            .CORRUPTED_LOG_RECORD
            .newException(
              s"The log has no batch 1: the log was truncated below ${marks
                  .horizon}, and no root " + "after the gap was adopted"
            )
        checkedAt = Some(now)
      fromStart = false
      if found.drop(n).exists(_.isDefined) then
        throw StatusCode
          .CORRUPTED_LOG_RECORD
          .newException(
            s"The log has no batch ${from + n + 1} before batch ${from +
                found.lastIndexWhere(_.isDefined) + 1}"
          )
      found
        .take(n)
        .zipWithIndex
        .foreach((b, i) => state.applyNext(LogBatchCodec.decode(b.get), from + 1 + i))
      if n < window then
        done = true
      else
        window = (window * 2).min(maxWindow)
    end while
    checkNotDeleted(state.appliedSeq + 1)
    state.appliedSeq

  end catchUpProbing

  /**
    * The batches after `from` that a window found, with those before its last one read again when
    * they were missing: writers may have added several while the window was read. A batch is in the
    * log before the ones after it, so one that is missing now isn't there
    */
  private def withoutGaps(
      from: Long,
      found: Seq[Option[Array[Byte]]],
      read: Seq[String] => Seq[Option[Array[Byte]]]
  ): Seq[Option[Array[Byte]]] =
    val gaps = (0 until found.lastIndexWhere(_.isDefined)).filter(found(_).isEmpty)
    if gaps.isEmpty then
      found
    else
      val again = gaps.zip(read(gaps.map(i => LogStorage.logPath(from + 1 + i)))).toMap
      found.zipWithIndex.map((b, i) => b.orElse(again.getOrElse(i, None)))

  /** Catches up and tells whether `appliedSeq` has reached `seq` */
  def catchUpTo(seq: Long): Boolean = state.appliedSeq >= seq || catchUp() >= seq

end Follower

object Follower:
  /**
    * Half of [[LogStorage.GraceMillis]]: a batch this young can't have been deleted, nor any batch
    * after it, with a margin for clock skew between writers, readers, and the store
    */
  val DefaultGapCheckMillis: Long = LogStorage.GraceMillis / 2

  /** The batches [[Follower.catchUpProbing]] reads together first */
  val FirstWindow: Int = 4
