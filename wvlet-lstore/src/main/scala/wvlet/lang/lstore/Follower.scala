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
  * and truncation marks ([[LogTruncationMarks]]) by their known names, and lists `log/` only for a
  * log a build before the marks may have truncated (see [[catchUp]]).
  */
class Follower(
    storage: LogStorage,
    val state: LogState,
    // Reads several log paths, in parallel where the platform can
    readAll: Option[Seq[String] => Seq[Option[Array[Byte]]]] = None,
    // A missing batch after a batch younger than this, or after a check this recent that showed
    // none, is the head; otherwise the truncation marks tell
    gapCheckMillis: Long = Follower.DefaultGapCheckMillis,
    clock: () => Long = () => System.currentTimeMillis(),
    // Whether the log may have been truncated without marks, by a build before them; then a log
    // with no marks is checked with a listing
    unmarked: () => Boolean = () => true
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
    * above the missing batch fails the catch-up instead of letting a writer take a deleted seq.
    */
  def catchUp(): Long =
    var next  = state.appliedSeq + 1
    var batch = readNext(next)
    while batch.isDefined do
      state.applyNext(LogBatchCodec.decode(batch.get), next)
      next += 1
      batch = readNext(next)
    state.appliedSeq

  private def readNext(next: Long): Option[Array[Byte]] = storage
    .read(LogStorage.logPath(next))
    .orElse {
      // Committed between the read and the listing
      if gapAt(next) then
        storage.read(LogStorage.logPath(next))
      else
        None
    }

  // Commit times may run ahead of the clock in a burst, so a time after `now` is recent too
  private def recent(time: Long, now: Long): Boolean =
    gapCheckMillis > 0 && time != Long.MinValue && now - time < gapCheckMillis

  /**
    * Whether `next`, which a read just found missing, is in the log after all; fails when the log
    * was truncated past `next - 1`
    */
  private def gapAt(next: Long): Boolean =
    val now = clock()
    if recent(state.appliedTimeMillis, now) || checkedAt.exists(recent(_, now)) then
      false
    else
      marks = LogTruncationMarks.readAfter(storage, marks, readAll)
      if marks.deleted(next) then
        throw truncatedPast(next - 1, s"a truncation deleted batches below ${marks.horizon}")
      else if marks.count > 0 || !unmarked() then
        checkedAt = Some(now)
        false
      else
        listGap(next, now)

  private def truncatedPast(seq: Long, why: String) = StatusCode
    .UNEXPECTED_STATE
    .newException(
      s"The log was truncated past version ${seq} of this process (${why}): open the " +
        "database again"
    )

  // A log a build before the marks may have truncated: a listing tells
  private def listGap(next: Long, now: Long): Boolean =
    storage
      .list("log/", Some(LogStorage.logPath(next - 1)), 1)
      .filter(LogStorage.isLogPath)
      .headOption
      .map(LogStorage.seqOf) match
      case Some(s) if s == next =>
        true
      case Some(s) =>
        throw truncatedPast(next - 1, s"its oldest batch is ${s}")
      case None =>
        checkedAt = Some(now)
        false

  /**
    * Applies the whole tail after `appliedSeq` and returns the new `appliedSeq`, for opening, when
    * the tail may be long: reads the next batches by name in windows read together, from
    * [[Follower.FirstWindow]] up to `maxWindow` while each window is full, instead of one read per
    * seq or a listing. A batch found after a missing one in a window means batches are missing; the
    * first missing batch is the head by [[catchUp]]'s rule. `first`, a seq and the batches after it
    * the opener already read, is the first window when the applied seq is that seq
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
    // Without a root the log must start at 1; marks or a listing tell an empty log from a truncated
    var fromStart = state.appliedSeq == 0
    while !done do
      val from  = state.appliedSeq
      val found = opened.fold(read((1 to window).map(i => LogStorage.logPath(from + i))))(_._2)
      opened = None
      val n = found.takeWhile(_.isDefined).size
      if fromStart && n == 0 then
        val now = clock()
        marks = LogTruncationMarks.readAfter(storage, marks, readAll)
        def noRoot(why: String) = StatusCode
          .CORRUPTED_LOG_RECORD
          .newException(s"The log has no batch 1: ${why}, and no root after the gap was adopted")
        if marks.count > 0 then
          throw noRoot(s"the log was truncated below ${marks.horizon}")
        if unmarked() then
          storage
            .list("log/", None, 1)
            .filter(LogStorage.isLogPath)
            .headOption
            .foreach(p => throw noRoot(s"the log was truncated before ${p}"))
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
    if gapAt(state.appliedSeq + 1) then
      catchUp()
    else
      state.appliedSeq

  end catchUpProbing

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
