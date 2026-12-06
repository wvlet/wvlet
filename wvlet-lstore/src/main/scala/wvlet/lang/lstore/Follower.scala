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
  * writes by catching up until `appliedSeq` reaches the seq its commit returned.
  */
class Follower(
    storage: LogStorage,
    val state: LogState,
    // Reads several log paths, in parallel where the platform can
    readAll: Option[Seq[String] => Seq[Option[Array[Byte]]]] = None,
    // How often a catch-up that finds no next batch lists `log/` to tell the head from a gap
    gapCheckMillis: Long = Follower.DefaultGapCheckMillis,
    clock: () => Long = () => System.currentTimeMillis()
):
  // When a listing last showed that no batch follows the applied seq. An opener that may start
  // behind a truncated log lists with catchUpListing first
  @volatile
  private var listedAt = clock()

  /**
    * Applies every batch after `appliedSeq` that is in the log now, and returns the new
    * `appliedSeq`. Storage errors propagate; batches applied before one stay applied.
    *
    * A missing batch is the head unless the log was truncated past it, which only happens to
    * batches older than garbage collection's grace period. So when the last listing is older than
    * `gapCheckMillis`, a missing batch is checked with a listing, and a later batch there fails the
    * catch-up instead of letting a writer take a deleted seq.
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

  // Whether the log lists `next` now, after a read found none; fails when it lists a later seq
  private def gapAt(next: Long): Boolean =
    val now = clock()
    if now - listedAt < gapCheckMillis then
      false
    else
      storage
        .list("log/", Some(LogStorage.logPath(next - 1)), 1)
        .filter(LogStorage.isLogPath)
        .headOption
        .map(LogStorage.seqOf) match
        case Some(s) if s == next =>
          true
        case Some(s) =>
          throw StatusCode
            .UNEXPECTED_STATE
            .newException(
              s"The log was truncated past version ${next - 1} of this process (its oldest " +
                s"batch is ${s}): open the database again"
            )
        case None =>
          listedAt = now
          false

  /**
    * Applies the whole tail after `appliedSeq` and returns the new `appliedSeq`: lists `log/` once
    * and reads its batches `chunkSize` at a time together, instead of one read per seq. For
    * opening, when the tail may be long; a listing of a local folder walks it, so later catch-ups
    * use [[catchUp]]. Fails when a listed seq skips one, which means batches are missing
    */
  def catchUpListing(chunkSize: Int = 1000): Long =
    val from  = state.appliedSeq
    val paths = storage
      .list("log/", Some(LogStorage.logPath(from)), Int.MaxValue)
      .filter(LogStorage.isLogPath)
    paths
      .zipWithIndex
      .foreach { (p, i) =>
        if LogStorage.seqOf(p) != from + 1 + i then
          val why =
            if i == 0 then
              ": the log was truncated, and no root at or after version " +
                s"${LogStorage.seqOf(p) - 1} was adopted"
            else
              ""
          throw StatusCode
            .CORRUPTED_LOG_RECORD
            .newException(s"The log has no batch ${from + 1 + i} before ${p}${why}")
      }
    val read = readAll.getOrElse((ps: Seq[String]) => ps.map(storage.read))
    paths
      .grouped(chunkSize)
      .foreach { chunk =>
        read(chunk)
          .zip(chunk)
          .foreach { (bytes, p) =>
            val b = bytes.getOrElse(
              throw StatusCode.CORRUPTED_LOG_RECORD.newException(s"${p} disappeared while read")
            )
            state.applyNext(LogBatchCodec.decode(b), LogStorage.seqOf(p))
          }
      }
    // A batch committed after the listing
    listedAt = clock()
    catchUp()

  end catchUpListing

  /** Catches up and tells whether `appliedSeq` has reached `seq` */
  def catchUpTo(seq: Long): Boolean = state.appliedSeq >= seq || catchUp() >= seq

end Follower

object Follower:
  /** Well below garbage collection's grace period, so a listing sees a gap before a write can */
  val DefaultGapCheckMillis: Long = 3600L * 1000
