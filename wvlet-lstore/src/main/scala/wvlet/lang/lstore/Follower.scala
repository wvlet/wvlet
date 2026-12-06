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
    readAll: Option[Seq[String] => Seq[Option[Array[Byte]]]] = None
):

  /**
    * Applies every batch after `appliedSeq` that is in the log now, and returns the new
    * `appliedSeq`. Storage errors propagate; batches applied before one stay applied.
    */
  def catchUp(): Long =
    var next  = state.appliedSeq + 1
    var batch = storage.read(LogStorage.logPath(next))
    while batch.isDefined do
      state.applyNext(LogBatchCodec.decode(batch.get), next)
      next += 1
      batch = storage.read(LogStorage.logPath(next))
    state.appliedSeq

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
          throw StatusCode
            .CORRUPTED_LOG_RECORD
            .newException(s"The log has no batch ${from + 1 + i} before ${p}")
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
    catchUp()

  /** Catches up and tells whether `appliedSeq` has reached `seq` */
  def catchUpTo(seq: Long): Boolean = state.appliedSeq >= seq || catchUp() >= seq

end Follower
