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

/**
  * Tails `log/` and applies each batch to a [[LogState]] in seq order. A writer reads its own
  * writes by catching up until `appliedSeq` reaches the seq its commit returned.
  */
class Follower(storage: LogStorage, val state: LogState):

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

  /** Catches up and tells whether `appliedSeq` has reached `seq` */
  def catchUpTo(seq: Long): Boolean = state.appliedSeq >= seq || catchUp() >= seq

end Follower
