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
package wvlet.lang.oltp

import wvlet.lang.lstore.MemoryObjectStore
import wvlet.uni.cloud.storage.ObjectUri

/** Client replicas for tests that need no thread or server between the store and the replica */
object TailReplica:
  /**
    * A replica that applied every version of `store` from its log tail, in small batches. The log
    * must hold them all
    */
  def of(store: OltpStore): ClientReplica =
    val replica = ClientReplica(
      CheckpointStore(MemoryObjectStore(), ObjectUri("test", "replicas")),
      Checkpoint(0, 0, IndexedSeq.empty)
    )
    while replica.appliedVersion < store.currentVersion do
      val next = replica.appliedVersion + 1
      val tail = store.tailFrom(next, max = 2)
      if !tail.exists(records => records.nonEmpty && replica.offer(records)) then
        throw AssertionError(s"The log has no version ${next}")
    replica
