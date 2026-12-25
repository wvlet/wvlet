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
package wvlet.lang.engine.distributed

import wvlet.uni.cloud.storage.ObjectStore
import wvlet.uni.cloud.storage.ObjectUri

/**
  * The spooled output of a committed attempt, served from its index without the producer: what a
  * consumer reads after the producer is gone (from the object store under `durable`). Pages of one
  * fetch at most `mergeGapBytes` apart in a segment are read together ([[ExchangeSpool.readAll]])
  */
final class CommittedOutput(val index: SpoolIndex, spool: ExchangeSpool, mergeGapBytes: Long = 0):
  /**
    * Pages of `bucket` from `token` on, up to about `maxBytes` (at least one page if any is left)
    */
  def fetch(bucket: Int, token: Long, maxBytes: Long): FetchResult.Pages =
    val pages = index.pagesOf(bucket)
    val locs  = IndexedSeq.newBuilder[SpoolLocation]
    var seq   = token
    var total = 0L
    while seq < pages.size && (total == 0 || total < maxBytes) do
      val e = pages(seq.toInt)
      locs += e.location
      total += e.location.length
      seq += 1
    FetchResult.Pages(spool.readAll(locs.result(), mergeGapBytes), seq, seq >= pages.size)

object CommittedOutput:
  /** The output of `task`'s committed attempt under `root`, if one committed */
  def open(
      store: ObjectStore,
      root: ObjectUri,
      task: ProducerTask,
      markers: CommitMarkers
  ): Option[CommittedOutput] = markers
    .committed(task)
    .collect { case CommitRecord.Committed(attempt) =>
      CommittedOutput(
        ObjectStoreSpool.readIndex(store, root, task, attempt),
        ObjectStoreSpool(store, root, task, attempt)
      )
    }
