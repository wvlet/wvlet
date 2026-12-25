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
  * The object store where a cluster keeps `durable` exchanges (`design/distributed.md`, Durability
  * levels): attempt output under `<root>/<query>/<stage>/<task>/<attempt>/` in segment objects of
  * about `segmentBytes`, and the tasks' commit markers. Workers write and read it directly. Every
  * request goes through [[io]], which counts it; `prices` say what the requests cost and how far
  * apart two page ranges may be to be read in one GET
  */
final case class ExchangeStore(
    store: ObjectStore,
    root: ObjectUri,
    segmentBytes: Int = ObjectStoreSpool.DefaultSegmentBytes,
    prices: StorePrices = StorePrices.S3Standard
):
  require(segmentBytes > 0, s"A segment needs a byte: ${segmentBytes}")

  def withSegmentBytes(n: Int): ExchangeStore   = copy(segmentBytes = n)
  def withPrices(p: StorePrices): ExchangeStore = copy(prices = p)

  /** `store`, counting requests */
  val io: CountingObjectStore = CountingObjectStore(store)

  /** The requests sent so far, and what they cost at `prices` */
  def requests: StoreRequests = io.requests
  def cost: Double            = prices.cost(requests)

  /** The commit markers of every query under the root */
  def markers: ObjectStoreCommitMarkers = ObjectStoreCommitMarkers(io, root)

  /** The spool attempt `attempt` of `task` writes */
  def spool(task: ProducerTask, attempt: Int): ObjectStoreSpool =
    new ObjectStoreSpool(
      io,
      ExchangePaths.under(root, ExchangePaths.attemptPath(task, attempt)),
      segmentBytes
    )

  /** A fetcher of the committed output of `attempt` of `task`, opened on its first fetch */
  def fetcher(task: ProducerTask, attempt: Int): PageFetcher =
    new PageFetcher:
      private lazy val output = CommittedOutput(
        ObjectStoreSpool.readIndex(io, root, task, attempt),
        ObjectStoreSpool(io, root, task, attempt),
        prices.mergeGapBytes
      )

      def fetch(bucket: Int, token: Long, maxBytes: Long): FetchResult = output.fetch(
        bucket,
        token,
        maxBytes
      )

  /** The journal of `query`, also what deletes its objects once it ends */
  def journal(query: String): QueryJournal = QueryJournal(io, root, query)

end ExchangeStore
