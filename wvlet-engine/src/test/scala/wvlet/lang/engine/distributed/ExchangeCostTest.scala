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

import wvlet.lang.engine.vector.*
import wvlet.lang.lstore.MemoryObjectStore
import wvlet.uni.cloud.storage.ObjectUri
import wvlet.uni.test.UniTest

/** Store request counting, S3 prices, and reading several pages of a segment in one GET */
class ExchangeCostTest extends UniTest:
  private val task = ProducerTask("q1", 0, 0)
  private val root = ObjectUri("bucket", "exchange")

  private def page(bucket: Int, seq: Long): ExchangePage = ExchangePage.encode(
    task.pageKey(bucket, seq),
    Batch(Array(LongVec(PType.Int64, Array.fill(100)(seq), null)), 100)
  )

  test("should price requests and transfer per store tier") {
    val r = StoreRequests(puts = 1000, lists = 1000, gets = 10_000, bytesUp = 1L << 30)
    StorePrices.S3Standard.cost(r) shouldBe 0.014
    (math.abs(StorePrices.S3Express.cost(r) - (0.00226 + 0.0003 + 0.0032)) < 1e-12) shouldBe true
    // Retrieval is free on S3 Standard, so any two ranges of a segment merge
    StorePrices.S3Standard.mergeGapBytes shouldBe Long.MaxValue
    // On S3 Express a GET costs as much as about 52 KB retrieved
    StorePrices.S3Express.mergeGapBytes shouldBe 53_687L
    StorePrices.S3Standard.attemptPuts(20L << 20, 8 << 20) shouldBe 5L
  }

  test("should count requests by price class") {
    val store = CountingObjectStore(MemoryObjectStore())
    val uri   = ObjectUri("bucket", "exchange/a")
    store.put(uri, Array[Byte](1, 2, 3))
    store.putIfAbsent(uri, Array[Byte](4))
    store.get(uri)
    store.getRange(uri, 1, 1)
    store.list(root, recursive = true)
    store.delete(uri)
    store.requests shouldBe StoreRequests(2, 1, 2, 1, 4, 4)
  }

  test("should read pages of a fetch in one ranged GET when they are close in a segment") {
    val mem   = MemoryObjectStore()
    val st    = ExchangeStore(mem, root)
    val spool = st.spool(task, 1)
    // Pages of two buckets, interleaved as a producer writes them
    val locs = (0 until 10).map(i => spool.write(page(i % 2, i / 2)))
    spool.flush()
    val bucket0         = locs.indices.filter(_ % 2 == 0).map(locs)
    def read(gap: Long) =
      val before = st.requests
      val pages  = ObjectStoreSpool(st.io, root, task, 1).readAll(bucket0, gap)
      pages.map(_.key) shouldBe (0 until 5).map(task.pageKey(0, _))
      (st.requests - before).gets
    // One GET per page when ranges never merge, one in all when the gaps are cheap enough
    read(0) shouldBe 5L
    read(StorePrices.S3Standard.mergeGapBytes) shouldBe 1L
    read(locs(1).length - 1) shouldBe 5L
    read(locs(1).length) shouldBe 1L
  }

end ExchangeCostTest
