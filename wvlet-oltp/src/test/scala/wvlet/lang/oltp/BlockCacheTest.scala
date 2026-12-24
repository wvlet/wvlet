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

import wvlet.uni.test.UniTest

class BlockCacheTest extends UniTest:
  private def block(i: Int): BlockRun.Block =
    val run = BlockRun.encode(Iterator(Versioned(Bytes.ofLong(i), 1, Some(Bytes("x" * 1000)))), 1)
    val length = 4 + 8 + 8 + 4 + 1000
    val bytes  = java.util.Arrays.copyOf(run.bytes, length)
    val crc    = wvlet.uni.io.CRC32.compute(bytes, 0, length)
    BlockRun.decodeBlock("t", BlockRun.BlockRef(0, length, crc), bytes)

  test("should stay within its limit and keep the blocks that are read again") {
    val cache              = BlockCache(20000)
    def read(i: Int): Unit = cache.get(1, i, 1024)(block(i)).key(0) shouldBe Bytes.ofLong(i)
    // Blocks 0 to 4 are read again and again while a scan reads the others once
    for i <- 100 until 400 do
      read(i)
      read(i % 5)
      (cache.usedBytes <= 20000) shouldBe true
    val before = cache.fetches
    (0 until 5).foreach(read)
    cache.fetches shouldBe before
    (cache.evictions > 200) shouldBe true
  }

  test("should read a block larger than the limit without keeping it") {
    val cache = BlockCache(100)
    cache.get(1, 0, 1024)(block(7)).key(0) shouldBe Bytes.ofLong(7)
    cache.usedBytes shouldBe 0L
    cache.evictions shouldBe 0L
  }

end BlockCacheTest
