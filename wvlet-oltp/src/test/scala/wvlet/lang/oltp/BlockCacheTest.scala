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

  test("should keep a scanned block in a full buffer only when scans fetch it again") {
    val cache              = BlockCache(200000)
    def scan(i: Int): Unit =
      cache.get(1, i, 1024, scanned = true)(block(i)).key(0) shouldBe Bytes.ofLong(i)
    def isHeld(i: Int): Boolean = cache.peek(1, i).isDefined
    // While there is room, all are kept
    (0 until 100).foreach(scan)
    (0 until 100).forall(isHeld) shouldBe true
    (100 until 1000).foreach(i => cache.get(1, i, 1024)(block(i)))
    val full = cache.evictions
    (full > 0) shouldBe true
    (2000 until 3000).foreach(scan)
    (2000 until 3000).count(isHeld) shouldBe 0
    cache.evictions shouldBe full
    scan(5000)
    isHeld(5000) shouldBe false
    scan(5000)
    isHeld(5000) shouldBe true
    // A point read keeps its block at once
    cache.get(1, 6000, 1024)(block(6000))
    isHeld(6000) shouldBe true
  }

end BlockCacheTest
