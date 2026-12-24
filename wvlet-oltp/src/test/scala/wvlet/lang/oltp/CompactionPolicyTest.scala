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

class CompactionPolicyTest extends UniTest:
  private val policy = CompactionPolicy()

  // Rows of one size, so that entries and bytes grow alike
  private def pick(sizes: Long*): Option[Range] = policy.pick(
    sizes.toIndexedSeq.map(n => CompactionPolicy.RunSize(n, n))
  )

  test("should merge neighbours of similar size, with the smaller runs between them") {
    pick(10, 10, 10, 1000) shouldBe None
    pick(10, 10, 10, 10, 1000) shouldBe Some(0 until 4)
    pick(1, 70, 70, 10, 70, 70, 9000) shouldBe Some(0 until 6)
    pick(10, 10, 300, 10, 10, 9000) shouldBe None
  }

  test("should merge every run once the newer ones reach half the oldest one's size") {
    pick(1, 1000) shouldBe None
    pick(250, 250, 1000) shouldBe Some(0 until 3)
    pick(5, 0) shouldBe Some(0 until 2)
    pick(5) shouldBe None
    pick() shouldBe None
  }

  test("should merge every run once deletes hide many rows of the oldest one") {
    val rows = CompactionPolicy.RunSize(bytes = 10000000, entries = 10000)
    policy.pick(IndexedSeq(CompactionPolicy.RunSize(60000, 4000), rows)) shouldBe None
    policy.pick(IndexedSeq(CompactionPolicy.RunSize(75000, 5000), rows)) shouldBe Some(0 until 2)
  }

  test("should rewrite rows a few times and keep few runs while a database grows") {
    // Flushes of 50 MB up to 10 GB, without an overwritten row
    val flush   = 50000000L
    var runs    = Vector.empty[Long]
    var written = 0L
    var most    = 0
    for _ <- 0 until 200 do
      runs = flush +: runs
      written += flush
      var next = pick(runs*)
      while next.isDefined do
        val r      = next.get
        val merged = runs.slice(r.start, r.end).sum
        written += merged
        runs = runs.patch(r.start, Vector(merged), r.size)
        next = pick(runs*)
      most = most.max(runs.size)
    runs.sum shouldBe 200 * flush
    (written < 7 * runs.sum) shouldBe true
    (most <= 12) shouldBe true
  }

end CompactionPolicyTest
