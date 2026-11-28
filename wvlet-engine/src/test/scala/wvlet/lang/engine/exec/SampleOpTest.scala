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
package wvlet.lang.engine.exec

import wvlet.lang.engine.vector.*
import wvlet.uni.test.UniTest

/** Reservoir sampling of rows (shared by every platform, so no test pins which rows it draws) */
class SampleOpTest extends UniTest:
  private val schema = Schema(IndexedSeq(Field("id", PType.Int64)))

  /** Rows 0 until n, in batches of `size` */
  private def input(n: Int, size: Int): Operator = IteratorOp(
    schema,
    () =>
      (0 until n)
        .grouped(size)
        .map(g => Batch(Array[Vec](LongVec(PType.Int64, g.map(_.toLong).toArray, null)), g.size)),
    "ids"
  )

  private def sample(n: Int, size: Int, limit: Long, seed: Long = 1): Seq[Long] =
    val op = SampleOp(input(n, size), limit, seed)
    try op.drain().flatMap(b => (0 until b.size).map(i => b.column(0).get(i).toString.toLong))
    finally op.close()

  test("should keep exactly the given number of rows, in input order, without repeats") {
    for
      limit <- Seq(1, 5, 1000, 9999)
      size  <- Seq(7, 1024, 10000)
    do
      val rows = sample(10000, size, limit)
      rows.size shouldBe limit
      rows shouldBe rows.distinct.sorted
      rows.forall(i => i >= 0 && i < 10000) shouldBe true
  }

  test("should return every row of an input of at most that many rows") {
    val all = (0 until 100).map(_.toLong)
    sample(100, 7, 100) shouldBe all
    sample(100, 7, 101) shouldBe all
    sample(100, 7, Long.MaxValue) shouldBe all
    sample(0, 7, 5) shouldBe Nil
  }

  test("should return no row for a sample of no rows") {
    sample(100, 7, 0) shouldBe Nil
  }

  test("should not depend on how the rows are split into batches") {
    val rows = sample(10000, 10000, 50)
    Seq(1, 7, 1024).foreach(sample(10000, _, 50) shouldBe rows)
  }

  test("should draw other rows with another seed") {
    (sample(10000, 1024, 50, 1) == sample(10000, 1024, 50, 2)) shouldBe false
  }

  test("should draw every row about equally often") {
    // 4000 samples of 10 of 100 rows: each row is expected 400 times, with a deviation of 19
    val counts = new Array[Int](100)
    (0 until 4000).foreach { k =>
      sample(100, 13, 10, SampleOp.seedOf(k)).foreach(i => counts(i.toInt) += 1)
    }
    counts.forall(c => c > 290 && c < 510) shouldBe true
    // A shifted draw shows up in the halves first: 20000 each, with a deviation of about 100
    val half = counts.take(50).sum
    (half > 19500 && half < 20500) shouldBe true
  }

  test("should drop the replaced rows and return its memory") {
    val memory = MemoryPool().newQuery()
    try
      val op = MemoryContext.withCurrent(memory)(SampleOp(input(200000, 1000), 3000, 1))
      val b  = op.next()
      (memory.reservedBytes > 0L) shouldBe true
      // 3000 rows of 8 bytes are held of the 200000, under any estimate of a value's width
      (memory.reservedBytes < 3000L * 64) shouldBe true
      var rows = b.size
      var x    = op.next()
      while x != null do
        rows += x.size
        x = op.next()
      rows shouldBe 3000
      memory.reservedBytes shouldBe 0L
    finally
      memory.close()
  }

end SampleOpTest
