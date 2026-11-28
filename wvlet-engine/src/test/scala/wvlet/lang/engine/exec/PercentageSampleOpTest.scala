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

/** Percentage samples (shared by every platform, whose draws are the same) */
class PercentageSampleOpTest extends UniTest:
  private val schema = Schema(IndexedSeq(Field("id", PType.Int64)))

  private def sample(n: Int, size: Int, p: Double, seed: Long = 1, stream: Long = 0): Seq[Long] =
    val in = IteratorOp(
      schema,
      () =>
        (0 until n)
          .grouped(size)
          .map(g => Batch(Array[Vec](LongVec(PType.Int64, g.map(_.toLong).toArray, null)), g.size)),
      "ids"
    )
    val op = PipelineStream.withCurrent(stream)(PercentageSampleOp(in, p, seed))
    try op.drain().flatMap(b => (0 until b.size).map(i => b.column(0).get(i).toString.toLong))
    finally op.close()

  private def plausible(kept: Int, n: Int, p: Double): Boolean =
    math.abs(kept - n * p) <= 6 * math.sqrt(n * p * (1 - p))

  test("should keep about the percentage of the rows, however they are batched") {
    Seq(1.0, 10.0, 75.0).foreach { p =>
      val rows = sample(20000, 1024, p)
      plausible(rows.size, 20000, p / 100) shouldBe true
      plausible(rows.count(_ < 10000), 10000, p / 100) shouldBe true
      rows shouldBe rows.distinct.sorted
      sample(20000, 7, p) shouldBe rows
      sample(20000, 20000, p) shouldBe rows
    }
  }

  test("should keep no row at 0% and every row at 100%") {
    sample(1000, 64, 0) shouldBe Nil
    sample(1000, 64, 100) shouldBe (0L until 1000L)
  }

  test("should draw independently for each seed and stream") {
    val rows    = sample(20000, 1024, 10).toSet
    val streams = (1 to 5).map(k => PipelineStream.part(0, k)) ++
      (1 to 3).map(s => PipelineStream.part(s, 0)) ++
      Seq(PipelineStream.tail(0, 0, false), PipelineStream.tail(0, 1, true)) ++
      Seq(0, 1).map(i => PipelineStream.nested(i)(PipelineStream.current))
    streams.foreach { s =>
      plausible(sample(20000, 1024, 10, stream = s).count(rows), 20000, 0.01) shouldBe true
    }
    (2 to 5).foreach { seed =>
      plausible(sample(20000, 1024, 10, seed = seed).count(rows), 20000, 0.01) shouldBe true
    }
  }

  test("should have a stream of its own for every part and tail range") {
    val streams =
      for
        s <- 0 until 20
        k <- 0 until 200
      yield Seq(
        PipelineStream.part(s, k),
        PipelineStream.tail(s, k, spill = false),
        PipelineStream.tail(s, k, spill = true)
      )
    streams.flatten.distinct.size shouldBe 20 * 200 * 3
    PipelineStream.current shouldBe PipelineStream.Whole
  }

end PercentageSampleOpTest
