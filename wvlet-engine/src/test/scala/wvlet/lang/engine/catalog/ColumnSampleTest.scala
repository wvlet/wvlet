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
package wvlet.lang.engine.catalog

import wvlet.lang.engine.vector.*
import wvlet.uni.test.UniTest

class ColumnSampleTest extends UniTest:

  private def batch(v: Vec): Batch = Batch(Array(v), v.size)

  // The statistics by their definition, on boxed values
  private def expectedRunLength(vs: Seq[Vec]): Option[Double] =
    val rows = vs.map(_.size).sum
    val runs =
      vs.filter(_.size > 0).map(v => 1 + (1 until v.size).count(i => v.get(i) != v.get(i - 1))).sum
    Option.when(runs > 0)(rows.toDouble / runs)

  private def expectedDistinct(vs: Seq[Vec]): Int =
    vs.flatMap(v => (0 until v.size).map(v.get)).filter(_ != null).distinct.size

  private def check(vs: Vec*): Unit =
    ColumnSample.meanRunLength(vs.iterator.map(batch)) shouldBe expectedRunLength(vs)
    if vs.forall(_.isInstanceOf[StrVec]) then
      ColumnSample.distinctStrings(vs.iterator.map(batch)) shouldBe expectedDistinct(vs)

  test("should measure runs of integers with and without NULLs") {
    check(LongVec(PType.Int64, Array(1L, 1L, 2L, 2L, 2L, 1L), null))
    check(IntVec(PType.Int32, Array(5, 5, 5, 7), null), IntVec(PType.Int32, Array(7, 7), null))
    // The value under a NULL doesn't count: rows 1 and 2 are one run of NULLs
    check(LongVec(PType.Int64, Array(1L, 9L, 8L, 1L, 1L), Array(false, true, true, false, false)))
  }

  test("should read strings held as dictionary entries, rows, or both") {
    val nulls = Array(false, false, true, true, false, false)
    check(StrVec.ofEntries(Array("a", null, "b"), Array(0, 0, -1, -1, 2, 0), nulls, 6))
    check(
      StrVec(Array("x", "x", "y", null, null, "x"), Array(false, false, false, true, true, false))
    )
    // A PLAIN value after a dictionary fallback has no code
    check(StrVec(Array("a", "a", "a", "b"), null, Array(0, 0, -1, -1), 1))
    check(
      StrVec.ofEntries(Array("a", "b"), Array(0, 1), null, 2),
      StrVec.ofEntries(Array("b", "c"), Array(0, 1), null, 2)
    )
  }

  test("should compare strings held as bytes without building them") {
    val bytes   = "ababbccab".getBytes("UTF-8")
    val offsets = Array(0, 2, 4, 5, 5, 5, 7, 9)
    val nulls   = Array(false, false, false, true, false, false, false)
    val v       = StrVec.ofBytes(bytes, offsets, nulls, 7)
    // ab ab b NULL "" cc ab
    ColumnSample.meanRunLength(Iterator(batch(v))) shouldBe Some(7.0 / 6)
    (v.bytesView != null) shouldBe true
    check(StrVec.ofBytes(bytes, offsets, null, 7))
  }

  test("should split row groups by the bytes to decode at once") {
    def split(budget: Long, bytes: Long*) = ColumnSample
      .withinBudget(bytes.toIndexedSeq, budget)
      .map(_.toList)
    split(10, 4, 4, 4, 20, 1, 9, 1) shouldBe
      IndexedSeq(List(0, 1), List(2), List(3), List(4, 5), List(6))
    split(100, 1, 2, 3) shouldBe IndexedSeq(List(0, 1, 2))
    split(10) shouldBe IndexedSeq.empty
  }

  test("should have no run length without rows") {
    check()
    check(LongVec(PType.Int64, Array.empty[Long], null))
  }

end ColumnSampleTest
