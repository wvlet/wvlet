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
package wvlet.lang.engine.expr

import wvlet.lang.engine.vector.*
import wvlet.uni.test.UniTest

class TupleInTest extends UniTest:
  private def notIn(
      tuples: Seq[Seq[Any]],
      rows: Seq[IndexedSeq[Any]],
      t: PType = PType.Int64
  ): Seq[Any] =
    val cols = tuples.head.indices.map(i => Vec.fromValues(t, tuples.map(_(i))))
    val f    =
      RowFns("tuple_not_in", cols.indices.map(i => ColRef(i, t, s"c${i}")), PType.Bool, true)(
        "tuple_in",
        "key",
        true,
        rows
      )
    val v = f.eval(Batch(cols.toArray, tuples.size))
    tuples.indices.map(v.get)

  test("should read a NULL on either side as unknown only where the other values match") {
    notIn(Seq(Seq(1L, 2L), Seq(3L, 2L)), Seq(IndexedSeq(1L, null))) shouldBe Seq(null, true)
    notIn(Seq(Seq(1L, null), Seq(2L, null)), Seq(IndexedSeq(1L, 3L))) shouldBe Seq(null, true)
    notIn(Seq(Seq(1L, 3L), Seq(1L, 4L)), Seq(IndexedSeq(1L, 3L), IndexedSeq(5L, null))) shouldBe
      Seq(false, true)
  }

  test("should find a NaN equal to a NaN, and -0.0 to 0.0") {
    val nan = Double.NaN
    notIn(
      Seq(Seq(nan, 1.0), Seq(nan, 2.0), Seq(0.0, 3.0), Seq(nan, null)),
      Seq(IndexedSeq(nan, 1.0), IndexedSeq(-0.0, 3.0)),
      PType.Float64
    ) shouldBe Seq(false, true, false, null)
  }

  test("should not compare a tuple without a match with every row") {
    val n        = 2000
    var compared = 0
    class Row(i: Long) extends IndexedSeq[Any]:
      override def length: Int        = 2
      override def apply(c: Int): Any =
        compared += 1
        i
    val rows   = (0L until n).map(Row(_)) :+ IndexedSeq[Any](-5L, null)
    val tuples = (1 to n).map(i => Seq[Any](i.toLong, -i.toLong))
    compared = 0
    notIn(tuples, rows).count(_ == true) shouldBe n
    // Building the hash set reads each row a few times
    (compared < 100 * n) shouldBe true
  }

end TupleInTest
