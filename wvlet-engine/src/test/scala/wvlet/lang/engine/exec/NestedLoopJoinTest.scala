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

import wvlet.lang.engine.expr.*
import wvlet.lang.engine.vector.*
import wvlet.uni.test.UniTest

class NestedLoopJoinTest extends UniTest:
  private val left  = Schema(IndexedSeq(Field("l", PType.Int64)))
  private val right = Schema(IndexedSeq(Field("r", PType.Int64)))
  private val both  = Schema(left.fields ++ right.fields)

  private def rows(n: Int): Batch = Batch(
    Array[Vec](LongVec(PType.Int64, Array.tabulate(n)(_.toLong), null)),
    n
  )

  private def join(
      nl: Int,
      nr: Int,
      cond: Option[VExpr],
      kind: JoinKind,
      schema: Schema = both
  ): NestedLoopJoinOp = NestedLoopJoinOp(
    BatchesOp(left, Seq(rows(nl))),
    BatchesOp(right, Seq(rows(nr))),
    cond,
    kind,
    schema
  )

  private val lColumn = ColRef(0, PType.Int64, "l")
  private val rColumn = ColRef(1, PType.Int64, "r")
  private val equal   = Some(Compare(CmpOp.Eq, lColumn, rColumn))

  private def drain(op: Operator): (Long, Int) =
    var total = 0L
    var max   = 0
    var b     = op.next()
    while b != null do
      total += b.size
      max = math.max(max, b.size)
      b = op.next()
    (total, max)

  test("should emit a cross join in bounded batches") {
    val (total, max) = drain(join(3000, 2000, None, JoinKind.Cross))
    total shouldBe 6000000L
    (max <= NestedLoopProbe.OutputRows + NestedLoopProbe.ChunkPairs) shouldBe true
  }

  test("should emit all pairs of a probe batch at once without bound_nested_loops") {
    // Just past the bound: one batch of millions of pairs is too much for the Native test heap
    drain(join(1000, 600, None, JoinKind.Cross).withBoundedOutput(false)) shouldBe (600000L, 600000)
    (600000 > NestedLoopProbe.OutputRows + NestedLoopProbe.ChunkPairs) shouldBe true
  }

  test("should split one probe row's pairs with a large build") {
    val (total, max) = drain(join(20, 200000, None, JoinKind.Cross))
    total shouldBe 4000000L
    (max <= NestedLoopProbe.OutputRows + NestedLoopProbe.ChunkPairs) shouldBe true
  }

  test("should emit a small cross join as one batch in probe order") {
    val op = join(2, 3, None, JoinKind.Cross)
    val b  = op.next()
    (0 until b.size).map(i => (b.columns(0).get(i), b.columns(1).get(i))) shouldBe (
      for
        l <- 0 until 2;
        r <- 0 until 3
      yield (l.toLong, r.toLong)
    )
    op.next() shouldBe null
  }

  // 3000 probe rows and 2000 build rows equal on 2000 values, joined in many chunks
  for (kind, cond, schema, expected) <- Seq(
      (JoinKind.Inner, equal, both, 2000L),
      (JoinKind.Left, equal, both, 3000L),
      (JoinKind.Right, equal, both, 2000L),
      (JoinKind.Full, equal, both, 3000L),
      (JoinKind.Semi, equal, left, 2000L),
      (JoinKind.Anti, equal, left, 1000L),
      (JoinKind.Semi, None, left, 3000L),
      (JoinKind.Anti, None, left, 0L)
    )
  do
    test(s"should join ${kind} ${cond.map(_.display).getOrElse("without a condition")}") {
      drain(join(3000, 2000, cond, kind, schema))._1 shouldBe expected
    }

  for (kind, schema, expected) <- Seq(
      (JoinKind.Inner, both, 0L),
      (JoinKind.Left, both, 10L),
      (JoinKind.Full, both, 10L),
      (JoinKind.Semi, left, 0L),
      (JoinKind.Anti, left, 10L)
    )
  do
    test(s"should join ${kind} with an empty build") {
      drain(join(10, 0, equal, kind, schema))._1 shouldBe expected
    }

  test("should emit unmatched build rows of right and full joins") {
    drain(join(2000, 3000, equal, JoinKind.Right))._1 shouldBe 3000L
    drain(join(2500, 3000, equal, JoinKind.Full))._1 shouldBe 3000L
  }

end NestedLoopJoinTest
