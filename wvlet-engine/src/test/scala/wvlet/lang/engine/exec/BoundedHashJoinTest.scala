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

/**
  * Hash joins emit the pairs of a probe batch in bounded batches (`bound_hash_joins`): a batch
  * holding every pair took TPC-DS q72 out of a 12 GB heap in VerificationModesTest
  */
class BoundedHashJoinTest extends UniTest:
  private val left  = Schema(IndexedSeq(Field("lk", PType.Int64), Field("l", PType.Int64)))
  private val right = Schema(IndexedSeq(Field("rk", PType.Int64), Field("r", PType.Int64)))
  private val both  = Schema(left.fields ++ right.fields)

  private def rows(n: Int, key: Int => Long): Batch = Batch(
    Array[Vec](
      LongVec(PType.Int64, Array.tabulate(n)(key), null),
      LongVec(PType.Int64, Array.tabulate(n)(_.toLong), null)
    ),
    n
  )

  // Probe batches have fewer rows than this, which bounds the output batches
  private val maxPairs = 500

  // Keys 0-9 match 2 build rows each, key 10 matches 700, more than fit in a batch; the other probe
  // keys match none, and build key 11 is never probed
  private val buildRows              = 20 + 700 + 10
  private def buildKey(i: Int): Long =
    if i < 20 then
      i % 10
    else if i < 720 then
      10
    else
      11

  // The build rows emitted once the probe ends are one batch
  private def bound(kind: JoinKind): Int =
    if kind.tracksBuildMatches then
      math.max(maxPairs, buildRows)
    else
      maxPairs

  private def probeKey(i: Int): Long =
    i % 13 match
      case 11 | 12 =>
        -1L
      case k =>
        k.toLong

  private val probeRows = 400

  private def join(
      kind: JoinKind,
      residual: Option[VExpr],
      late: Boolean,
      probe: Seq[Batch] = Seq(rows(probeRows, probeKey), rows(probeRows, i => probeKey(i + 5)))
  ): HashJoinOp =
    val schema =
      if kind.outputsProbeOnly then
        left
      else if kind.outputsBuildOnly then
        right
      else
        both
    val j = HashJoinOp(
      BatchesOp(left, probe),
      BatchesOp(right, Seq(rows(buildRows, buildKey))),
      IndexedSeq(ColRef(0, PType.Int64, "lk")),
      IndexedSeq(ColRef(0, PType.Int64, "rk")),
      kind,
      residual,
      schema
    ).withLateGather(late)
    j.outputRows = maxPairs
    j

  /** A fingerprint of the rows in their order, how many there are, and the size of each batch */
  private def drain(op: Operator): (Long, Long, Seq[Int]) =
    var hash  = 17L
    var total = 0L
    val sizes = Seq.newBuilder[Int]
    var b     = op.next()
    while b != null do
      sizes += b.size
      total += b.size
      val columns = b.columns
      var i       = 0
      while i < b.size do
        columns.foreach { c =>
          val x =
            c.get(i) match
              case null =>
                -7L
              case v: Long =>
                v
          hash = hash * 1000003L + x
        }
        i += 1
      b = op.next()
    op.close()
    (hash, total, sizes.result())

  // Drops most pairs, and every pair of some probe rows
  private val residual = Compare(CmpOp.Lt, ColRef(1, PType.Int64, "l"), ColRef(3, PType.Int64, "r"))

  for
    kind <- Seq(
      JoinKind.Inner,
      JoinKind.Left,
      JoinKind.Right,
      JoinKind.Full,
      JoinKind.Semi,
      JoinKind.Anti,
      JoinKind.RightSemi,
      JoinKind.RightAnti
    )
    cond <- Seq(None, Some(residual))
    late <- Seq(true, false)
  do
    test(s"should join ${kind}${cond.map(_ => " with a residual").getOrElse("")}, late=${late}") {
      val (expected, count, whole)     = drain(join(kind, cond, late).withBoundedOutput(false))
      val (actual, actualCount, sizes) = drain(join(kind, cond, late))
      (count > 0) shouldBe true
      // The same rows in the same order
      (actual, actualCount) shouldBe (expected, count)
      (sizes.max <= bound(kind)) shouldBe true
      if !kind.outputsProbeOnly && !kind.outputsBuildOnly then
        // The residual is checked on a step's pairs, so it leaves smaller batches
        (cond.nonEmpty || whole.max > maxPairs) shouldBe true
        (sizes.size > 2) shouldBe true
    }

  for kind <- Seq(JoinKind.Right, JoinKind.Full, JoinKind.RightAnti) do
    test(s"should join ${kind} in parts sharing a build") {
      def parts(bounded: Boolean) =
        val template = join(kind, None, late = true, Nil).withBoundedOutput(bounded)
        val probes   = Seq(rows(probeRows, probeKey), rows(probeRows, i => probeKey(i + 5)))
        val ops      = probes.map(p => template.withLeft(BatchesOp(left, Seq(p)), OuterMode.Part))
        (ops :+ template.withLeft(BatchesOp(left, Nil), OuterMode.Tail)).map(drain)
      val expected = parts(false)
      val actual   = parts(true)
      actual.map(x => (x._1, x._2)) shouldBe expected.map(x => (x._1, x._2))
      (actual.last._2 > 0) shouldBe true
      (actual.flatMap(_._3).max <= bound(kind)) shouldBe true
    }

  for
    kind <- Seq(JoinKind.RightSemi, JoinKind.RightAnti)
    cond <- Seq(None, Some(residual))
  do
    test(s"should emit the same ${kind} rows when it marks each key once, residual=${cond.size}") {
      val expected = drain(join(kind, cond, late = true).withMarkKeysOnce(false))
      (expected._2 > 0) shouldBe true
      drain(join(kind, cond, late = true)) shouldBe expected
    }

  test("should mark the build rows of a key once, however many probe rows have it") {
    // Rows 0, 2, 4 share a key, as do 1 and 3; row 5's key is never probed
    val chain  = Array(2, 3, 4, -1, -1, -1)
    val marked = new Array[Boolean](6)
    HashJoinOp.markKeys(Array(0, -1, 0, 1, 0, 1), marked, chain) shouldBe 5
    marked.toSeq shouldBe Seq(true, true, true, true, true, false)
    HashJoinOp.markKeys(Array(1, 0), marked, chain) shouldBe 0
    // Unique keys have no chain
    HashJoinOp.markKeys(Array(5, 5), marked, null) shouldBe 1
  }

  test("should mark the excluded build rows of every step") {
    // Excludes the build rows matched by the probe rows of the late steps
    def semi(bounded: Boolean) =
      val j = HashJoinOp(
        BatchesOp(left, Seq(rows(300, _ => 1L))),
        BatchesOp(right, Seq(rows(300, _ => 1L))),
        IndexedSeq(ColRef(0, PType.Int64, "lk")),
        IndexedSeq(ColRef(0, PType.Int64, "rk")),
        JoinKind.RightSemi,
        None,
        right,
        exclude = Some(
          Compare(
            CmpOp.Gt,
            ColRef(1, PType.Int64, "l"),
            Arith(ArithOp.Add, ColRef(3, PType.Int64, "r"), Const(150L, PType.Int64), PType.Int64)
          )
        )
      ).withBoundedOutput(bounded)
      j.outputRows = maxPairs
      j
    val (hash, count, _) = drain(semi(false))
    // l goes up to 299: the build rows below 149 are excluded
    count shouldBe 151L
    val bounded = drain(semi(true))
    (bounded._1, bounded._2) shouldBe (hash, count)
  }

  test("should emit a LEFT join's unmatched rows apart when they don't fit with the last pairs") {
    // 2000 rows make 2000 * 131 = 262000 pairs, 144 less than the bound, before 200 unmatched rows
    val probe = Seq(
      rows(
        2200,
        i =>
          if i < 2000 then
            1L
          else
            -1L
      )
    )
    val op = HashJoinOp(
      BatchesOp(left, probe),
      BatchesOp(right, Seq(rows(131, _ => 1L))),
      IndexedSeq(ColRef(0, PType.Int64, "lk")),
      IndexedSeq(ColRef(0, PType.Int64, "rk")),
      JoinKind.Left,
      None,
      both
    )
    drain(op)._3 shouldBe Seq(262000, 200)
  }

  test("should emit a probe batch's pairs at once up to its size") {
    val n = HashJoinProbe.OutputRows + 1000
    // Two matches for a few rows, none for others: as many pairs as probe rows
    val probe = Seq(
      rows(
        n,
        i =>
          if i < n / 2 then
            1L
          else
            -1L
      )
    )
    val op = HashJoinOp(
      BatchesOp(left, probe),
      BatchesOp(right, Seq(rows(2, _ => 1L))),
      IndexedSeq(ColRef(0, PType.Int64, "lk")),
      IndexedSeq(ColRef(0, PType.Int64, "rk")),
      JoinKind.Inner,
      None,
      both
    )
    drain(op)._3 shouldBe Seq(n)
  }

end BoundedHashJoinTest
