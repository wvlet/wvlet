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

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.catalog.ScanSplits
import wvlet.lang.engine.catalog.TableSource
import wvlet.lang.engine.expr.*
import wvlet.lang.engine.vector.*
import wvlet.uni.test.UniTest

import scala.util.Random

/** A merge join over sorted inputs gives the rows a hash join gives, for every kind it runs */
class MergeJoinOpTest extends UniTest:

  private val kinds = Seq(
    JoinKind.Inner,
    JoinKind.Left,
    JoinKind.Right,
    JoinKind.Full,
    JoinKind.Semi,
    JoinKind.Anti
  )

  private def schema(p: String) = Schema(
    IndexedSeq(
      Field(s"${p}k", PType.Int64),
      Field(s"${p}k2", PType.Int32),
      Field(s"${p}v", PType.Int64)
    )
  )

  /** Rows (k, k2, v) sorted by k with NULL keys mixed in, split into batches of random sizes */
  private def input(rnd: Random, p: String, rows: Int, keys: Int, nulls: Double): BatchesOp =
    val ks      = Array.fill(rows)(rnd.nextInt(keys).toLong).sorted
    val isNull  = Array.tabulate(rows)(_ => rnd.nextDouble() < nulls)
    val k2      = Array.fill(rows)(rnd.nextInt(3))
    val v       = Array.tabulate(rows)(i => i.toLong)
    val cuts    = (0 +: (1 until rows).filter(_ => rnd.nextInt(6) == 0) :+ rows).distinct
    val batches =
      cuts
        .sliding(2)
        .collect {
          case Seq(a, b) if b > a =>
            Batch(
              Array(
                LongVec(PType.Int64, ks.slice(a, b), isNull.slice(a, b)),
                IntVec(PType.Int32, k2.slice(a, b), null),
                LongVec(PType.Int64, v.slice(a, b), null)
              ),
              b - a
            )
        }
        .toSeq
    BatchesOp(schema(p), batches)

  private def rows(op: Operator): Seq[String] =
    try
      op.drain()
        .flatMap(b => (0 until b.size).map(i => b.columns.map(_.get(i)).mkString(",")))
        .sorted
    finally op.close()

  private def outSchema(l: Operator, r: Operator, kind: JoinKind): Schema =
    if kind.outputsProbeOnly then
      l.schema
    else
      l.schema ++ r.schema

  private def check(seed: Int, twoKeys: Boolean, withResidual: Boolean): Unit =
    val rnd                   = Random(seed)
    val lrows                 = rnd.nextInt(300)
    val rrows                 = rnd.nextInt(300)
    val keys                  = 1 + rnd.nextInt(60)
    def l                     = input(Random(seed * 31 + 1), "l_", lrows, keys, 0.1)
    def r                     = input(Random(seed * 31 + 2), "r_", rrows, keys, 0.1)
    val lk: IndexedSeq[VExpr] =
      ColRef(0, PType.Int64, "l_k") +: (
        if twoKeys then
          IndexedSeq(ColRef(1, PType.Int32, "l_k2"))
        else
          Nil
      ).toIndexedSeq
    val rk: IndexedSeq[VExpr] =
      ColRef(0, PType.Int64, "r_k") +: (
        if twoKeys then
          IndexedSeq(ColRef(1, PType.Int32, "r_k2"))
        else
          Nil
      ).toIndexedSeq
    // l_v < r_v over left ++ right
    val residual =
      Option.when(withResidual)(
        Compare(CmpOp.Lt, ColRef(2, PType.Int64, "l_v"), ColRef(5, PType.Int64, "r_v"))
      )
    kinds.foreach { kind =>
      val s0     = outSchema(l, r, kind)
      val merged = rows(MergeJoinOp(l, r, lk, rk, kind, residual, s0))
      val hashed = rows(HashJoinOp(l, r, lk, rk, kind, residual, s0))
      if merged != hashed then
        fail(
          s"seed ${seed} ${kind} twoKeys=${twoKeys} residual=${withResidual}: ${merged
              .size} rows vs ${hashed.size}"
        )
    }

  end check

  test("should give a hash join's rows for every kind over sorted inputs") {
    (0 until 60).foreach(seed => check(seed, twoKeys = false, withResidual = false))
  }

  test("should check the other keys and the residual per pair") {
    (0 until 60).foreach { seed =>
      check(seed, twoKeys = true, withResidual = false)
      check(seed, twoKeys = false, withResidual = true)
      check(seed, twoKeys = true, withResidual = true)
    }
  }

  test("should join runs longer than an output batch") {
    val n               = 1200
    def side(p: String) = BatchesOp(
      schema(p),
      Seq(
        Batch(
          Array(
            LongVec(PType.Int64, Array.fill(n)(7L), null),
            IntVec(PType.Int32, Array.fill(n)(0), null),
            LongVec(PType.Int64, Array.tabulate(n)(_.toLong), null)
          ),
          n
        )
      )
    )
    val k: IndexedSeq[VExpr] = IndexedSeq(ColRef(0, PType.Int64, "k"))
    val op                   = MergeJoinOp(
      side("l_"),
      side("r_"),
      k,
      k,
      JoinKind.Inner,
      None,
      schema("l_") ++ schema("r_")
    )
    // Pairs come out an output batch at a time, not queued for the whole run
    val sizes =
      try Iterator.continually(op.next()).takeWhile(_ != null).map(_.size).toSeq
      finally op.close()
    sizes.sum.toLong shouldBe n.toLong * n
    sizes.forall(_ <= MergeJoinOp.OutputRows) shouldBe true
  }

  test("should fail on an input out of order") {
    val s                        = schema("l_")
    def batch(keys: Array[Long]) = Batch(
      Array(
        LongVec(PType.Int64, keys, null),
        IntVec(PType.Int32, new Array[Int](keys.length), null),
        LongVec(PType.Int64, keys, null)
      ),
      keys.length
    )
    val k: IndexedSeq[VExpr]                          = IndexedSeq(ColRef(0, PType.Int64, "k"))
    def failure(l: Seq[Batch], r: Seq[Batch]): String =
      val e = intercept[WvletLangException] {
        rows(
          MergeJoinOp(
            BatchesOp(s, l),
            BatchesOp(schema("r_"), r),
            k,
            k,
            JoinKind.Inner,
            None,
            s ++ schema("r_")
          )
        )
      }
      e.statusCode shouldBe StatusCode.UNEXPECTED_STATE
      e.getMessage
    failure(
      Seq(batch(Array(1L, 2L)), batch(Array(3L, 1L))),
      Seq(batch(Array(1L, 2L, 3L)))
    ) shouldContain "not sorted on"
    // Each batch is sorted, but not the two together
    val apart = Seq(batch(Array(1L, 5L)), batch(Array(2L, 6L)))
    val other = Seq(batch(Array(1L, 2L, 6L)))
    failure(apart, other) shouldContain "The left input"
    failure(apart, other) shouldContain "2 after 5"
    failure(other, apart) shouldContain "The right input"
    failure(other, apart) shouldContain "2 after 5"
  }

  private class PartsSource(p: String, parts: => ScanSplits) extends TableSource:
    def name: String                                            = p
    def schema: Schema                                          = MergeJoinOpTest.this.schema(p)
    def scan(spec: ScanSpec): Iterator[Batch]                   = Iterator.empty
    override def canSplit: Boolean                              = true
    override def scanSplits(spec: ScanSpec): Option[ScanSplits] = Some(parts)

  private def inRanges(l: TableSource, r: TableSource): ParallelMergeJoinOp =
    def scan(s: TableSource) = ScanOp(s, s.schema, None, None)
    val k: IndexedSeq[VExpr] = IndexedSeq(ColRef(0, PType.Int64, "k"))
    val out                  = l.schema ++ r.schema
    ParallelMergeJoinOp(
      MergeJoinOp(scan(l), scan(r), k, k, JoinKind.Inner, None, out),
      MorselOp.Segment(scan(l), x => x),
      "l_k",
      MorselOp.Segment(scan(r), x => x),
      "r_k",
      IndexedSeq(50L),
      TaskRunner.Sequential
    )

  // Keys 0 until 100, whose columns aren't gathered yet
  private def deferred: Batch =
    val ids = Array.tabulate(100)(_.toLong)
    Batch(
      Array(
        LongVec(PType.Int64, ids, null),
        IntVec(PType.Int32, new Array[Int](100), null),
        LongVec(PType.Int64, ids, null)
      ),
      100
    ).take(Array.tabulate(100)(identity), 100)

  test("should gather a part that several key ranges read before they share it") {
    val (l, r) = (deferred, deferred)
    l.isDeferred shouldBe true
    def source(p: String, b: Batch) = PartsSource(
      p,
      ScanSplits(IndexedSeq(() => Iterator.single(b)), () => ())
    )
    rows(inRanges(source("l_", l), source("r_", r))).size shouldBe 100
    Seq(l, r).map(_.isDeferred) shouldBe Seq(false, false)
  }

  test("should close the parts of the left input when those of the right one fail to open") {
    var closed = 0
    val op     = inRanges(
      PartsSource("l_", ScanSplits(IndexedSeq(() => Iterator.empty), () => closed += 1)),
      PartsSource("r_", throw IllegalStateException("the scan failed"))
    )
    intercept[IllegalStateException] {
      try op.drain()
      finally op.close()
    }
    closed shouldBe 1
  }

end MergeJoinOpTest
