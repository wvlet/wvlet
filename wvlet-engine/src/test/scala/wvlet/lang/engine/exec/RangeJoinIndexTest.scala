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

import wvlet.lang.api.WvletLangException
import wvlet.lang.engine.expr.*
import wvlet.lang.engine.vector.*
import wvlet.uni.test.UniTest

import scala.util.Random

/**
  * Nested-loop joins that find their pairs by the inequalities of the condition
  * (`range_join_index`): the same rows in the same order as testing every pair
  */
class RangeJoinIndexTest extends UniTest:
  private val lw = 3

  private def schemaOf(t: PType, side: String) = Schema(
    IndexedSeq(Field(s"${side}a", t), Field(s"${side}b", t), Field(s"${side}id", PType.Int64))
  )

  private def doubles(r: Random): Double =
    r.nextInt(12) match
      case 0 =>
        Double.NaN
      case 1 =>
        -0.0
      case 2 =>
        0.0
      case 3 =>
        Double.NegativeInfinity
      case _ =>
        (r.nextInt(40) - 20) / 4.0

  private def longs(r: Random): Long =
    r.nextInt(20) match
      case 0 =>
        Long.MinValue
      case 1 =>
        Long.MaxValue
      case _ =>
        r.nextInt(60).toLong - 30

  private def vec(t: PType, r: Random, n: Int): Vec =
    val nulls =
      if r.nextBoolean() then
        Array.fill(n)(r.nextInt(6) == 0)
      else
        null
    t match
      case PType.Float64 =>
        DoubleVec(Array.fill(n)(doubles(r)), nulls)
      case PType.Int32 | PType.Date =>
        IntVec(t, Array.fill(n)(r.nextInt(60) - 30), nulls)
      case _ =>
        LongVec(t, Array.fill(n)(longs(r)), nulls)

  private def rows(t: PType, r: Random, n: Int): Batch = Batch(
    Array[Vec](vec(t, r, n), vec(t, r, n), LongVec(PType.Int64, Array.tabulate(n)(_.toLong), null)),
    n
  )

  private def join(
      t: PType,
      probe: Seq[Batch],
      build: Batch,
      cond: VExpr,
      kind: JoinKind
  ): NestedLoopJoinOp =
    val l = schemaOf(t, "l")
    val r = schemaOf(t, "r")
    NestedLoopJoinOp(
      BatchesOp(l, probe),
      BatchesOp(r, Seq(build)),
      Some(cond),
      kind,
      if kind.outputsProbeOnly then
        l
      else
        Schema(l.fields ++ r.fields)
    )

  private def drain(op: Operator): Seq[String] =
    Iterator
      .continually(op.next())
      .takeWhile(_ != null)
      .flatMap(b => (0 until b.size).map(i => b.columns.map(_.get(i)).mkString("|")))
      .toSeq

  private val kinds = Seq(
    JoinKind.Inner,
    JoinKind.Left,
    JoinKind.Right,
    JoinKind.Full,
    JoinKind.Semi,
    JoinKind.Anti
  )

  for t <- Seq(
      PType.Int32,
      PType.Int64,
      PType.Float64,
      PType.Date,
      PType.Timestamp,
      PType.Decimal(12, 2)
    )
  do
    test(s"should join ${t} columns as testing every pair does") {
      val la  = ColRef(0, t, "la")
      val lb  = ColRef(1, t, "lb")
      val ra  = ColRef(lw, t, "ra")
      val rb  = ColRef(lw + 1, t, "rb")
      val ops = IndexedSeq(CmpOp.Lt, CmpOp.Le, CmpOp.Gt, CmpOp.Ge)
      (1 to 60).foreach { seed =>
        val r                                       = Random(seed)
        def pick(): Expr                            = ops(r.nextInt(4)) -> r.nextBoolean()
        def cmp(e: Expr, l: VExpr, x: VExpr): VExpr =
          if e._2 then
            Compare(e._1, l, x)
          else
            Compare(e._1, x, l)
        val cond: VExpr =
          seed % 6 match
            case 0 =>
              cmp(pick(), la, ra)
            case 1 =>
              // A point in the build's interval, and an interval over the build's points
              AndExpr(Compare(CmpOp.Ge, la, ra), Compare(CmpOp.Lt, la, rb))
            case 2 =>
              BetweenExpr(ra, la, lb, t, t, negate = false)
            case 3 =>
              AndExpr(AndExpr(Compare(CmpOp.Ne, la, rb), cmp(pick(), la, ra)), cmp(pick(), lb, rb))
            case _ =>
              AndExpr(cmp(pick(), la, ra), cmp(pick(), lb, rb))
        val probe = Seq.fill(3)(rows(t, r, r.nextInt(80)))
        val build = rows(t, r, Seq(0, 5, 8, 9, 64, 65, 300)(r.nextInt(7)))
        kinds.foreach { kind =>
          val on  = join(t, probe, build, cond, kind)
          val off = join(t, probe, build, cond, kind).withRangeIndex(false)
          on.explain() shouldContain "range_index="
          off.explain().contains("range_index=") shouldBe false
          drain(on) shouldBe drain(off)
        }
      }
    }

  end for

  // The rows, or the error of a value out of range
  private def outcome(op: Operator): Either[String, Seq[String]] =
    try
      Right(drain(op))
    catch
      case e: WvletLangException =>
        Left(e.statusCode.name)
      case e: ArithmeticException =>
        Left(e.getClass.getName)

  test("should join by computed bounds as testing every pair does") {
    val t             = PType.Int64
    val (la, lb, lid) = (ColRef(0, t, "la"), ColRef(1, t, "lb"), ColRef(2, t, "lid"))
    val (ra, rb, rid) = (ColRef(lw, t, "ra"), ColRef(lw + 1, t, "rb"), ColRef(lw + 2, t, "rid"))
    def plus(e: VExpr, n: Long): VExpr = Arith(ArithOp.Add, e, Const(n, t), t)
    var (joined, failed)               = (0, 0)
    (1 to 120).foreach { seed =>
      val r                 = Random(seed)
      val by                = r.nextInt(20) - 10L
      val conds: Seq[VExpr] = Seq(
        AndExpr(Compare(CmpOp.Ge, la, ra), Compare(CmpOp.Lt, la, plus(ra, by.abs))),
        AndExpr(Compare(CmpOp.Ge, plus(la, by), ra), Compare(CmpOp.Lt, lb, rb)),
        BetweenExpr(la, plus(ra, -5), plus(rb, 5), t, t, negate = false),
        // A test that keeps an overflowing bound from being computed for some pairs
        AndExpr(Compare(CmpOp.Ne, lid, rid), Compare(CmpOp.Gt, la, plus(ra, by))),
        // A computed comparison between the two bounds
        AndExpr(
          AndExpr(Compare(CmpOp.Ge, la, ra), Compare(CmpOp.Gt, la, plus(rb, by))),
          Compare(CmpOp.Lt, lb, plus(rb, 3))
        )
      )
      val cond = conds(seed % conds.size)
      // Without the extreme values that overflow, in most cases
      def small(b: Batch): Batch =
        if seed % 4 == 0 then
          b
        else
          Batch(
            b.columns
              .map {
                case v: LongVec =>
                  LongVec(v.ptype, v.values.map(_ % 1000), v.nulls)
                case v =>
                  v
              },
            b.size
          )
      val probe = Seq.fill(3)(small(rows(t, r, r.nextInt(80))))
      val build = small(rows(t, r, Seq(5, 9, 64, 300)(r.nextInt(4))))
      kinds.foreach { kind =>
        val on = join(t, probe, build, cond, kind)
        on.explain() shouldContain "range_index="
        val expected = outcome(join(t, probe, build, cond, kind).withRangeIndex(false))
        outcome(on) shouldBe expected
        outcome(join(t, probe, build, cond, kind).withComputedBounds(false)) shouldBe expected
        if expected.isRight then
          joined += 1
        else
          failed += 1
      }
    }
    (joined > 300) shouldBe true
    (failed > 20) shouldBe true
  }

  private type Expr = (CmpOp, Boolean)

  private val a = ColRef(0, PType.Int64, "a")
  private val b = ColRef(lw, PType.Int64, "b")
  private val c = ColRef(lw + 1, PType.Int64, "c")

  test("should use only inequalities between the inputs that no failing test precedes") {
    def bounds(e: VExpr) = RangeJoinIndex.boundsOf(e, lw).map(_.compare.display)
    val ge               = Compare(CmpOp.Ge, a, b)
    val lt               = Compare(CmpOp.Lt, a, c)
    bounds(AndExpr(ge, lt)) shouldBe Seq("(#0>=#3)", "(#0<#4)")
    // The second bound is one of the other direction where there is one
    bounds(AndExpr(AndExpr(ge, Compare(CmpOp.Gt, a, c)), lt)) shouldBe Seq("(#0>=#3)", "(#0<#4)")
    bounds(OrExpr(ge, lt)) shouldBe Nil
    bounds(NotExpr(ge)) shouldBe Nil
    bounds(Compare(CmpOp.Eq, a, b)) shouldBe Nil
    bounds(Compare(CmpOp.Lt, b, c)) shouldBe Nil
    // An overflow of b + c would fail the query on any pair
    val sum = Arith(ArithOp.Add, b, c, PType.Int64)
    bounds(AndExpr(Compare(CmpOp.Lt, a, sum), ge)) shouldBe Nil
    bounds(AndExpr(ge, Compare(CmpOp.Lt, a, sum))) shouldBe Seq("(#0>=#3)")
    // Computed first, it would fail before any pair is tested
    def computed(e: VExpr) = RangeJoinIndex.boundsOf(e, lw, computed = true).map(_.compare.display)
    val ltSum              = Compare(CmpOp.Lt, a, sum)
    computed(AndExpr(ltSum, ge)) shouldBe Seq("(#0<(#3+#4))", "(#0>=#3)")
    computed(AndExpr(ge, ltSum)) shouldBe Seq("(#0>=#3)", "(#0<(#3+#4))")
    // One between the two bounds isn't computed, so the second bound can't skip its pairs
    computed(AndExpr(AndExpr(ge, Compare(CmpOp.Gt, a, sum)), lt)) shouldBe Seq("(#0>=#3)")
    // A comparison within one input or over both isn't a bound
    computed(AndExpr(Compare(CmpOp.Lt, b, sum), ge)) shouldBe Nil
    val both = Arith(ArithOp.Add, a, b, PType.Int64)
    computed(AndExpr(Compare(CmpOp.Lt, a, both), ge)) shouldBe Nil
    val ne = Compare(CmpOp.Ne, a, b)
    RangeJoinIndex.searchedBy(List(ne, ltSum, ge, ne), lw, computed = true) shouldBe
      RangeJoinIndex.Searched(Set(0, 1, 2), canThrow = true)
    // The conjuncts a filter above the join doesn't have to test again
    RangeJoinIndex.searchedBy(List(Compare(CmpOp.Ne, a, b), ge, lt), lw) shouldBe
      RangeJoinIndex.Searched(Set(1, 2), canThrow = false)
  }

  test("should find few candidates for points in intervals") {
    val n     = 20000
    val start = Array.tabulate(n)(i => ((i * 7919L) % n) * 10)
    val build = Batch(
      Array[Vec](
        LongVec(PType.Int64, start, null),
        LongVec(PType.Int64, start.map(_ + 25), null),
        LongVec(PType.Int64, start, null)
      ),
      n
    )
    val index = RangeJoinIndex
      .of(
        build,
        RangeJoinIndex.boundsOf(AndExpr(Compare(CmpOp.Ge, a, b), Compare(CmpOp.Lt, a, c)), lw)
      )
      .get
      .newSearch(MemoryContext.NoOp)
    // 100005 lies in [99980, 100005], [99990, 100015], and [100000, 100025]
    // The code of a bound on build rows above the probe value is its complement
    index.find(100005L, ~100005L) shouldBe 3
    index.candidates.take(3).map(start(_)).toSet shouldBe Set(99980L, 99990L, 100000L)
    index.find(-1L, ~(-1L)) shouldBe 0
    index.find(Long.MaxValue, ~Long.MaxValue) shouldBe 0
  }

  test("should search by the bounds before one that throws") {
    val sum  = Arith(ArithOp.Add, b, Const(25L, PType.Int64), PType.Int64)
    val cond = AndExpr(Compare(CmpOp.Ge, a, b), Compare(CmpOp.Lt, a, sum))
    val lo   = Array.tabulate(100)(_ * 10L)
    lo(99) = Long.MaxValue
    val build  = Batch(Array[Vec](LongVec(PType.Int64, lo, null)), 100)
    val bounds = RangeJoinIndex.boundsOf(cond, lw, computed = true)
    bounds.size shouldBe 2
    val search = RangeJoinIndex.of(build, bounds).get.newSearch(MemoryContext.NoOp)
    search.bounds.size shouldBe 1
    search.find(45L, 45L) shouldBe 5
  }

  test("should make an index once enough rows probe it") {
    val r      = Random(1)
    val build  = rows(PType.Int64, r, 100)
    val bounds = RangeJoinIndex.boundsOf(Compare(CmpOp.Ge, a, b), lw)
    val index  = LazyRangeIndex(build, bounds, MemoryContext.NoOp)
    index.searchFor(RangeJoinIndex.MinProbeRows - 1) shouldBe null
    (index.searchFor(1) != null) shouldBe true
    (index.searchFor(1) != null) shouldBe true
    LazyRangeIndex(rows(PType.Int64, r, 7), bounds, MemoryContext.NoOp).searchFor(1000) shouldBe
      null
  }

end RangeJoinIndexTest
