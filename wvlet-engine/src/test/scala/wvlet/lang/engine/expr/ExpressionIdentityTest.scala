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

import wvlet.lang.engine.exec.SortKey
import wvlet.lang.engine.exec.WindowCall
import wvlet.lang.engine.vector.*
import wvlet.uni.test.UniTest

/** Expressions with the same [[VExpr.sig]] have the same values */
class ExpressionIdentityTest extends UniTest:
  private val columns: IndexedSeq[(PType, Seq[Any])] = IndexedSeq(
    PType.Str       -> Seq("2024-03-15 10:20:30", "Clerk#0001", "aXbXc 12"),
    PType.Date      -> Seq(19797, 9131, 10000),
    PType.Timestamp -> Seq(1710498030123456L, 800000000000000L, 1000000000000000L),
    PType.Int64     -> Seq(5L, 17L, 12L),
    PType.Float64   -> Seq(1.2345, 22.5, 3.75),
    PType.AnyT      -> Seq(Seq(3L, 1L, 2L), Seq(1L), Seq(9L, 8L, 7L))
  )

  private val batch = Batch(columns.map((t, vs) => Vec.fromValues(t, vs)).toArray, 3)

  private def col(i: Int): VExpr = ColRef(i, columns(i)._1, s"c${i}")

  private val constants: Seq[Seq[Const]] = Seq(
    Seq("year", "month", "day", "i", "g", "%Y", "%m", "desc", "asc").map(Const(_, PType.Str)),
    Seq(0L, 1L, 2L).map(Const(_, PType.Int64)),
    Seq(true, false).map(Const(_, PType.Bool))
  )

  // Functions without a value per call, or whose results grow with their arguments
  private val skipped =
    Set(
      "random",
      "uuid",
      "now",
      "range",
      "generate_series",
      "sequence",
      "repeat",
      "lpad",
      "rpad",
      "space",
      "factorial",
      "list_resize",
      "array_resize"
    ) ++ ScalarFunctions.volatileFunctions

  private def bind(name: String, args: Seq[VExpr]): Option[VExpr] =
    try
      ScalarFunctions.lookup(name, args)
    catch
      case _: Exception =>
        None

  private def values(e: VExpr): Option[Seq[String]] =
    try
      val v = e.eval(batch)
      Some((0 until batch.size).map(i => String.valueOf(v.get(i))))
    catch
      case _: Exception =>
        None

  test("give every function's constant arguments a place in the signature") {
    val collisions =
      for
        name  <- ScalarFunctions.names.toSeq.sorted.filterNot(skipped)
        arity <- 1 to 3
        pos   <- 0 until arity
        a     <- columns.indices
        b     <-
          if arity == 3 then
            Seq(1, 3, 5)
          else
            Seq(0)
        cs        <- constants
        (sig, es) <-
          cs.flatMap { c =>
              val others = Iterator(col(a), col(b))
              bind(
                name,
                (0 until arity).map(i =>
                  if i == pos then
                    c
                  else
                    others.next()
                )
              ).map(c -> _)
            }
            .groupBy(_._2.sig)
            .toSeq
        if es.size > 1
        results = es.flatMap((_, e) => values(e)).distinct
        if results.size > 1
      yield s"${name}: ${sig} gives ${results.take(2).mkString(" and ")}"
    collisions.distinct.take(5) shouldBe Nil
    // Bound twice, an expression has the same signature
    def round = bind("round", Seq(col(4), Const(1, PType.Int32))).get
    round.sig shouldBe round.sig
    val part            = Const("month", PType.Str)
    def trunc(c: Const) = bind("date_trunc", Seq(c, col(1))).get
    trunc(part) shouldBe trunc(Const("month", PType.Str))
    trunc(part) == trunc(Const("year", PType.Str)) shouldBe false
  }

  test("tell casts and window calls apart by their options") {
    CastExpr(col(0), PType.Int64).sig == CastExpr(col(0), PType.Int64, tryCast = true).sig shouldBe
      false
    def call(nullsFirst: Boolean, ignoreNulls: Boolean) =
      WindowCall(
        "first_value",
        Seq(col(3)),
        Nil,
        Seq(SortKey(col(4), ascending = true, nullsFirst)),
        None,
        ignoreNulls,
        PType.Int64
      ).sig
    val sigs =
      for
        n <- Seq(true, false)
        i <- Seq(true, false)
      yield call(n, i)
    sigs.distinct.size shouldBe 4
  }

  test("write keys that differ for different values") {
    KeyedFn.textOf(Seq("a,b")) == KeyedFn.textOf(Seq("a", "b")) shouldBe false
    KeyedFn.textOf(Seq("null")) == KeyedFn.textOf(Seq(null)) shouldBe false
    KeyedFn.textOf(Some("x")) shouldBe KeyedFn.textOf(Some("x"))
    KeyedFn("a", "b")(_ => 1).key == KeyedFn("a,b")(_ => 1).key shouldBe false
  }

end ExpressionIdentityTest
