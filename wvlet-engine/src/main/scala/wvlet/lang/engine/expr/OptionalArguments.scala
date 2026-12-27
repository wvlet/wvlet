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

import wvlet.lang.api.StatusCode
import wvlet.lang.engine.exec.ArgumentRules
import wvlet.lang.engine.vector.*

import java.math.BigDecimal as JBigDecimal
import java.math.RoundingMode

/**
  * Functions with optional arguments that change their results: the characters of trim, the digits
  * of trunc, the order of list_sort, the step of list_slice, and the dimension of array_length.
  * Their rules are DuckDB's
  */
private[expr] object OptionalArguments:

  private def invalid(message: String) = throw StatusCode.INVALID_ARGUMENT.newException(message)

  /** Remove the characters (code points) in `chars` from the ends of `s` */
  def trim(s: String, chars: String, left: Boolean, right: Boolean): String =
    // indexOf of a code point: it doesn't match half of a surrogate pair
    trim(s, left, right)(chars.indexOf(_) >= 0)

  /** Remove the code points `removed` accepts from the ends of `s` */
  def trim(s: String, left: Boolean, right: Boolean)(removed: Int => Boolean): String =
    var begin = 0
    var end   = s.length
    if left then
      while begin < end && removed(s.codePointAt(begin)) do
        begin += Character.charCount(s.codePointAt(begin))
    if right then
      while begin < end && removed(s.codePointBefore(end)) do
        end -= Character.charCount(s.codePointBefore(end))
    s.substring(begin, end)

  // Parsed, as Math.pow isn't exact on Scala.js
  private val powersOf10: Array[Double] = Array.tabulate(309)(i => s"1e${i}".toDouble)

  private def powerOf10(n: Long): Double =
    if n < powersOf10.length then
      powersOf10(n.toInt)
    else
      Double.PositiveInfinity

  def towardZero(d: Double): Double =
    if d < 0 then
      math.ceil(d)
    else
      math.floor(d)

  def truncDouble(d: Double, digits: Long): Double =
    val r =
      if digits >= 0 then
        val p = powerOf10(digits)
        towardZero(d * p) / p
      else
        val p = powerOf10(math.max(digits, -1000L).abs)
        towardZero(d / p) * p
    if r.isNaN || r.isInfinite then
      d
    else
      r

  def truncLong(v: Long, digits: Long): Long =
    if digits >= 0 then
      v
    else if digits <= -19 then
      0L
    else
      var p = 1L
      for _ <- 0L until -digits do
        p *= 10
      v / p * p

  /** trunc(x, digits): of decimals, the digits are constant, as they decide the result's type */
  def trunc(x: VExpr, digitsArg: VExpr): VExpr =
    val digits = ArgumentRules.integer("trunc", "number of digits", digitsArg)
    x.ptype match
      case d: PType.Decimal =>
        ArgumentRules.constant("trunc", "number of digits", digits) match
          case null =>
            Const(null, x.ptype)
          case v =>
            val n = ValueOps.toLong(v)
            if n >= d.scale then
              x
            else
              // Digits left of the point beyond the precision leave zero
              val kept = math.max(n, -d.precision.toLong).toInt
              val out  = PType.decimal(d.precision, math.max(0, kept))
              RowFn(
                "trunc",
                Seq(x),
                out,
                KeyedFn(kept)(a =>
                  a(0)
                    .asInstanceOf[JBigDecimal]
                    .setScale(kept, RoundingMode.DOWN)
                    .setScale(out.scale)
                )
              )
      case t @ (PType.Int32 | PType.Int64) =>
        RowFn(
          "trunc",
          Seq(x, digits),
          t,
          a =>
            val r = truncLong(ValueOps.toLong(a(0)), ValueOps.toLong(a(1)))
            if t == PType.Int32 then
              r.toInt
            else
              r
        )
      case PType.AnyT =>
        // A list element may be a decimal, which must not be truncated as a double
        throw StatusCode
          .NOT_IMPLEMENTED
          .newException(
            "trunc of a list or map element with digits is not supported in the engine; cast it " +
              "to a number"
          )
      case PType.Float64 | PType.Null =>
        RowFn(
          "trunc",
          Seq(CastExpr(x, PType.Float64), digits),
          PType.Float64,
          a => truncDouble(a(0).asInstanceOf[Double], ValueOps.toLong(a(1)))
        )
      case other =>
        invalid(s"trunc of ${other.name} doesn't take digits")
    end match

  end trunc

  /** A constant word argument in upper case. None is NULL */
  private def word(name: String, what: String, e: VExpr): Option[String] =
    ArgumentRules.constant(name, what, e) match
      case null =>
        None
      case s: String if e.ptype == PType.Str =>
        Some(s.toUpperCase)
      case other =>
        invalid(s"The ${what} of ${name} must be a string, but got ${other}")

  private def unrecognized(name: String, what: String, value: String) = invalid(
    s"Unrecognized ${what} of ${name}: ${value}"
  )

  private def descending(name: String, order: String): Boolean =
    order match
      case "ASC" | "ASCENDING" | "DEFAULT" | "ORDER_DEFAULT" =>
        false
      case "DESC" | "DESCENDING" =>
        true
      case other =>
        unrecognized(name, "order", other)

  private def nullsFirst(name: String, order: String): Boolean =
    order match
      case "NULLS FIRST" | "NULLS_FIRST" =>
        true
      case "NULLS LAST" | "NULLS_LAST" | "DEFAULT" | "ORDER_DEFAULT" =>
        false
      case other =>
        unrecognized(name, "NULL order", other)

  private def sorted(s: Seq[Any], desc: Boolean, nullsFirst: Boolean): Seq[Any] =
    val (nulls, values) = s.partition(_ == null)
    val ordered         = values.sortWith { (x, y) =>
      val c = ValueOps.compare(x, y)
      if desc then
        c > 0
      else
        c < 0
    }
    if nullsFirst then
      nulls ++ ordered
    else
      ordered ++ nulls

  /** list_sort(list, order, nulls) and list_reverse_sort(list, nulls). NULLs are last by default */
  def listSort(name: String, args: Seq[VExpr], reverse: Boolean): VExpr =
    val words =
      if args.head.ptype == PType.Null then
        Seq(None)
      else if reverse then
        args.drop(1).map(word(name, "NULL order", _))
      else
        args.slice(1, 2).map(word(name, "order", _)) ++
          args.drop(2).map(word(name, "NULL order", _))
    if words.contains(None) then
      Const(null, PType.AnyT)
    else
      val w          = words.flatten
      val desc       = reverse || w.headOption.exists(descending(name, _))
      val nullsOrder =
        if reverse then
          w.headOption
        else
          w.lift(1)
      val first = nullsOrder.exists(nullsFirst(name, _))
      RowFn(
        name,
        args.take(1),
        ScalarFunctions.sameList(args.head),
        KeyedFn(desc, first)(a =>
          sorted(CollectionArguments.list(name, args.head, a(0)), desc, first)
        )
      )

  /** The elements from `begin` to `end` (1-origin, negative from the end), each `step`-th one */
  def slice(s: Seq[Any], begin: Long, end: Long, step: Long): Seq[Any] =
    val n                  = s.size.toLong
    def pos(i: Long): Long =
      if i < 0 then
        n + i + 1
      else
        i
    // A negative step starts at `begin` and goes down to `end`
    val (first, last) =
      if step < 0 then
        (end, begin)
      else
        (begin, end)
    val lo = math.max(1L, pos(first))
    val hi = math.min(n, pos(last))
    if lo > hi then
      Nil
    else if step == 0 then
      invalid("The step of list_slice must not be zero")
    else if step == 1 then
      s.slice((lo - 1).toInt, hi.toInt)
    else
      val xs    = s.toIndexedSeq
      val start =
        if step < 0 then
          hi
        else
          lo
      // Math.abs(Long.MinValue) is negative, which leaves one element too
      val count = (hi - lo) / Math.abs(step)
      (0L to count).map(k => xs((start + k * step - 1).toInt)).toList

  end slice

  def listSlice(args: Seq[VExpr]): VExpr =
    val step = args
      .drop(3)
      .map(e => ScalarFunctions.toLong(ArgumentRules.integer("list_slice", "step", e)))
    RowFn(
      "list_slice",
      args.head +: (args.slice(1, 3).map(ScalarFunctions.toLong) ++ step),
      ScalarFunctions.sameList(args.head),
      a =>
        slice(
          CollectionArguments.list("list_slice", args.head, a(0)),
          a(1).asInstanceOf[Long],
          a(2).asInstanceOf[Long],
          if a.length > 3 then
            a(3).asInstanceOf[Long]
          else
            1L
        )
    )

  /** array_length(list, dimension), of which DuckDB implements dimension 1 */
  def arrayLength(x: VExpr, dimension: VExpr): VExpr =
    x.ptype match
      case PType.AnyT | PType.Null | _: PType.ListT | _: PType.StructT | _: PType.MapT =>
      case other                                                                       =>
        invalid(s"array_length with a dimension needs a list, but got ${other.name}")
    RowFn(
      "array_length",
      Seq(x, ArgumentRules.integer("array_length", "dimension", dimension)),
      PType.Int64,
      a =>
        a(0) match
          case s: Seq[?] =>
            if ValueOps.toLong(a(1)) != 1 then
              invalid(s"array_length supports only dimension 1, but got ${a(1)}")
            s.size.toLong
          case other =>
            invalid(s"Not a list: ${other}")
    )

end OptionalArguments
