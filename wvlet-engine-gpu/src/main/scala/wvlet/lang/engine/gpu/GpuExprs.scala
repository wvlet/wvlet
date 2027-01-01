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
package wvlet.lang.engine.gpu

import ai.rapids.cudf.BinaryOp
import ai.rapids.cudf.BinaryOperable
import ai.rapids.cudf.ColumnVector
import ai.rapids.cudf.DType
import ai.rapids.cudf.Scalar
import ai.rapids.cudf.ast.AstExpression
import ai.rapids.cudf.ast.BinaryOperation
import ai.rapids.cudf.ast.BinaryOperator
import ai.rapids.cudf.ast.ColumnReference
import ai.rapids.cudf.ast.Literal
import ai.rapids.cudf.ast.UnaryOperation
import ai.rapids.cudf.ast.UnaryOperator
import wvlet.lang.api.StatusCode
import wvlet.lang.engine.expr.*
import wvlet.lang.engine.plan.ScanFilters
import wvlet.lang.engine.vector.PType

import java.math.BigDecimal as JBigDecimal
import scala.util.Try
import scala.util.Using

/**
  * A value of an expression on the device: a column of the input's rows, or a scalar for constants.
  * Closing releases what the operand owns (input columns are borrowed).
  */
private[gpu] sealed trait Operand extends AutoCloseable:
  def operable: BinaryOperable

  /** An owned column of `rows` values */
  def toColumn(rows: Int): ColumnVector

private[gpu] final class ColOperand(val cv: ColumnVector, owned: Boolean) extends Operand:
  def operable: BinaryOperable          = cv
  def toColumn(rows: Int): ColumnVector = cv.incRefCount()
  override def close(): Unit            =
    if owned then
      cv.close()

private[gpu] final class LitOperand(val s: Scalar) extends Operand:
  def operable: BinaryOperable          = s
  def toColumn(rows: Int): ColumnVector = ColumnVector.fromScalar(s, rows)
  override def close(): Unit            = s.close()

/**
  * Upper bounds of the absolute values in each input column (None: unknown), for choosing DECIMAL64
  * over DECIMAL128 by the data rather than by the declared precision. `narrow` turns this off.
  * `ast` runs trees of arithmetic as one cudf AST kernel ([[GpuAstArith]]).
  */
private[gpu] final case class Bounds(
    of: IndexedSeq[Option[JBigDecimal]],
    narrow: Boolean,
    ast: Boolean = false
)

private[gpu] object Bounds:
  val none: Bounds = Bounds(IndexedSeq.empty, narrow = false)

/**
  * Evaluates engine expressions ([[VExpr]] over input positions) with cudf. [[supports]] decides at
  * plan time whether an expression can run on the GPU with the CPU engine's semantics; [[eval]]
  * then computes it over a table of input columns.
  */
object GpuExprs:
  import GpuTypes.*

  // ---- plan-time support ----

  def supports(e: VExpr)(using GpuConfig): Boolean =
    e match
      case ColRef(_, p, _) =>
        dtypeOf(p).isDefined
      case Const(v, p) =>
        // Checked on the host: planning never allocates on the device
        dtypeOf(p).isDefined && (v == null || convertible(v, p))
      case a: Arith =>
        supports(a.left) && supports(a.right) && arithSupported(a)
      case Negate(c) =>
        supports(c) && (c.ptype.isNumeric)
      case c: Compare =>
        supports(c.left) && supports(c.right) && comparable(c.left.ptype, c.right.ptype).isDefined
      case AndExpr(l, r) =>
        isBool(l) && isBool(r) && supports(l) && supports(r)
      case OrExpr(l, r) =>
        isBool(l) && isBool(r) && supports(l) && supports(r)
      case NotExpr(c) =>
        isBool(c) && supports(c)
      case IsNullExpr(c, _, _) =>
        supports(c)
      case InList(c, values, _, _, _, _) =>
        supports(c) && inListType(c.ptype) && values.forall(v => v != null)
      case l: LikeExpr =>
        !l.caseInsensitive && l.escape.isEmpty && l.child.ptype == PType.Str && supports(l.child)
      case cw: CaseWhen =>
        dtypeOf(cw.ptype).isDefined &&
        cw.whens
          .forall((c, v) =>
            isBool(c) && supports(c) && supports(v) && castable(v.ptype, cw.ptype)
          ) && cw.elseExpr.forall(v => supports(v) && castable(v.ptype, cw.ptype))
      case c: Coalesce =>
        summon[GpuConfig].isEnabled(GpuFeature.CoalesceNulls) && dtypeOf(c.ptype).isDefined &&
        coalesced(c).forall(a => supports(a) && castable(a.ptype, c.ptype))
      case c: CastExpr =>
        !c.tryCast && supports(c.child) && castable(c.child.ptype, c.ptype)
      case f: RowFn =>
        rowFn(f).isDefined
      case _ =>
        false

  private def isBool(e: VExpr): Boolean = e.ptype == PType.Bool || e.ptype == PType.Null

  private def inListType(p: PType): Boolean =
    p == PType.Str || p == PType.Int32 || p == PType.Int64 || p == PType.Date

  private[gpu] def scaleOf(p: PType): Option[Int] =
    p match
      case PType.Decimal(_, s) =>
        Some(s)
      case PType.Int32 | PType.Int64 =>
        Some(0)
      case _ =>
        None

  private def nonZeroConst(e: VExpr): Boolean =
    e match
      case Const(v: Number, _) =>
        v.doubleValue != 0
      case _ =>
        false

  private def arithSupported(a: Arith): Boolean =
    a.ptype match
      case PType.Decimal(_, s) =>
        (scaleOf(a.left.ptype), scaleOf(a.right.ptype)) match
          case (Some(l), Some(r)) =>
            a.op match
              case ArithOp.Add | ArithOp.Sub =>
                math.max(l, r) == s
              case ArithOp.Mul =>
                l + r == s
              case _ =>
                false
          case _ =>
            false
      case PType.Float64 =>
        a.left.ptype.isNumeric && a.right.ptype.isNumeric && a.op != ArithOp.Mod &&
        (a.op != ArithOp.IntDiv || nonZeroConst(a.right))
      case PType.Int32 | PType.Int64 =>
        // + - * overflow raises an error on the CPU (Math.addExact) but wraps in cudf: offload them
        // only over constants whose exact result fits (e.g. `1 + 10` in TPC-H q19)
        a.left.ptype.isIntegral && a.right.ptype.isIntegral && {
          a.op match
            // INTEGER MIN // -1 fails on the CPU but wraps in cudf
            case ArithOp.IntDiv if a.ptype == PType.Int32 =>
              a.right match
                case Const(v: Number, _) =>
                  v.longValue() != -1 && nonZeroConst(a.right)
                case _ =>
                  false
            case ArithOp.Div =>
              true
            // `//` and `%` by zero fail on the CPU: offload them only by a nonzero constant
            case ArithOp.IntDiv | ArithOp.Mod =>
              nonZeroConst(a.right)
            case op =>
              (a.left, a.right) match
                case (Const(x: Number, _), Const(y: Number, _)) =>
                  Try {
                    val (l, r) = (x.longValue(), y.longValue())
                    val z      =
                      op match
                        case ArithOp.Add =>
                          Math.addExact(l, r)
                        case ArithOp.Sub =>
                          Math.subtractExact(l, r)
                        case _ =>
                          Math.multiplyExact(l, r)
                    a.ptype == PType.Int64 || z.isValidInt
                  }.getOrElse(false)
                case _ =>
                  false
        }
      case _ =>
        false

  /**
    * The type both sides of a comparison are cast to on the device, or None when they aren't
    * comparable there
    */
  private def comparable(l: PType, r: PType): Option[PType] =
    (l, r) match
      case _ if l == r && dtypeOf(l).isDefined =>
        Some(l)
      case (PType.Int32 | PType.Int64, PType.Int32 | PType.Int64) =>
        Some(PType.Int64)
      case (PType.Float64, _) if r.isNumeric =>
        Some(PType.Float64)
      case (_, PType.Float64) if l.isNumeric =>
        Some(PType.Float64)
      case _ if (l.isDecimal || l.isIntegral) && (r.isDecimal || r.isIntegral) =>
        val ls = scaleOf(l).get
        val rs = scaleOf(r).get
        val s  = math.max(ls, rs)
        // Digits before the point, plus the larger scale
        val intDigits = math.max(precisionOf(l) - ls, precisionOf(r) - rs)
        // Wider than 128 bits: casting both sides would overflow, so compare on the CPU
        Option.when(intDigits + s <= 38)(PType.decimal(intDigits + s, s))
      case _ =>
        None

  private def precisionOf(p: PType): Int =
    p match
      case PType.Decimal(pr, _) =>
        pr
      case PType.Int32 =>
        10
      case PType.Int64 =>
        19
      case _ =>
        38

  /** Casts that give the CPU engine's result on the device */
  private def castable(from: PType, to: PType): Boolean =
    (from, to) match
      case _ if from == to =>
        true
      case (PType.Null, _) =>
        dtypeOf(to).isDefined
      case (PType.Int32 | PType.Int64, PType.Int32 | PType.Int64 | PType.Float64) =>
        true
      case (PType.Int32 | PType.Int64, d: PType.Decimal) =>
        d.precision - d.scale >= precisionOf(from).min(19)
      case (f: PType.Decimal, t: PType.Decimal) =>
        // Only exact rescaling: rounding to fewer decimal places differs from the CPU engine
        t.scale >= f.scale && t.precision - t.scale >= f.precision - f.scale
      case (_: PType.Decimal, PType.Float64) =>
        true
      case (PType.Float64, PType.Float64) =>
        true
      case _ =>
        false

  /** The cudf form of a row function the GPU supports */
  private enum GpuFn:
    case DatePart(component: String)
    case Substring(start: Int, length: Option[Int])

  /** An integer constant, also behind a cast of one (`cast(lit(1:int) as long)`) */
  private def constLong(e: VExpr)(using cfg: GpuConfig): Option[Long] =
    e match
      case Const(n: (Int | Long | Short | Byte), _) =>
        Some(n.asInstanceOf[Number].longValue())
      case CastExpr(c: Const, p, false, _, _)
          if p.isIntegral && cfg.isEnabled(GpuFeature.ConstantCasts) =>
        constLong(c)
      case _ =>
        None

  private def rowFn(f: RowFn)(using GpuConfig): Option[GpuFn] =
    f.name match
      case "date_part"
          if f.args.size == 1 && f.args.head.ptype == PType.Date && supports(f.args.head) =>
        // The part name is bound into the function: identify it from its value on 2001-02-03
        val day = java.time.LocalDate.of(2001, 2, 3).toEpochDay.toInt
        Try(f.f(Array[Any](day)))
          .toOption
          .collect {
            case 2001L =>
              GpuFn.DatePart("year")
            case 2L =>
              GpuFn.DatePart("month")
            case 3L =>
              GpuFn.DatePart("day")
          }
      case "substring" if f.args.head.ptype == PType.Str && supports(f.args.head) =>
        f.args.tail.map(constLong) match
          case Seq(Some(s)) if s >= 1 && s < Int.MaxValue =>
            Some(GpuFn.Substring(s.toInt, None))
          case Seq(Some(s), Some(n)) if s >= 1 && n >= 0 && s + n < Int.MaxValue =>
            Some(GpuFn.Substring(s.toInt, Some(n.toInt)))
          case _ =>
            None
      case _ =>
        None

  // ---- evaluation ----

  /** Evaluate `e` over `input` (columns by position, `rows` rows each) */
  def eval(e: VExpr, input: IndexedSeq[ColumnVector], rows: Int)(using Bounds): Operand =
    e match
      case ColRef(i, _, _) =>
        ColOperand(input(i), owned = false)
      case Const(v, p) =>
        LitOperand(scalarOf(v, p).get)
      case a: Arith =>
        val fused =
          if summon[Bounds].ast then
            GpuAstArith.eval(a, input, rows)
          else
            None
        fused.getOrElse(arith(a, input, rows))
      case Negate(c) =>
        val d = dtype(c.ptype)
        // In the declared type: a narrowed DECIMAL64 child would not match the zero's type
        withOperand(evalAs(c, c.ptype, input, rows)) { o =>
          c.ptype match
            case PType.Int32 =>
              checkRange(c, o, Int.MinValue + 1, Int.MaxValue)
            case PType.Int64 =>
              checkRange(c, o, Long.MinValue + 1, Long.MaxValue)
            case _ =>
          val zero =
            if d.isDecimalType then
              Scalar.fromDecimal(java.math.BigInteger.ZERO, d)
            else
              scalarOf(0, c.ptype).get
          try col(zero.binaryOp(BinaryOp.SUB, o.operable, d))
          finally zero.close()
        }
      case c: Compare if mayCompareNaN(c) =>
        compareDoubles(c, input, rows)
      case c: Compare =>
        val t = comparable(c.left.ptype, c.right.ptype).get
        withOperand(evalAs(c.left, t, input, rows)) { l =>
          withOperand(evalAs(c.right, t, input, rows)) { r =>
            val op =
              c.op match
                case CmpOp.Eq =>
                  BinaryOp.EQUAL
                case CmpOp.Ne =>
                  BinaryOp.NOT_EQUAL
                case CmpOp.Lt =>
                  BinaryOp.LESS
                case CmpOp.Le =>
                  BinaryOp.LESS_EQUAL
                case CmpOp.Gt =>
                  BinaryOp.GREATER
                case CmpOp.Ge =>
                  BinaryOp.GREATER_EQUAL
            binary(l, r, op, DType.BOOL8, rows)
          }
        }
      case AndExpr(l, r) =>
        logical(l, r, BinaryOp.NULL_LOGICAL_AND, input, rows)
      case OrExpr(l, r) =>
        logical(l, r, BinaryOp.NULL_LOGICAL_OR, input, rows)
      case NotExpr(c) =>
        withColumn(evalAs(c, PType.Bool, input, rows), rows)(cv => col(cv.not()))
      case IsNullExpr(c, negate, _) =>
        withColumn(eval(c, input, rows), rows) { cv =>
          col(
            if negate then
              cv.isNotNull()
            else
              cv.isNull()
          )
        }
      case InList(c, values, hasNull, negate, _, _) =>
        inList(c, values, hasNull, negate, input, rows)
      case l: LikeExpr =>
        withColumn(eval(l.child, input, rows), rows) { cv =>
          val pattern = Scalar.fromString(l.pattern)
          val escape  = Scalar.fromString("")
          try
            val m = cv.like(pattern, escape)
            if l.negate then
              try col(m.not())
              finally m.close()
            else
              col(m)
          finally
            pattern.close()
            escape.close()
        }
      case cw: CaseWhen =>
        caseWhen(cw, input, rows)
      case c: Coalesce =>
        coalesce(c, input, rows)
      case c: CastExpr =>
        evalAs(c.child, c.ptype, input, rows)
      case f: RowFn =>
        // Supported at plan time, with the features of the accelerator that offloaded it
        rowFn(f)(using GpuConfig()).get match
          case GpuFn.DatePart(part) =>
            withColumn(eval(f.args.head, input, rows), rows) { cv =>
              val p =
                part match
                  case "year" =>
                    cv.year()
                  case "month" =>
                    cv.month()
                  case _ =>
                    cv.day()
              try col(nullOfInfinite(cv, p))
              finally p.close()
            }
          case GpuFn.Substring(start, length) =>
            withColumn(eval(f.args.head, input, rows), rows) { cv =>
              col(
                length match
                  case Some(n) =>
                    cv.substring(start - 1, start - 1 + n)
                  case None =>
                    cv.substring(start - 1)
              )
            }
      case other =>
        throw StatusCode
          .NOT_IMPLEMENTED
          .newException(s"Unsupported expression on the GPU: ${other.display}")

  /**
    * Evaluate the predicate `e` as a BOOL8 column. With `ast`, its conjuncts that compare
    * fixed-width columns with each other or with exact constants run as one cudf AST kernel instead
    * of one kernel per operator (TPC-H q6's five comparisons over 60M rows: 8 ms instead of 16 ms)
    */
  def evalPredicate(e: VExpr, input: IndexedSeq[ColumnVector], rows: Int, ast: Boolean)(using
      Bounds
  ): ColumnVector =
    val parts    = ScanFilters.conjuncts(e)
    val compiled = parts.map(c =>
      if ast then
        astOf(c, input)
      else
        None
    )
    val fused            = compiled.flatten
    val fusedComparisons =
      parts
        .zip(compiled)
        .collect { case (c, Some(_)) =>
          comparisons(c)
        }
        .sum
    if fusedComparisons < 2 then
      evalColumn(e, PType.Bool, input, rows)
    else
      val tree = fused.reduce((a, b) => BinaryOperation(BinaryOperator.NULL_LOGICAL_AND, a, b))
      val mask =
        val ce = tree.compile()
        try
          val t = ai.rapids.cudf.Table(input*)
          try ce.computeColumn(t)
          finally t.close()
        finally
          ce.close()
      // The other conjuncts, ANDed one at a time
      parts
        .zip(compiled)
        .collect { case (c, None) =>
          c
        }
        .foldLeft(mask) { (acc, c) =>
          try
            val m = evalColumn(c, PType.Bool, input, rows)
            try acc.binaryOp(BinaryOp.NULL_LOGICAL_AND, m, DType.BOOL8)
            finally m.close()
          finally
            acc.close()
        }

  end evalPredicate

  private def comparisons(e: VExpr): Int =
    e match
      case _: Compare =>
        1
      case AndExpr(l, r) =>
        comparisons(l) + comparisons(r)
      case OrExpr(l, r) =>
        comparisons(l) + comparisons(r)
      case NotExpr(c) =>
        comparisons(c)
      case _ =>
        0

  /**
    * `e` as a cudf AST over `input` (by position), when it is a boolean combination of comparisons
    * between columns of the same fixed-width type, or between a column and a constant that converts
    * exactly to the column's type. AST operators propagate NULLs as the column operators do.
    */
  private def astOf(e: VExpr, input: IndexedSeq[ColumnVector]): Option[AstExpression] =
    e match
      case AndExpr(l, r) =>
        astOf(l, input)
          .zip(astOf(r, input))
          .map(BinaryOperation(BinaryOperator.NULL_LOGICAL_AND, _, _))
      case OrExpr(l, r) =>
        astOf(l, input)
          .zip(astOf(r, input))
          .map(BinaryOperation(BinaryOperator.NULL_LOGICAL_OR, _, _))
      case NotExpr(c) =>
        astOf(c, input).map(UnaryOperation(UnaryOperator.NOT, _))
      case ColRef(i, PType.Bool, _) if input(i).getType == DType.BOOL8 =>
        Some(ColumnReference(i))
      case c: Compare =>
        (c.left, c.right) match
          case (a: ColRef, b: ColRef) =>
            Option.when(
              astType(input(a.index).getType) && input(a.index).getType == input(b.index).getType &&
                comparable(a.ptype, b.ptype).isDefined
            )(compareAst(c, ColumnReference(a.index), ColumnReference(b.index)))
          case (a: ColRef, Const(v, p)) =>
            literalFor(v, p, a.ptype, input(a.index).getType).map(lit =>
              compareAst(c, ColumnReference(a.index), lit)
            )
          case (Const(v, p), b: ColRef) =>
            literalFor(v, p, b.ptype, input(b.index).getType).map(lit =>
              compareAst(c, lit, ColumnReference(b.index))
            )
          case _ =>
            None
      case _ =>
        None

  /**
    * `l op r` of the comparison `c` as an AST. cudf compares doubles by IEEE 754, where every
    * comparison with NaN but `<>` is false; in the engine, NaN equals NaN and is above every other
    * double ([[wvlet.lang.engine.vector.Doubles]]). The operators that combine the parts return
    * NULL when a side is NULL
    */
  private def compareAst(c: Compare, l: AstExpression, r: AstExpression): AstExpression =
    def not(e: AstExpression)   = UnaryOperation(UnaryOperator.NOT, e)
    def isNaN(e: AstExpression) = BinaryOperation(BinaryOperator.NOT_EQUAL, e, e)
    val (lNaN, rNaN)            = (mayBeNaN(c.left), mayBeNaN(c.right))

    def equal: AstExpression =
      val eq = BinaryOperation(BinaryOperator.EQUAL, l, r)
      if lNaN && rNaN then
        BinaryOperation(
          BinaryOperator.LOGICAL_OR,
          eq,
          BinaryOperation(BinaryOperator.LOGICAL_AND, isNaN(l), isNaN(r))
        )
      else
        eq

    // a < b, or not (b <= a) when b may be NaN, which is still false for a NaN a
    def less(a: AstExpression, b: AstExpression, aNaN: Boolean, bNaN: Boolean): AstExpression =
      if !bNaN then
        BinaryOperation(BinaryOperator.LESS, a, b)
      else
        val notAbove = not(BinaryOperation(BinaryOperator.LESS_EQUAL, b, a))
        if aNaN then
          BinaryOperation(
            BinaryOperator.LOGICAL_AND,
            notAbove,
            BinaryOperation(BinaryOperator.EQUAL, a, a)
          )
        else
          notAbove

    def lessOrEqual(a: AstExpression, b: AstExpression, aNaN: Boolean, bNaN: Boolean) =
      if bNaN then
        not(less(b, a, bNaN, aNaN))
      else
        BinaryOperation(BinaryOperator.LESS_EQUAL, a, b)

    c.op match
      case CmpOp.Eq =>
        equal
      case CmpOp.Ne =>
        if lNaN && rNaN then
          not(equal)
        else
          BinaryOperation(BinaryOperator.NOT_EQUAL, l, r)
      case CmpOp.Lt =>
        less(l, r, lNaN, rNaN)
      case CmpOp.Le =>
        lessOrEqual(l, r, lNaN, rNaN)
      case CmpOp.Gt =>
        less(r, l, rNaN, lNaN)
      case CmpOp.Ge =>
        lessOrEqual(r, l, rNaN, lNaN)

  end compareAst

  /** Whether `e` can have a NaN. A value cast to a double from another type is none */
  private def mayBeNaN(e: VExpr): Boolean =
    e match
      case Const(v, _) =>
        v match
          case d: Double =>
            d.isNaN
          case _ =>
            false
      case c: CastExpr =>
        mayBeNaN(c.child)
      case _ =>
        e.ptype == PType.Float64

  /** Whether the doubles `cv`, the values of `e`, have a NaN */
  def hasNaN(e: VExpr, cv: ColumnVector): Boolean =
    mayBeNaN(e) && {
      val isNaN = cv.isNan()
      try
        val any = isNaN.any()
        try any.isValid && any.getBoolean
        finally any.close()
      finally
        isNaN.close()
    }

  /** Whether cudf's comparison of `c` can differ from the engine's, because of a NaN */
  private def mayCompareNaN(c: Compare): Boolean =
    c.op match
      case CmpOp.Eq | CmpOp.Ne =>
        mayBeNaN(c.left) && mayBeNaN(c.right)
      case CmpOp.Lt | CmpOp.Le =>
        mayBeNaN(c.right)
      case CmpOp.Gt | CmpOp.Ge =>
        mayBeNaN(c.left)

  /** The comparison `c` in doubles, as one AST kernel over its sides */
  private def compareDoubles(c: Compare, input: IndexedSeq[ColumnVector], rows: Int)(using
      Bounds
  ): Operand =
    val sides = scala.collection.mutable.ArrayBuffer.empty[ColumnVector]
    def side(e: VExpr, other: VExpr): AstExpression =
      (e, other) match
        case (Const(n: Number, _), o) if !o.isInstanceOf[Const] =>
          Literal.ofDouble(n.doubleValue)
        case _ =>
          sides += evalColumn(e, PType.Float64, input, rows)
          ColumnReference(sides.size - 1)
    try
      val ce = compareAst(c, side(c.left, c.right), side(c.right, c.left)).compile()
      try
        val t = ai.rapids.cudf.Table(sides.toSeq*)
        try col(ce.computeColumn(t))
        finally t.close()
      finally
        ce.close()
    finally
      sides.foreach(_.close())

  /**
    * Fail when an integer of `o`, the value of `e`, is outside `min` to `max`, where the device
    * would wrap: the plan then runs on the CPU, which reports the overflow if the row counts. The
    * values are read only when their bound is unknown or too large
    */
  private def checkRange(e: VExpr, o: Operand, min: Long, max: Long)(using Bounds): Unit =
    def long(s: Scalar): Option[Long] =
      try
        Option.when(s.isValid)(
          if s.getType == DType.INT32 then
            s.getInt.toLong
          else
            s.getLong
        )
      finally s.close()
    def check(low: => Option[Long], high: => Option[Long]): Unit =
      if low.exists(_ < min) || high.exists(_ > max) then
        throw StatusCode.INVALID_ARGUMENT.newException(s"Integer overflow in ${e.display}")
    if !bound(e).exists(_.compareTo(JBigDecimal.valueOf(max)) <= 0) then
      o match
        case c: ColOperand =>
          check(long(c.cv.min()), long(c.cv.max()))
        case s: LitOperand =>
          val cv = s.toColumn(1)
          try check(long(cv.min()), long(cv.max()))
          finally cv.close()

  private def astType(d: DType): Boolean =
    d == DType.INT32 || d == DType.INT64 || d == DType.FLOAT64 || d == DType.TIMESTAMP_DAYS ||
      d.getTypeId == DType.DTypeEnum.DECIMAL32 || d.getTypeId == DType.DTypeEnum.DECIMAL64

  /**
    * Constant `v` (of type `p`) as an AST literal of the column type `d` (declared `col`), when it
    * converts exactly, so that comparing in `d` gives the CPU's result
    */
  private def literalFor(v: Any, p: PType, col: PType, d: DType): Option[Literal] =
    if v == null || !astType(d) || comparable(col, p).isEmpty then
      None
    else
      (d.getTypeId, v) match
        case (DType.DTypeEnum.INT32, n: (Int | Short | Byte)) if p.isIntegral =>
          Some(Literal.ofInt(n.asInstanceOf[Number].intValue()))
        case (DType.DTypeEnum.INT32, n: Long) if p.isIntegral && n.isValidInt =>
          Some(Literal.ofInt(n.toInt))
        case (DType.DTypeEnum.INT64, n: (Int | Long | Short | Byte)) if p.isIntegral =>
          Some(Literal.ofLong(n.asInstanceOf[Number].longValue()))
        case (DType.DTypeEnum.FLOAT64, n: Double) if col == PType.Float64 =>
          Some(Literal.ofDouble(n))
        case (DType.DTypeEnum.TIMESTAMP_DAYS, n: Number) if p == PType.Date && col == PType.Date =>
          Some(Literal.ofTimestampDaysFromInt(n.intValue()))
        case (DType.DTypeEnum.DECIMAL32 | DType.DTypeEnum.DECIMAL64, _)
            if (p.isDecimal || p.isIntegral) && (col.isDecimal || col.isIntegral) =>
          // Only a value the column's scale holds exactly, within its width
          GpuTypes
            .unscaled(v, -d.getScale)
            .filter(u =>
              u.bitLength() < (
                if d.getTypeId == DType.DTypeEnum.DECIMAL32 then
                  32
                else
                  64
              )
            )
            .map(u => Literal.ofDecimal(d, u))
        case _ =>
          None

  /** Evaluate `e` as a column of `rows` values of type `p` */
  def evalColumn(e: VExpr, p: PType, input: IndexedSeq[ColumnVector], rows: Int)(using
      b: Bounds = Bounds.none
  ): ColumnVector =
    val o = evalAs(e, p, input, rows)
    try o.toColumn(rows)
    finally o.close()

  /**
    * [[evalColumn]], except that a decimal of type `p` may come back as DECIMAL64 at the same scale
    * when the value bounds allowed computing it in 64 bits. Every consumer of such a column casts
    * it to the type it needs, and the host copy reads both widths.
    */
  def evalColumnNarrow(e: VExpr, p: PType, input: IndexedSeq[ColumnVector], rows: Int)(using
      b: Bounds
  ): ColumnVector =
    p match
      case d: PType.Decimal if b.narrow =>
        val o = eval(e, input, rows)
        try
          val cv = o.toColumn(rows)
          val t  = cv.getType
          if t.getTypeId == DType.DTypeEnum.DECIMAL64 && t.getScale == -d.scale || t == dtype(d)
          then
            cv
          else
            try cv.castTo(dtype(d))
            finally cv.close()
        finally
          o.close()
      case _ =>
        evalColumn(e, p, input, rows)

  /** An upper bound of |e| over the input rows, or None when unknown */
  def bound(e: VExpr)(using b: Bounds): Option[JBigDecimal] =
    if !b.narrow then
      None
    else
      e match
        case ColRef(i, _, _) =>
          b.of.lift(i).flatten
        case Const(v, _) =>
          v match
            case null =>
              Some(JBigDecimal.ZERO)
            case d: JBigDecimal =>
              Some(d.abs())
            case d: scala.math.BigDecimal =>
              Some(d.bigDecimal.abs())
            case n: (Int | Long | Short | Byte) =>
              Some(JBigDecimal.valueOf(n.asInstanceOf[Number].longValue()).abs())
            case _ =>
              None
        case a: Arith =>
          a.op match
            case ArithOp.Add | ArithOp.Sub =>
              bound(a.left).zip(bound(a.right)).map(_.add(_))
            case ArithOp.Mul =>
              bound(a.left).zip(bound(a.right)).map(_.multiply(_))
            case _ =>
              None
        case Negate(c) =>
          bound(c)
        case c: CastExpr if !c.tryCast && (c.ptype.isDecimal || c.ptype.isIntegral) =>
          // Only exact casts run on the device (see castable)
          bound(c.child)
        case cw: CaseWhen =>
          val vs =
            cw.whens.map(w => bound(w._2)) ++
              cw.elseExpr.map(bound).orElse(Some(Some(JBigDecimal.ZERO)))
          Option.when(vs.forall(_.isDefined))(vs.flatten.reduce((x, y) => x.max(y)))
        case c: Coalesce =>
          val vs = coalesced(c).map(bound)
          Option.when(vs.forall(_.isDefined))(vs.flatten.reduce((x, y) => x.max(y)))
        case _ =>
          None

  /** Whether |value| <= bound has an unscaled value at `scale` within DECIMAL64's 18 digits */
  private def fits64(bound: Option[JBigDecimal], scale: Int): Boolean = bound.exists(
    _.movePointRight(scale).compareTo(Limit64) < 0
  )

  private val Limit64 = JBigDecimal.TEN.pow(18)

  /** Evaluate `e`, cast to `p` when its type differs */
  def evalAs(e: VExpr, p: PType, input: IndexedSeq[ColumnVector], rows: Int)(using
      Bounds
  ): Operand =
    e match
      case Const(v, _) if e.ptype != p =>
        // Convert constants on the host, exactly
        val converted: Any =
          (v, p) match
            case (null, _) =>
              null
            case (n: Number, d: PType.Decimal) =>
              java.math.BigDecimal(n.toString)
            case (n: Number, PType.Float64) =>
              n.doubleValue()
            case (n: Number, PType.Int64) =>
              n.longValue()
            case (n: Number, PType.Int32) if n.longValue.isValidInt =>
              n.intValue()
            case (n: Number, PType.Int32) =>
              throw StatusCode.INVALID_ARGUMENT.newException(s"Integer overflow: ${n}")
            case (other, _) =>
              other
        scalarOf(converted, p) match
          case Some(s) =>
            LitOperand(s)
          case None =>
            throw StatusCode
              .INVALID_ARGUMENT
              .newException(s"Cannot convert ${v} to ${p} on the GPU")
      case _ =>
        val o = eval(e, input, rows)
        val d = dtype(p)
        if p == PType.Int32 && e.ptype == PType.Int64 then
          try
            checkRange(e, o, Int.MinValue, Int.MaxValue)
          catch
            case ex: Throwable =>
              o.close()
              throw ex
        o match
          case c: ColOperand if c.cv.getType != d =>
            try col(c.cv.castTo(d))
            finally c.close()
          case s: LitOperand if s.s.getType != d =>
            // A scalar computed on the device (rare): cast it as a column
            try
              val cv = s.toColumn(rows)
              try col(cv.castTo(d))
              finally cv.close()
            finally
              s.close()
          case _ =>
            o

  private def col(cv: ColumnVector): Operand = ColOperand(cv, owned = true)

  private def withOperand[A](o: Operand)(f: Operand => A): A =
    try f(o)
    finally o.close()

  private def withColumn[A](o: Operand, rows: Int)(f: ColumnVector => A): A =
    try
      o match
        case c: ColOperand =>
          f(c.cv)
        case s: LitOperand =>
          val cv = s.toColumn(rows)
          try f(cv)
          finally cv.close()
    finally o.close()

  /** `l op r`, materializing one side when both are scalars */
  private def binary(l: Operand, r: Operand, op: BinaryOp, out: DType, rows: Int): Operand =
    (l, r) match
      case (ls: LitOperand, rs: LitOperand) =>
        val lc = ls.toColumn(rows)
        try col(lc.binaryOp(op, rs.s, out))
        finally lc.close()
      case _ =>
        col(l.operable.binaryOp(op, r.operable, out))

  private def logical(l: VExpr, r: VExpr, op: BinaryOp, input: IndexedSeq[ColumnVector], rows: Int)(
      using Bounds
  ): Operand =
    withOperand(evalAs(l, PType.Bool, input, rows)) { lo =>
      withOperand(evalAs(r, PType.Bool, input, rows)) { ro =>
        binary(lo, ro, op, DType.BOOL8, rows)
      }
    }

  /**
    * The type `a` computes in: its declared type, or DECIMAL64 at its scale when the value bounds
    * show that the result and both sides fit 18 digits
    */
  private[gpu] def arithOut(a: Arith)(using Bounds): DType =
    val declared = dtype(a.ptype)
    a.ptype match
      case d: PType.Decimal if declared.getTypeId == DType.DTypeEnum.DECIMAL128 =>
        // The declared precision needs 128 bits, but the values may not: when the bounds of the
        // result and of each side fit 18 digits at their scales, compute in DECIMAL64
        val (ls, rs)   = (scaleOf(a.left.ptype).get, scaleOf(a.right.ptype).get)
        val sideScales =
          a.op match
            case ArithOp.Mul =>
              (ls, rs)
            case _ =>
              // Add and subtract rescale both sides to the result's scale
              (d.scale, d.scale)
        if fits64(bound(a), d.scale) && fits64(bound(a.left), sideScales._1) &&
          fits64(bound(a.right), sideScales._2)
        then
          DType.create(DType.DTypeEnum.DECIMAL64, -d.scale)
        else
          declared
      case _ =>
        declared

  private def arith(a: Arith, input: IndexedSeq[ColumnVector], rows: Int)(using Bounds): Operand =
    val out = arithOut(a)
    a.ptype match
      case d: PType.Decimal =>
        // Each side keeps its own scale, in the output's width (DECIMAL64 or DECIMAL128)
        def side(e: VExpr): Operand =
          val s = scaleOf(e.ptype).get
          evalAs(
            e,
            PType.decimal(
              if out.getTypeId == DType.DTypeEnum.DECIMAL64 then
                18
              else
                38
              ,
              s
            ),
            input,
            rows
          )
        withOperand(side(a.left)) { l =>
          withOperand(side(a.right)) { r =>
            val op =
              a.op match
                case ArithOp.Add =>
                  BinaryOp.ADD
                case ArithOp.Sub =>
                  BinaryOp.SUB
                case _ =>
                  BinaryOp.MUL
            binary(l, r, op, out, rows)
          }
        }
      case _ =>
        withOperand(evalAs(a.left, a.ptype, input, rows)) { l =>
          withOperand(evalAs(a.right, a.ptype, input, rows)) { r =>
            val floating = a.ptype == PType.Float64
            a.op match
              case ArithOp.Add =>
                binary(l, r, BinaryOp.ADD, out, rows)
              case ArithOp.Sub =>
                binary(l, r, BinaryOp.SUB, out, rows)
              case ArithOp.Mul =>
                binary(l, r, BinaryOp.MUL, out, rows)
              // A double divided by zero is an infinity or NaN, as on the CPU
              case ArithOp.Div | ArithOp.IntDiv if floating =>
                binary(l, r, BinaryOp.TRUE_DIV, out, rows)
              case op =>
                val bop =
                  op match
                    case ArithOp.Mod =>
                      BinaryOp.MOD
                    case _ =>
                      BinaryOp.DIV
                // x / 0 of integers is NULL, as on the CPU; `//` and `%` come only with nonzero constants
                withOperand(binary(l, r, bop, out, rows)) { q =>
                  val zero  = LitOperand(scalarOf(0, a.ptype).get)
                  val equal =
                    withOperand(zero)(z => binary(r, z, BinaryOp.EQUAL, DType.BOOL8, rows))
                  withColumn(equal, rows) { isZero =>
                    val nul = Scalar.fromNull(out)
                    try
                      val qc = q.toColumn(rows)
                      try col(isZero.ifElse(nul, qc))
                      finally qc.close()
                    finally
                      nul.close()
                  }
                }
            end match
          }
        }
    end match

  end arith

  private def inList(
      c: VExpr,
      values: Set[Any],
      hasNull: Boolean,
      negate: Boolean,
      input: IndexedSeq[ColumnVector],
      rows: Int
  )(using Bounds): Operand =
    val vs                   = values.toSeq
    val search: ColumnVector =
      c.ptype match
        case PType.Str =>
          ColumnVector.fromStrings(vs.map(_.asInstanceOf[String])*)
        case PType.Int32 =>
          ColumnVector.fromInts(vs.map(_.asInstanceOf[Number].intValue())*)
        case PType.Int64 =>
          ColumnVector.fromLongs(vs.map(_.asInstanceOf[Number].longValue())*)
        case _ =>
          // Date: days since the epoch
          val days = ColumnVector.fromInts(vs.map(_.asInstanceOf[Number].intValue())*)
          try days.castTo(DType.TIMESTAMP_DAYS)
          finally days.close()
    try
      withColumn(eval(c, input, rows), rows) { cv =>
        val found = cv.contains(search)
        val t     = Scalar.fromBool(true)
        val nb    = Scalar.fromNull(DType.BOOL8)
        try
          // Not found in a list with NULL is NULL; a NULL input is NULL
          val r1 =
            if hasNull then
              found.ifElse(t, nb)
            else
              found.incRefCount()
          val isNull = cv.isNull()
          try
            val r2 = isNull.ifElse(nb, r1)
            if negate then
              try col(r2.not())
              finally r2.close()
            else
              col(r2)
          finally
            r1.close()
            isNull.close()
        finally
          found.close()
          t.close()
          nb.close()
      }
    finally search.close()

  end inList

  /**
    * `part`, a part of the dates `days`, as BIGINT: NULL for an infinite date, which has no parts
    */
  private def nullOfInfinite(days: ColumnVector, part: ColumnVector): ColumnVector =
    def isNot(day: Int): ColumnVector =
      Using.resource(Scalar.timestampDaysFromInt(day))(d =>
        days.binaryOp(BinaryOp.NOT_EQUAL, d, DType.BOOL8)
      )
    Using
      .Manager { use =>
        val finite = use(use(isNot(Int.MaxValue)).and(use(isNot(-Int.MaxValue))))
        val values = use(part.castTo(DType.INT64))
        finite.ifElse(values, use(Scalar.fromNull(DType.INT64)))
      }
      .get

  private def caseWhen(cw: CaseWhen, input: IndexedSeq[ColumnVector], rows: Int)(using
      Bounds
  ): Operand =
    // From the last branch: each WHEN chooses between its value and the branches after it
    var acc: ColumnVector =
      cw.elseExpr match
        case Some(e) =>
          evalColumn(e, cw.ptype, input, rows)
        case None =>
          val n = Scalar.fromNull(dtype(cw.ptype))
          try ColumnVector.fromScalar(n, rows)
          finally n.close()
    try
      cw.whens
        .reverse
        .foreach { (cond, value) =>
          val c = evalColumn(cond, PType.Bool, input, rows)
          try
            val f = Scalar.fromBool(false)
            val m =
              try c.replaceNulls(f)
              finally f.close()
            try
              val v = evalColumn(value, cw.ptype, input, rows)
              try
                val next = m.ifElse(v, acc)
                acc.close()
                acc = next
              finally
                v.close()
            finally
              m.close()
          finally
            c.close()
        }
      val out = acc
      acc = null
      col(out)
    finally
      if acc != null then
        acc.close()

  end caseWhen

  /** The arguments that can supply a value (NULL literals can't), or one typed NULL without any */
  private def coalesced(c: Coalesce): Seq[VExpr] =
    val args = c
      .args
      .filter {
        case Const(null, _) =>
          false
        case _ =>
          true
      }
    if args.isEmpty then
      Seq(Const(null, c.ptype))
    else
      args

  /** The first argument that is not NULL: each argument fills the NULLs left by those before it */
  private def coalesce(c: Coalesce, input: IndexedSeq[ColumnVector], rows: Int)(using
      Bounds
  ): Operand =
    val args = coalesced(c)
    var acc  = evalColumn(args.head, c.ptype, input, rows)
    try
      args
        .tail
        .foreach { arg =>
          if acc.hasNulls then
            withOperand(evalAs(arg, c.ptype, input, rows)) { o =>
              val next =
                o match
                  case s: LitOperand =>
                    acc.replaceNulls(s.s)
                  case v: ColOperand =>
                    acc.replaceNulls(v.cv)
              acc.close()
              acc = next
            }
        }
      val out = acc
      acc = null
      col(out)
    finally
      if acc != null then
        acc.close()

  end coalesce

end GpuExprs
