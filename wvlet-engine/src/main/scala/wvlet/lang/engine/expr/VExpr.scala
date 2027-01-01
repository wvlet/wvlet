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
import wvlet.lang.engine.vector.*

import java.math.BigDecimal as JBigDecimal
import java.math.MathContext
import java.math.RoundingMode

/**
  * A compiled, bound expression evaluated one batch at a time. Each class defines its `id`, from
  * every field that affects the value, by which expressions are matched; `display` is its text for
  * plans and errors, and no decision reads it (`DisplayTextTest`)
  */
trait VExpr extends Identified:
  def ptype: PType
  def eval(b: Batch): Vec
  def display: String
  def children: Seq[VExpr] = Nil

  /** True when the value doesn't depend on the input rows */
  def isConstant: Boolean = children.nonEmpty && children.forall(_.isConstant)

  override def toString: String = display

object VExpr:
  /**
    * Whether `a` and `b` are equal (`==`) and call nothing volatile. A volatile expression
    * (`random()`) equals none, not even itself: two evaluations may differ, so it is never dropped
    * as a repeat or shared. `==` compares row functions' closures by reference, so it doesn't merge
    * calls over other subquery rows
    */
  def equal(a: VExpr, b: VExpr): Boolean = a == b && !RowFn.callsVolatile(a)

  /**
    * A constant of a known type as display text: as is, or quoted SQL-style when its text could
    * read as NULL, an empty value, or more than one value or expression (`'x:string),lit(y'`
    * against `'x', 'y'`), so that plans tell different values apart. A value whose type doesn't
    * settle its class takes [[ValueText.typed]] instead
    */
  def valueSig(v: Any): String =
    v match
      case s: String if s.isEmpty || s == "null" || s.exists(ValueText.isDelimiter) =>
        ValueText.quoted(s)
      case _: String | null =>
        String.valueOf(v)
      case _: Iterable[?] | _: Array[?] =>
        ValueText.typed(v)
      case d: Double =>
        ValueText.double(d)
      case other =>
        String.valueOf(other)

  /** A constant of type `t` as signature text */
  def valueSig(v: Any, t: PType): String =
    if t.isNested then
      ValueText.typed(v)
    else
      valueSig(v)

end VExpr

/** A reference to an input column */
case class ColRef(index: Int, ptype: PType, name: String) extends VExpr:
  def eval(b: Batch): Vec          = b.column(index)
  def id: ExprId                   = ExprId.of("col", ptype, index)
  def display: String              = s"#${index}"
  override def isConstant: Boolean = false

case class Const(value: Any, ptype: PType) extends VExpr:
  // Vectors are immutable, so the last vector built is reused for batches of the same size
  @volatile
  private var cached: Vec = null

  def eval(b: Batch): Vec =
    val c = cached
    if c != null && c.size == b.size then
      c
    else
      val v = Vec.constant(ptype, value, b.size)
      cached = v
      v

  def display: String              = s"lit(${text}:${ptype})"
  def id: ExprId                   = ExprId.of("const", ptype, IdKey.value(value))
  override def isConstant: Boolean = true

  // Passes match expressions by == too (CommonSubexpressions), and Scala's == takes List(1) and
  // List(1L), or 0.0 and -0.0 in a list, as equal: a value whose type doesn't settle its class is
  // compared as it is written
  private def text: String = VExpr.valueSig(value, ptype)

  override def equals(o: Any): Boolean =
    o match
      case c: Const =>
        (
          c eq this
        ) ||
        c.ptype == ptype && (
          if ptype.isNested then
            c.text == text
          else if ptype == PType.Float64 then
            // By bits: 0.0 and -0.0 are equal, but not the same constant
            java.util.Objects.equals(c.value, value)
          else
            c.value == value
        )
      case _ =>
        false

  override def hashCode: Int =
    if ptype.isNested then
      text.hashCode
    else
      31 * value.## + ptype.hashCode

end Const

object Const:
  /** The text of a constant argument, such as the unit of date_trunc: None for NULL and columns */
  def textOf(e: VExpr): Option[String] =
    e match
      case Const(v, _) if v != null =>
        Some(v.toString)
      case _ =>
        None

/**
  * A cast to `ptype`. `checked` marks an explicit CAST, whose value must fit a DECIMAL's precision
  * ([[Kernels.cast]]); the binder's implicit casts to a common type are unchecked. With `textBytes`
  * (`integer_text_bytes`), an INTEGER or BIGINT cast to a string is written as ASCII bytes
  * ([[IntegerTextBytes]]) instead of one String per row
  */
case class CastExpr(
    child: VExpr,
    ptype: PType,
    tryCast: Boolean = false,
    checked: Boolean = false,
    textBytes: Boolean = false
) extends VExpr:
  override def children: Seq[VExpr] = Seq(child)
  def display: String               =
    val name =
      if tryCast then
        "try_cast"
      else
        "cast"
    val prefix =
      if checked then
        "checked_"
      else
        ""
    s"${prefix}${name}(${child.display} as ${ptype})"

  def id: ExprId = ExprId.of("cast", ptype, (tryCast, checked, textBytes), Seq(child))

  def eval(b: Batch): Vec =
    val v = child.eval(b)
    if v.ptype == ptype then
      v
    else if textBytes then
      IntegerTextBytes.cast(v, ptype, tryCast, checked)
    else
      Kernels.cast(v, ptype, tryCast, checked)

end CastExpr

enum ArithOp(val symbol: String):
  case Add    extends ArithOp("+")
  case Sub    extends ArithOp("-")
  case Mul    extends ArithOp("*")
  case Div    extends ArithOp("/")
  case IntDiv extends ArithOp("//")
  case Mod    extends ArithOp("%")

case class Arith(op: ArithOp, left: VExpr, right: VExpr, ptype: PType) extends VExpr:
  override def children: Seq[VExpr] = Seq(left, right)
  def display: String               = s"(${left.display}${op.symbol}${right.display})"
  def id: ExprId                    = ExprId.of("arith", ptype, op, Seq(left, right))
  def eval(b: Batch): Vec           = Kernels.arith(op, left.eval(b), right.eval(b), ptype)

case class Negate(child: VExpr) extends VExpr:
  override def children: Seq[VExpr] = Seq(child)
  def ptype: PType                  = child.ptype
  def display: String               = s"-(${child.display})"
  def id: ExprId                    = ExprId.of("negate", ptype, EmptyTuple, Seq(child))
  def eval(b: Batch): Vec           = Kernels.negate(child.eval(b))

enum CmpOp(val symbol: String):
  case Eq extends CmpOp("=")
  case Ne extends CmpOp("!=")
  case Lt extends CmpOp("<")
  case Le extends CmpOp("<=")
  case Gt extends CmpOp(">")
  case Ge extends CmpOp(">=")

  /** The operator with its operands swapped: `a < b` is `b > a` */
  def flip: CmpOp =
    this match
      case Lt =>
        Gt
      case Le =>
        Ge
      case Gt =>
        Lt
      case Ge =>
        Le
      case other =>
        other

  def test(c: Int): Boolean =
    this match
      case Eq =>
        c == 0
      case Ne =>
        c != 0
      case Lt =>
        c < 0
      case Le =>
        c <= 0
      case Gt =>
        c > 0
      case Ge =>
        c >= 0

end CmpOp

/** Comparison of two operands already cast to the same type */
case class Compare(op: CmpOp, left: VExpr, right: VExpr) extends VExpr:
  override def children: Seq[VExpr] = Seq(left, right)
  def ptype: PType                  = PType.Bool
  def display: String               = s"(${left.display}${op.symbol}${right.display})"
  def id: ExprId                    = ExprId.of("compare", ptype, op, Seq(left, right))
  // Constant operands are evaluated once and compared as scalars
  private lazy val leftScalar: Option[Any]  = Kernels.scalarOf(left)
  private lazy val rightScalar: Option[Any] = Kernels.scalarOf(right)

  def eval(b: Batch): Vec =
    rightScalar match
      case Some(v) if leftScalar.isEmpty =>
        Kernels.compareScalar(op, left.eval(b), v, right.ptype)
      case _ =>
        leftScalar match
          case Some(v) if rightScalar.isEmpty =>
            Kernels.compareScalar(op.flip, right.eval(b), v, left.ptype)
          case _ =>
            Kernels.compare(op, left.eval(b), right.eval(b))

/** IS [NOT] DISTINCT FROM: NULL-safe equality */
case class NullSafeDistinct(left: VExpr, right: VExpr, negate: Boolean) extends VExpr:
  override def children: Seq[VExpr] = Seq(left, right)
  def ptype: PType                  = PType.Bool
  def display: String               = s"distinct_from(${left.display},${right.display},${negate})"
  def id: ExprId                    = ExprId.of("distinct_from", ptype, negate, Seq(left, right))
  def eval(b: Batch): Vec           =
    val l   = left.eval(b)
    val r   = right.eval(b)
    val out = new Array[Boolean](b.size)
    var i   = 0
    while i < b.size do
      val a        = l.get(i)
      val c        = r.get(i)
      val distinct =
        if a == null && c == null then
          false
        else if a == null || c == null then
          true
        else
          ValueOps.compare(a, c) != 0
      out(i) = distinct != negate
      i += 1
    BoolVec(out, null)

case class AndExpr(left: VExpr, right: VExpr) extends VExpr:
  override def children: Seq[VExpr] = Seq(left, right)
  def ptype: PType                  = PType.Bool
  def display: String               = s"(${left.display} and ${right.display})"
  def id: ExprId                    = ExprId.of("and", ptype, EmptyTuple, Seq(left, right))
  // The right side matters only where the left isn't FALSE
  def eval(b: Batch): Vec =
    val l = Kernels.asBool(left.eval(b))
    Kernels.and(l, Guarded(b, PType.Bool, Guarded.isNot(l, false))(right.eval))

case class OrExpr(left: VExpr, right: VExpr) extends VExpr:
  override def children: Seq[VExpr] = Seq(left, right)
  def ptype: PType                  = PType.Bool
  def display: String               = s"(${left.display} or ${right.display})"
  def id: ExprId                    = ExprId.of("or", ptype, EmptyTuple, Seq(left, right))
  // The right side matters only where the left isn't TRUE
  def eval(b: Batch): Vec =
    val l = Kernels.asBool(left.eval(b))
    Kernels.or(l, Guarded(b, PType.Bool, Guarded.isNot(l, true))(right.eval))

case class NotExpr(child: VExpr) extends VExpr:
  override def children: Seq[VExpr] = Seq(child)
  def ptype: PType                  = PType.Bool
  def display: String               = s"not(${child.display})"
  def id: ExprId                    = ExprId.of("not", ptype, EmptyTuple, Seq(child))
  def eval(b: Batch): Vec           =
    val v = Kernels.asBool(child.eval(b))
    val n = v.size
    val o = new Array[Boolean](n)
    var i = 0
    while i < n do
      o(i) = !v.values(i)
      i += 1
    BoolVec(o, v.nulls)

/**
  * `x IS NULL` (or IS NOT NULL with `negate`). With `deferred` (`deferred_null_checks`), a column
  * reference not gathered yet is answered from its positions and source ([[DeferredNullChecks]])
  */
case class IsNullExpr(child: VExpr, negate: Boolean, deferred: Boolean = false) extends VExpr:
  override def children: Seq[VExpr] = Seq(child)
  def ptype: PType                  = PType.Bool
  def display: String               = s"is_null(${child.display},${negate})"
  def id: ExprId                    = ExprId.of("is_null", ptype, negate, Seq(child))
  def eval(b: Batch): Vec           =
    if deferred then
      val d = DeferredNullChecks.eval(child, negate, b)
      if d != null then
        return d
    val v = child.eval(b)
    val o = new Array[Boolean](b.size)
    var i = 0
    while i < b.size do
      o(i) = v.isNull(i) != negate
      i += 1
    BoolVec(o, null)

/**
  * `x IN (constants...)`, with SQL NULL semantics: unknown for a NULL `x`, or for a missing `x`
  * when a value is NULL. Over no values at all (an empty subquery), IN is FALSE and NOT IN TRUE,
  * NULL `x` included. With `substringRegions` (`substring_in_lists`), `substring(s, k, n) IN ('a',
  * ...)` with constant `k >= 1` and `n >= 0` and string values compares each string's region with
  * the values, without building the substrings ([[SubstringInList]], TPC-H q22)
  */
case class InList(
    child: VExpr,
    values: Set[Any],
    hasNullValue: Boolean,
    negate: Boolean,
    substringRegions: Boolean = false,
    asciiBytes: Boolean = false
) extends VExpr:
  override def children: Seq[VExpr] = Seq(child)
  def ptype: PType                  = PType.Bool
  // So that plans tell lists apart, a NULL in the list is
  // marked (it changes the value where no value matches), and values that could read as another
  // list are quoted: `in (1)` vs `in (1, null)`, and `in ('x,y')` vs `in ('x', 'y')`
  def display: String =
    val nullMarker =
      if hasNullValue then
        Iterator("null")
      else
        Iterator.empty
    val vs = values.iterator.map(VExpr.valueSig(_, child.ptype)) ++ nullMarker
    s"in(${child.display},${vs.mkString(",")},${negate})"

  def id: ExprId = ExprId.of("in", ptype, (IdKey.values(values), hasNullValue, negate), Seq(child))

  // Set.contains compares with Scala's `==`, which finds a NaN unequal to itself
  private val nanValue: Boolean = values.exists {
    case d: Double =>
      d != d
    case _ =>
      false
  }

  // Equal intervals may have other fields: `1 month` and `30 days`
  private val intervalKeys: Set[Interval.Key] =
    if child.ptype == PType.IntervalT then
      values.collect { case i: Interval =>
        Interval.key(i)
      }
    else
      Set.empty

  // The substring the values are compared against by region, when `substringRegions` applies
  private lazy val region: SubstringInList =
    if substringRegions then
      SubstringInList.of(child, values)
    else
      null

  // The values in a table that rows held as ASCII bytes probe, when `asciiBytes` applies
  private lazy val asciiSet: AsciiByteReaders.StringSet =
    if asciiBytes && values.nonEmpty && values.forall(_.isInstanceOf[String]) then
      AsciiByteReaders.StringSet.of(values)
    else
      null

  def eval(b: Batch): Vec =
    val r = region
    if r != null then
      r.eval(b, hasNullValue, negate)
    else
      val v = child.eval(b)
      val s = asciiSet
      val o =
        if s != null then
          s.eval(v, b.size, hasNullValue, negate)
        else
          null
      if o != null then
        o
      else
        eachValue(v, b)

  private def eachValue(v: Vec, b: Batch): Vec =
    val o                     = new Array[Boolean](b.size)
    var nulls: Array[Boolean] = null
    val noValues              = values.isEmpty && !hasNullValue
    var i                     = 0
    while i < b.size do
      val x = v.get(i)
      if x == null then
        if noValues then
          o(i) = negate
        else
          if nulls == null then
            nulls = new Array[Boolean](b.size)
          nulls(i) = true
      else
        val found =
          values.contains(x) ||
            nanValue && (
              x match
                case d: Double =>
                  d != d
                case _ =>
                  false
            ) ||
            intervalKeys.nonEmpty && (
              x match
                case iv: Interval =>
                  intervalKeys.contains(Interval.key(iv))
                case _ =>
                  false
            )
        if !found && hasNullValue then
          if nulls == null then
            nulls = new Array[Boolean](b.size)
          nulls(i) = true
        else
          o(i) = found != negate
      end if
      i += 1
    end while
    BoolVec(o, nulls)

  end eachValue

end InList

/** `x IN (exprs...)` for non-constant lists: an OR of equalities */
case class InExprs(child: VExpr, list: Seq[VExpr], negate: Boolean) extends VExpr:
  override def children: Seq[VExpr] = child +: list
  def ptype: PType                  = PType.Bool
  def id: ExprId                    = ExprId.of("in_exprs", ptype, negate, children)
  def display: String = s"in_exprs(${child.display},${list.map(_.display).mkString(",")},${negate})"
  def eval(b: Batch): Vec =
    val ors: VExpr = list
      .map(e => Compare(CmpOp.Eq, child, e): VExpr)
      .reduce((a, c) => OrExpr(a, c))
    val r = ors.eval(b)
    if negate then
      NotExpr(Materialized(r)).eval(b)
    else
      r

/** An already evaluated vector (used for composing kernels) */
case class Materialized(v: Vec) extends VExpr:
  def ptype: PType        = v.ptype
  def eval(b: Batch): Vec = v
  def display: String     = s"materialized@${System.identityHashCode(v)}"
  def id: ExprId          = ExprId.of("materialized", ptype, IdKey.reference(v))

/**
  * CASE WHEN c1 THEN r1 ... ELSE e END; results are cast to ptype. With `maskNulls`
  * (`masked_case_when`), a CASE of one WHEN without ELSE (or ELSE NULL) is its THEN vector with the
  * rows whose condition doesn't hold set to NULL, sharing the THEN values instead of copying them
  * through the per-row branch choice (TPC-DS q02's `sum(case when d_day_name = 'Sunday' then
  * sales_price else null end)`). With `selectConsts` (`const_case_select`), a CASE of one WHEN
  * whose THEN and ELSE are non-NULL constants picks one of the two values per row from the
  * condition, without the branch choice's per-row source index (TPC-DS q97's `sum(case when c then
  * 1 else 0 end)`). With `lookup` (`case_lookup`), a CASE whose conditions all test one string or
  * integer operand for equality with constants evaluates the operand once and finds each row's
  * branch in a table ([[CaseWhen.Lookup]]), instead of one comparison pass per WHEN
  */
case class CaseWhen(
    whens: Seq[(VExpr, VExpr)],
    elseExpr: Option[VExpr],
    ptype: PType,
    maskNulls: Boolean = false,
    selectConsts: Boolean = false,
    lookup: Boolean = false
) extends VExpr:
  override def children: Seq[VExpr] = whens.flatMap(w => Seq(w._1, w._2)) ++ elseExpr.toSeq
  def display: String               =
    val ws = whens.map((c, r) => s"${c.display}->${r.display}").mkString(",")
    s"case(${ws};${elseExpr.map(_.display)})"

  def id: ExprId = ExprId.of("case", ptype, (whens.size, elseExpr.isDefined), children)

  /** Whether eval masks the THEN vector of the only WHEN ([[CaseWhen.masked]]) */
  private val masked: Boolean =
    maskNulls && whens.size == 1 &&
      elseExpr.forall {
        case Const(null, _) =>
          true
        case _ =>
          false
      }

  /**
    * The THEN and ELSE values, cast to ptype, as one-row vectors of a typed layout, when eval picks
    * between them per row ([[CaseWhen.select]]); otherwise null
    */
  private val consts: (Vec, Vec) =
    if !selectConsts || whens.size != 1 then
      null
    else
      (whens.head._2, elseExpr) match
        case (Const(t, tt), Some(Const(e, et))) if t != null && e != null =>
          // A constant that doesn't cast keeps the branch choice, which casts it only when some
          // row takes it
          try
            val tv = Kernels.castTo(Vec.constant(tt, t, 1), ptype)
            val ev = Kernels.castTo(Vec.constant(et, e, 1), ptype)
            if CaseWhen.hasLayout(tv, ptype) && CaseWhen.hasLayout(ev, ptype) && tv.nulls == null &&
              ev.nulls == null
            then
              (tv, ev)
            else
              null
          catch
            case scala.util.control.NonFatal(_) =>
              null
        case _ =>
          null

  /** The branch table of the conditions when eval looks them up; otherwise null */
  private lazy val table: CaseWhen.Lookup =
    if lookup then
      CaseWhen.Lookup.of(whens.map(_._1))
    else
      null

  def eval(b: Batch): Vec =
    if consts != null then
      CaseWhen.select(b, whens.head._1, consts._1, consts._2, ptype)
    else if masked then
      CaseWhen.masked(b, whens.head._1, whens.head._2, ptype)
    else if table != null then
      val chosen = table.choose(b)
      if chosen == null then
        evalBranches(b)
      else
        val m      = whens.size
        val picked = new Array[Boolean](m + 1)
        var i      = 0
        while i < chosen.length do
          picked(chosen(i)) = true
          i += 1
        fillBranches(b, chosen, picked)
    else
      evalBranches(b)

  private def evalBranches(b: Batch): Vec =
    val n = b.size
    val m = whens.size
    // The branch each row takes; m is the ELSE branch
    val chosen  = Vec.filledInts(n, m)
    val picked  = new Array[Boolean](m + 1)
    var pending = n
    var k       = 0
    while k < m && pending > 0 do
      // A later condition matters only on the rows no earlier one took
      val cond = whens(k)._1
      val c    = Kernels.asBool(
        if k == 0 then
          cond.eval(b)
        else
          Guarded(b, PType.Bool, Guarded.rowsOf(chosen, m))(cond.eval)
      )
      val cv = c.values
      val cn = c.nulls
      var i  = 0
      while i < n do
        if chosen(i) == m && cv(i) && (cn == null || !cn(i)) then
          chosen(i) = k
          pending -= 1
          picked(k) = true
        i += 1
      k += 1
    picked(m) = pending > 0
    fillBranches(b, chosen, picked)

  end evalBranches

  /**
    * The output for the branch each row takes (`chosen`, with ELSE as `whens.size`), evaluating
    * only the branches some row takes (`picked`). A null source yields NULL (no ELSE)
    */
  private def fillBranches(b: Batch, chosen: Array[Int], picked: Array[Boolean]): Vec =
    val n    = b.size
    val m    = whens.size
    val srcs = new Array[Vec](m + 1)
    var k    = 0
    while k < m do
      if picked(k) then
        srcs(k) = CaseWhen.evalGuarded(whens(k)._2, b, ptype, chosen, k)
      k += 1
    if picked(m) then
      elseExpr.foreach(e => srcs(m) = CaseWhen.evalGuarded(e, b, ptype, chosen, m))
    CaseWhen.fill(ptype, n, chosen, srcs, picked)

end CaseWhen

object CaseWhen:

  /** Fewer WHENs than this are compared one pass each: a table pays off only over several */
  private val MinLookupWhens = 3

  /**
    * The WHEN conditions `x = c1`, `x = c2`, ... of one deterministic operand `x` of type string,
    * INTEGER, or BIGINT, as a table from each constant to the first WHEN that tests it
    */
  private[expr] final class Lookup(
      operand: VExpr,
      strs: java.util.HashMap[String, Integer],
      longs: Array[Long],
      longWhens: Array[Int],
      m: Int
  ):

    /**
      * The branch of each row (m for ELSE, and for a NULL operand, which no condition takes), or
      * null when the operand's vector has another layout
      */
    def choose(b: Batch): Array[Int] =
      val n      = b.size
      val chosen = new Array[Int](n)
      operand.eval(b) match
        case v: StrVec if strs != null =>
          val x     = v.values
          val nulls = v.nulls
          var i     = 0
          while i < n do
            chosen(i) =
              if nulls != null && nulls(i) then
                m
              else
                val k = strs.get(x(i))
                if k == null then
                  m
                else
                  k.intValue
            i += 1
          chosen
        case v: IntVec if longs != null =>
          val x     = v.values
          val nulls = v.nulls
          var i     = 0
          while i < n do
            chosen(i) =
              if nulls != null && nulls(i) then
                m
              else
                whenOf(x(i).toLong)
            i += 1
          chosen
        case v: LongVec if longs != null && !v.ptype.isDecimal =>
          val x     = v.values
          val nulls = v.nulls
          var i     = 0
          while i < n do
            chosen(i) =
              if nulls != null && nulls(i) then
                m
              else
                whenOf(x(i))
            i += 1
          chosen
        case _ =>
          null
      end match

    end choose

    private def whenOf(x: Long): Int =
      val j = java.util.Arrays.binarySearch(longs, x)
      if j < 0 then
        m
      else
        longWhens(j)

  end Lookup

  /**
    * The operand and the constants of the conditions `x = c1`, `x = c2`, ... when all are equality
    * tests of one operand `x`, which isn't volatile, with constants of its type other than NULL.
    * Only literal constants: evaluating a constant expression here could fail a CASE that its
    * comparisons would never reach
    */
  private[expr] def constantTests(conds: Seq[VExpr]): Option[(VExpr, IndexedSeq[Any])] =
    val tests = conds.collect {
      case Compare(CmpOp.Eq, l, Const(c, t)) if t == l.ptype && !l.isInstanceOf[Const] =>
        (l, c)
      case Compare(CmpOp.Eq, Const(c, t), r) if t == r.ptype && !r.isInstanceOf[Const] =>
        (r, c)
    }
    tests
      .headOption
      .map(_._1)
      .filter(operand =>
        tests.size == conds.size && tests.forall((x, c) => x == operand && c != null) &&
          !RowFn.callsVolatile(operand)
      )
      .map(_ -> tests.map(_._2).toIndexedSeq)

  /** The first WHEN that tests each constant, sorted by the constant */
  private[expr] def firstWhens(consts: IndexedSeq[Any]): Array[(Long, Int)] = consts
    .zipWithIndex
    .map((c, k) => (ValueOps.toLong(c), k))
    .groupBy(_._1)
    .map((c, ks) => (c, ks.map(_._2).min))
    .toArray
    .sortBy(_._1)

  object Lookup:
    /** The table of `conds`, or null when they are not all equality tests of one operand */
    def of(conds: Seq[VExpr]): Lookup =
      if conds.size < MinLookupWhens then
        return null
      constantTests(conds) match
        case Some((operand, consts)) if operand.ptype == PType.Str =>
          val strs = java.util.HashMap[String, Integer]()
          consts.zipWithIndex.foreach((c, k) => strs.putIfAbsent(c.toString, k))
          Lookup(operand, strs, null, null, conds.size)
        case Some((operand, consts))
            if operand.ptype == PType.Int32 || operand.ptype == PType.Int64 =>
          val firsts = firstWhens(consts)
          Lookup(operand, null, firsts.map(_._1), firsts.map(_._2), conds.size)
        case _ =>
          null

    end of

  end Lookup

  /**
    * CASE WHEN cond THEN a ELSE b END for constants a and b (one-row vectors of the output layout):
    * a where cond is true, b elsewhere (false or NULL)
    */
  private def select(b: Batch, cond: VExpr, a: Vec, e: Vec, ptype: PType): Vec =
    val n  = b.size
    val c  = Kernels.asBool(cond.eval(b))
    val cv = c.values
    val cn = c.nulls
    (a, e) match
      case (x: BoolVec, y: BoolVec) =>
        val t   = x.values(0)
        val f   = y.values(0)
        val out = new Array[Boolean](n)
        var i   = 0
        while i < n do
          out(i) =
            if taken(cv, cn, i) then
              t
            else
              f
          i += 1
        BoolVec(out, null)
      case (x: IntVec, y: IntVec) =>
        val t   = x.values(0)
        val f   = y.values(0)
        val out = new Array[Int](n)
        var i   = 0
        while i < n do
          out(i) =
            if taken(cv, cn, i) then
              t
            else
              f
          i += 1
        IntVec(ptype, out, null)
      case (x: LongVec, y: LongVec) =>
        val t   = x.values(0)
        val f   = y.values(0)
        val out = new Array[Long](n)
        var i   = 0
        while i < n do
          out(i) =
            if taken(cv, cn, i) then
              t
            else
              f
          i += 1
        LongVec(ptype, out, null)
      case (x: DoubleVec, y: DoubleVec) =>
        val t   = x.values(0)
        val f   = y.values(0)
        val out = new Array[Double](n)
        var i   = 0
        while i < n do
          out(i) =
            if taken(cv, cn, i) then
              t
            else
              f
          i += 1
        DoubleVec(out, null)
      case (x: StrVec, y: StrVec) =>
        val t   = x.values(0)
        val f   = y.values(0)
        val out = new Array[String](n)
        var i   = 0
        while i < n do
          out(i) =
            if taken(cv, cn, i) then
              t
            else
              f
          i += 1
        StrVec(out, null)
      case _ =>
        throw IllegalStateException(s"No select kernel for ${a} and ${e}")
    end match

  end select

  /** Whether row i of a condition is true (not false or NULL) */
  private inline def taken(cv: Array[Boolean], cn: Array[Boolean], i: Int): Boolean =
    cv(i) && (cn == null || !cn(i))

  /**
    * CASE WHEN cond THEN value END: the value vector with NULL where cond isn't true. The value is
    * evaluated only when some row takes it, as with the branch choice. Layouts without typed arrays
    * (wide decimals, nested values) fill from the evaluated value like the branch choice
    */
  private def masked(b: Batch, cond: VExpr, value: VExpr, ptype: PType): Vec =
    val n     = b.size
    val c     = Kernels.asBool(cond.eval(b))
    val cv    = c.values
    val cn    = c.nulls
    val nulls = new Array[Boolean](n)
    var taken = 0
    var i     = 0
    while i < n do
      val t = cv(i) && (cn == null || !cn(i))
      nulls(i) = !t
      if t then
        taken += 1
      i += 1
    if taken == 0 then
      Vec.nullVec(ptype, n)
    else
      // Branch 0 for the rows the condition takes, the missing ELSE (NULL) for the others
      def chooseRows(v: Vec): Vec =
        val chosen = new Array[Int](n)
        var j      = 0
        while j < n do
          if nulls(j) then
            chosen(j) = 1
          j += 1
        fill(ptype, n, chosen, Array(v, null), Array(true, true))
      // The value matters only on the rows that take it
      Guarded(b, ptype, nulls.map(!_))(evalBranch(value, _, ptype)) match
        case null =>
          Vec.nullVec(ptype, n)
        case v if taken == n =>
          v
        case v if v.size == n && hasLayout(v, ptype) =>
          val vn = v.nulls
          if vn != null then
            i = 0
            while i < n do
              nulls(i) = nulls(i) || vn(i)
              i += 1
          v match
            case x: BoolVec =>
              BoolVec(x.values, nulls)
            case x: IntVec =>
              IntVec(ptype, x.values, nulls)
            case x: LongVec =>
              LongVec(ptype, x.values, nulls)
            case x: DoubleVec =>
              DoubleVec(x.values, nulls)
            case x: StrVec =>
              // Without codes: a NULL row would need code -1
              StrVec(x.values, nulls)
            case other =>
              chooseRows(other)
        case v =>
          chooseRows(v)
      end match
    end if

  end masked

  /** A branch's values over the rows that take it (`chosen(i) == k`) ([[Guarded]]) */
  private def evalGuarded(e: VExpr, b: Batch, ptype: PType, chosen: Array[Int], k: Int): Vec =
    Guarded(b, ptype, Guarded.rowsOf(chosen, k))(evalBranch(e, _, ptype))

  /** A branch's values cast to ptype, or null for a NULL literal (which yields NULL rows) */
  private[expr] def evalBranch(e: VExpr, b: Batch, ptype: PType): Vec =
    e match
      case Const(null, _) =>
        null
      case _ =>
        Kernels.castTo(e.eval(b), ptype)

  /**
    * The output of a CASE WHEN: row i is row i of `srcs(chosen(i))`. Values are copied between
    * arrays of the same physical type, without boxing, when every taken source has the output
    * layout; other layouts (wide decimals, nested values) go through a row-wise builder
    */
  private[expr] def fill(
      ptype: PType,
      n: Int,
      chosen: Array[Int],
      srcs: Array[Vec],
      picked: Array[Boolean]
  ): Vec =
    var first: Vec = null
    var nullable   = false
    var typed      = true
    var taken      = 0
    var k          = 0
    while k < srcs.length do
      if picked(k) then
        taken += 1
        val s = srcs(k)
        if s == null then
          nullable = true
        else
          if first == null then
            first = s
          if s.nulls != null then
            nullable = true
          typed = typed && hasLayout(s, ptype)
      k += 1
    if first == null then
      Vec.nullVec(ptype, n)
    else if taken == 1 then
      // Every row takes one branch: its vector (already cast to ptype) is the result
      first
    else if !typed then
      rowFill(ptype, n, chosen, srcs)
    else
      val nulls =
        if nullable then
          fillNulls(n, chosen, srcs)
        else
          null
      // The value slot of a NULL row is unspecified, so a missing source reads any taken one
      def src(j: Int): Vec =
        if srcs(j) == null then
          first
        else
          srcs(j)
      first match
        case _: BoolVec =>
          val vs  = Array.tabulate(srcs.length)(src(_).asInstanceOf[BoolVec].values)
          val out = new Array[Boolean](n)
          var i   = 0
          while i < n do
            out(i) = vs(chosen(i))(i)
            i += 1
          BoolVec(out, nulls)
        case _: IntVec =>
          val vs  = Array.tabulate(srcs.length)(src(_).asInstanceOf[IntVec].values)
          val out = new Array[Int](n)
          var i   = 0
          while i < n do
            out(i) = vs(chosen(i))(i)
            i += 1
          IntVec(ptype, out, nulls)
        case _: LongVec =>
          val vs  = Array.tabulate(srcs.length)(src(_).asInstanceOf[LongVec].values)
          val out = new Array[Long](n)
          var i   = 0
          while i < n do
            out(i) = vs(chosen(i))(i)
            i += 1
          LongVec(ptype, out, nulls)
        case _: DoubleVec =>
          val vs  = Array.tabulate(srcs.length)(src(_).asInstanceOf[DoubleVec].values)
          val out = new Array[Double](n)
          var i   = 0
          while i < n do
            out(i) = vs(chosen(i))(i)
            i += 1
          DoubleVec(out, nulls)
        case _: StrVec =>
          val vs  = Array.tabulate(srcs.length)(src(_).asInstanceOf[StrVec].values)
          val out = new Array[String](n)
          var i   = 0
          while i < n do
            out(i) = vs(chosen(i))(i)
            i += 1
          StrVec(out, nulls)
        case _ =>
          rowFill(ptype, n, chosen, srcs)
      end match
    end if

  end fill

  /** True when the vector stores values in the typed array of the output type */
  private[expr] def hasLayout(v: Vec, ptype: PType): Boolean =
    v match
      case _: BoolVec =>
        ptype == PType.Bool
      case i: IntVec =>
        i.ptype == ptype
      // Long-backed decimals hold unscaled values at the output scale only for the same type
      case l: LongVec =>
        l.ptype == ptype
      case _: DoubleVec =>
        ptype == PType.Float64
      case _: StrVec =>
        ptype == PType.Str
      case _ =>
        false

  private def fillNulls(n: Int, chosen: Array[Int], srcs: Array[Vec]): Array[Boolean] =
    val nullArrs = new Array[Array[Boolean]](srcs.length)
    val missing  = new Array[Boolean](srcs.length)
    var k        = 0
    while k < srcs.length do
      if srcs(k) == null then
        missing(k) = true
      else
        nullArrs(k) = srcs(k).nulls
      k += 1
    val out = new Array[Boolean](n)
    var any = false
    var i   = 0
    while i < n do
      val c      = chosen(i)
      val ns     = nullArrs(c)
      val isNull = missing(c) || (ns != null && ns(i))
      out(i) = isNull
      any = any | isNull
      i += 1
    if any then
      out
    else
      null

  private def rowFill(ptype: PType, n: Int, chosen: Array[Int], srcs: Array[Vec]): Vec =
    val out = VecBuilder(ptype, n)
    var i   = 0
    while i < n do
      val s = srcs(chosen(i))
      if s == null then
        out.addNull()
      else
        out.add(s.get(i))
      i += 1
    out.result()

end CaseWhen

case class Coalesce(args: Seq[VExpr], ptype: PType) extends VExpr:
  override def children: Seq[VExpr] = args
  def display: String               = s"coalesce(${args.map(_.display).mkString(",")})"
  def id: ExprId                    = ExprId.of("coalesce", ptype, EmptyTuple, args)

  // NULL literals never supply a value
  private val inputs: Array[VExpr] =
    args
      .filter {
        case Const(null, _) =>
          false
        case _ =>
          true
      }
      .toArray

  def eval(b: Batch): Vec =
    val n = b.size
    val m = inputs.length
    // The argument each row takes; m means every argument is NULL
    val chosen  = Vec.filledInts(n, m)
    val picked  = new Array[Boolean](m + 1)
    val srcs    = new Array[Vec](m + 1)
    var pending = n
    var k       = 0
    // Later arguments are evaluated only while some rows are still NULL
    while k < m && pending > 0 do
      // A later argument matters only on the rows still NULL
      val arg = inputs(k)
      val v   =
        if k == 0 then
          Kernels.castTo(arg.eval(b), ptype)
        else
          Guarded(b, ptype, Guarded.rowsOf(chosen, m))(x => Kernels.castTo(arg.eval(x), ptype))
      val ns = v.nulls
      srcs(k) = v
      var i = 0
      while i < n do
        if chosen(i) == m && (ns == null || !ns(i)) then
          chosen(i) = k
          pending -= 1
          picked(k) = true
        i += 1
      k += 1
    picked(m) = pending > 0
    CaseWhen.fill(ptype, n, chosen, srcs, picked)

  end eval

end Coalesce

case class LikeExpr(
    child: VExpr,
    pattern: String,
    negate: Boolean,
    caseInsensitive: Boolean = false,
    escape: Option[Char] = None
) extends VExpr:
  override def children: Seq[VExpr] = Seq(child)
  def ptype: PType                  = PType.Bool
  // The escape character changes what the pattern matches: `'a!%' escape '!'` matches `a%` only
  def display: String =
    val esc = escape.map(e => s",escape=${VExpr.valueSig(e.toString)}").getOrElse("")
    s"like(${child.display},${VExpr.valueSig(pattern)},${negate},${caseInsensitive}${esc})"

  def id: ExprId = ExprId.of("like", ptype, (pattern, negate, caseInsensitive, escape), Seq(child))

  private val matcher: String => Boolean = LikeMatcher.compile(pattern, caseInsensitive, escape)
  // The byte matcher for vectors held as bytes (`plain_string_bytes`), null for String-only patterns
  private val bytesMatcher: LikeBytes = LikeBytes.compile(pattern, caseInsensitive, escape)
  def eval(b: Batch): Vec             =
    val v  = Kernels.asStrVec(child.eval(b))
    val o  = new Array[Boolean](b.size)
    var i  = 0
    val hb = v.bytesView
    if bytesMatcher != null && hb != null then
      val bytes = hb.data
      val offs  = hb.offsets
      while i < b.size do
        if !v.isNull(i) then
          val r = hb.rowOf(i)
          o(i) = bytesMatcher.matches(bytes, offs(r), offs(r + 1)) != negate
        i += 1
    else
      while i < b.size do
        if !v.isNull(i) then
          o(i) = matcher(v.values(i)) != negate
        i += 1
    BoolVec(o, v.nulls)

end LikeExpr

object LikeMatcher:
  def compile(pattern: String, caseInsensitive: Boolean, escape: Option[Char]): String => Boolean =
    val hasEscape = escape.isDefined
    escape.foreach(checkTrailingEscape(pattern, _))
    // Fast paths for prefix/suffix/contains patterns
    if !hasEscape && !caseInsensitive && !pattern.contains('_') then
      val parts = pattern.split("%", -1)
      if parts.length == 1 then
        return (s: String) => s == pattern
      else if parts.length == 2 && parts(0).isEmpty && parts(1).isEmpty then
        return (_: String) => true
      else if parts.length == 2 && parts(1).isEmpty then
        val p = parts(0)
        return (s: String) => s.startsWith(p)
      else if parts.length == 2 && parts(0).isEmpty then
        val p = parts(1)
        return (s: String) => s.endsWith(p)
      else if parts.length == 3 && parts(0).isEmpty && parts(2).isEmpty then
        val p = parts(1)
        return (s: String) => s.contains(p)
      else
        // Sequence of fragments
        val first = parts.head
        val last  = parts.last
        val mids  = parts.slice(1, parts.length - 1)
        return (s: String) =>
          if !s.startsWith(first) || !s.endsWith(last) || s.length < first.length + last.length then
            false
          else
            var pos = first.length
            val end = s.length - last.length
            var ok  = true
            var k   = 0
            while ok && k < mids.length do
              val m = mids(k)
              val i = s.indexOf(m, pos)
              if i < 0 || i + m.length > end then
                ok = false
              else
                pos = i + m.length
              k += 1
            ok
      end if
    end if
    val sb = StringBuilder()
    if caseInsensitive then
      sb.append("(?is)")
    else
      sb.append("(?s)")
    var i = 0
    while i < pattern.length do
      val c = pattern.charAt(i)
      if hasEscape && c == escape.get && i + 1 < pattern.length then
        sb.append(RegexOptions.quote(pattern.charAt(i + 1).toString))
        i += 1
      else if c == '%' then
        sb.append(".*")
      else if c == '_' then
        sb.append(".")
      else
        sb.append(RegexOptions.quote(c.toString))
      i += 1
    val re = java.util.regex.Pattern.compile(sb.toString)
    (s: String) => re.matcher(s).matches()

  end compile

  /** A pattern can't end with an escape that escapes nothing, as in DuckDB */
  private def checkTrailingEscape(pattern: String, escape: Char): Unit =
    var i = 0
    while i < pattern.length do
      if pattern.charAt(i) == escape then
        if i + 1 == pattern.length then
          throw StatusCode
            .INVALID_ARGUMENT
            .newException(
              s"LIKE pattern '${pattern}' must not end with its escape character '${escape}'"
            )
        i += 2
      else
        i += 1

end LikeMatcher

object Kernels:
  private val DivContext = MathContext(38, RoundingMode.HALF_UP)

  def orNulls(a: Array[Boolean], b: Array[Boolean], n: Int): Array[Boolean] =
    // Null arrays are immutable, so a shared one (x op x, or two compares of one column) is reused
    if a == null || (a eq b) then
      b
    else if b == null then
      a
    else
      val o = new Array[Boolean](n)
      var i = 0
      while i < n do
        o(i) = a(i) || b(i)
        i += 1
      o

  def asBool(v: Vec): BoolVec =
    v match
      case b: BoolVec =>
        b
      case other =>
        castTo(other, PType.Bool).asInstanceOf[BoolVec]

  def asStrVec(v: Vec): StrVec =
    v match
      case s: StrVec =>
        s
      case other =>
        castTo(other, PType.Str).asInstanceOf[StrVec]

  def asLongs(v: Vec): Array[Long] =
    v match
      case l: LongVec if !l.ptype.isDecimal =>
        l.values
      case i: IntVec =>
        val o = new Array[Long](i.size)
        var k = 0
        while k < o.length do
          o(k) = i.values(k)
          k += 1
        o
      case other =>
        castTo(other, PType.Int64).asInstanceOf[LongVec].values

  def asDoubles(v: Vec): Array[Double] =
    v match
      case d: DoubleVec =>
        d.values
      case i: IntVec =>
        val o = new Array[Double](i.size)
        var k = 0
        while k < o.length do
          o(k) = i.values(k)
          k += 1
        o
      case l: LongVec if !l.ptype.isDecimal =>
        val o = new Array[Double](l.size)
        var k = 0
        while k < o.length do
          o(k) = l.values(k).toDouble
          k += 1
        o
      // Long-backed decimals: unscaled / 10^scale when that rounds correctly, else via BigDecimal
      case l: LongVec =>
        val o = decimalToDoubles(l.values, decimalScale(l))
        if o != null then
          o
        else
          rowDoubles(l)
      case other =>
        rowDoubles(other)

  private def rowDoubles(v: Vec): Array[Double] =
    val o = new Array[Double](v.size)
    var k = 0
    while k < o.length do
      val x = v.get(k)
      if x != null then
        o(k) = ValueOps.toDouble(x)
      k += 1
    o

  private val Pow10: Array[Long] =
    val a = new Array[Long](19)
    a(0) = 1L
    var i = 1
    while i < 19 do
      a(i) = a(i - 1) * 10L
      i += 1
    a

  /**
    * Unscaled Long values of a numeric vector at the given scale, or null when a value does not fit
    * in a Long
    */
  def asUnscaled(v: Vec, scale: Int): Array[Long] =
    v match
      case l: LongVec =>
        l.ptype match
          case PType.Decimal(_, s) =>
            if s == scale then
              l.values
            else if s < scale then
              val diff = scale - s
              if diff > 18 then
                return null
              val m = Pow10(diff)
              val o = new Array[Long](l.size)
              var k = 0
              while k < o.length do
                val x = l.values(k)
                val r = x * m
                if x != 0 && (r / m != x) then
                  return null
                o(k) = r
                k += 1
              o
            else
              null
          case _ =>
            scaleIntegral(l.values, scale)
      case i: IntVec =>
        scaleIntegral(asLongs(i), scale)
      case _ =>
        null

  private def scaleIntegral(values: Array[Long], scale: Int): Array[Long] =
    if scale == 0 then
      values
    else if scale > 18 then
      null
    else
      val m = Pow10(scale)
      val o = new Array[Long](values.length)
      var k = 0
      while k < o.length do
        val x = values(k)
        val r = x * m
        if x != 0 && (r / m != x) then
          return null
        o(k) = r
        k += 1
      o

  def asBig(v: Vec): Array[JBigDecimal] =
    val o = new Array[JBigDecimal](v.size)
    var k = 0
    while k < o.length do
      val x = v.get(k)
      if x != null then
        o(k) = ValueOps.toBigDecimal(x)
      k += 1
    o

  /** `v` in the type [[PType.compared]] gave: a boolean beside a number is an integer first */
  def comparedIn(v: Vec, to: PType): Vec =
    if v.ptype == PType.Bool && to.isNumeric then
      castTo(castTo(v, PType.Int32), to)
    else
      castTo(v, to)

  def castTo(v: Vec, to: PType): Vec =
    if v.ptype == to then
      v
    else
      cast(v, to, tryCast = false)

  /**
    * `v` as type `to`. With `checked` (an explicit CAST), a value that doesn't fit a DECIMAL's
    * precision fails, or is NULL with `tryCast`, as in DuckDB; implicit casts to a common type
    * always fit
    */
  def cast(v: Vec, to: PType, tryCast: Boolean, checked: Boolean = false): Vec =
    // Unscaled values of `d` as a vector, or the row-wise cast when some don't fit (checked)
    def unscaled(d: PType.Decimal, u: Array[Long]): Vec =
      if !checked || fitsPrecision(u, v.nulls, d.precision) then
        LongVec(d, u, v.nulls)
      else
        genericCast(v, to, tryCast, checked)
    (v, to) match
      // Every value of an untyped NULL vector is NULL
      case _ if v.ptype == PType.Null =>
        Vec.nullVec(to, v.size)
      case (l: LongVec, d: PType.Decimal) if l.ptype.isDecimal && decimalScale(l) > d.scale =>
        val u = scaleDown(l.values, decimalScale(l) - d.scale)
        if u != null then
          unscaled(d, u)
        else
          genericCast(v, to, tryCast, checked)
      case (l: LongVec, PType.Float64) if l.ptype.isDecimal =>
        val o = decimalToDoubles(l.values, decimalScale(l))
        if o != null then
          DoubleVec(o, l.nulls)
        else
          genericCast(v, to, tryCast)
      case (i: IntVec, PType.Int64) if i.ptype == PType.Int32 =>
        LongVec(PType.Int64, asLongs(i), i.nulls)
      case (d: DoubleVec, PType.Int32 | PType.Int64) =>
        if to == PType.Int32 then
          val o = new Array[Int](d.values.length)
          if roundDoubles(d, ints = true, (k, r) => o(k) = r.toInt) then
            IntVec(PType.Int32, o, d.nulls)
          else
            genericCast(v, to, tryCast, checked)
        else
          val o = new Array[Long](d.values.length)
          if roundDoubles(d, ints = false, (k, r) => o(k) = r) then
            LongVec(PType.Int64, o, d.nulls)
          else
            genericCast(v, to, tryCast, checked)
      case (i: IntVec, PType.Str) if i.ptype == PType.Int32 =>
        integerText(i.values.length, i.nulls, k => Integer.toString(i.values(k)))
      case (l: LongVec, PType.Str) if l.ptype == PType.Int64 =>
        integerText(l.values.length, l.nulls, k => java.lang.Long.toString(l.values(k)))
      case (_: IntVec | _: LongVec, PType.Float64)
          if !v.ptype.isDecimal && v.ptype != PType.Date && !v.ptype.isTimestamp =>
        DoubleVec(asDoubles(v), v.nulls)
      case (_, d: PType.Decimal) if v.ptype.isIntegral || v.ptype.isDecimal =>
        val u = asUnscaled(v, d.scale)
        if u != null then
          unscaled(d, u)
        else
          genericCast(v, to, tryCast, checked)
      case _ =>
        genericCast(v, to, tryCast, checked)
    end match

  end cast

  /**
    * Stores each non-NULL double rounded half to even, as `ValueOps.toLong` rounds it; false when
    * some value is NaN or past the long range (or the int range with `ints`), whose error the
    * row-wise cast reports
    */
  private def roundDoubles(d: DoubleVec, ints: Boolean, store: (Int, Long) => Unit): Boolean =
    val n     = d.values.length
    val nulls = d.nulls
    // Rounded values are whole, so these bounds are exact; NaN fails both comparisons
    val (lo, hi) =
      if ints then
        (Int.MinValue.toDouble, Int.MaxValue.toDouble + 1)
      else
        (-9.223372036854775808e18, 9.223372036854775808e18)
    var k = 0
    while k < n do
      if nulls == null || !nulls(k) then
        val r = Math.rint(d.values(k))
        if !(
            r >= lo && r < hi
          )
        then
          return false
        store(k, r.toLong)
      k += 1
    true

  /** The decimal text of integers, as `ValueOps.toStr` writes them, without boxing each one */
  private inline def integerText(n: Int, nulls: Array[Boolean], inline text: Int => String): Vec =
    val out = new Array[String](n)
    var k   = 0
    while k < n do
      if nulls == null || !nulls(k) then
        out(k) = text(k)
      k += 1
    StrVec(out, nulls)

  /** Whether every non-NULL unscaled value has at most `precision` digits */
  private def fitsPrecision(u: Array[Long], nulls: Array[Boolean], precision: Int): Boolean =
    if precision >= 19 then
      true
    else
      val limit = Pow10(precision)
      var i     = 0
      while i < u.length do
        val x = u(i)
        if (
            x >= limit || x <= -limit
          ) && (nulls == null || !nulls(i))
        then
          return false
        i += 1
      true

  /** A decimal value past the precision of `d` (after rounding to its scale) */
  private[engine] def decimalOutOfRange(x: JBigDecimal, d: PType.Decimal): Boolean =
    x.precision() - x.scale() > d.precision - d.scale

  private[engine] def decimalCastError(x: Any, d: PType.Decimal): Exception = StatusCode
    .INVALID_ARGUMENT
    .newException(
      s"Could not cast value ${ValueOps.toStr(x)} to decimal(${d.precision},${d.scale})"
    )

  private val Int128Max = java.math.BigInteger.ONE.shiftLeft(127)

  /**
    * A result of decimal arithmetic or SUM past its type. DECIMAL(38, 0) also holds integers past
    * BIGINT, which DuckDB types HUGEINT: those fail past 128 bits instead
    */
  private[engine] def arithOutOfRange(x: JBigDecimal, d: PType.Decimal): Boolean =
    if d.precision == 38 && d.scale == 0 then
      val v = x.toBigInteger
      v.compareTo(Int128Max) >= 0 || v.compareTo(Int128Max.negate()) < 0
    else
      decimalOutOfRange(x, d)

  private def decimalScale(v: Vec): Int =
    v.ptype match
      case PType.Decimal(_, s) =>
        s
      case _ =>
        0

  /**
    * Unscaled values divided by 10^diff, rounding half away from zero like `ValueOps.rescale`
    * (HALF_UP), or null when 10^diff does not fit in a Long
    */
  private def scaleDown(values: Array[Long], diff: Int): Array[Long] =
    if diff > 18 then
      null
    else
      val m    = Pow10(diff)
      val half = m / 2
      val o    = new Array[Long](values.length)
      var k    = 0
      while k < o.length do
        val x = values(k)
        val q = x / m
        val r = x % m
        o(k) =
          if r >= half then
            q + 1
          else if -r >= half then
            q - 1
          else
            q
        k += 1
      o

  /** The decimal `unscaled` / 10^`scale` as the double nearest to it */
  def decimalToDouble(unscaled: Long, scale: Int): Double =
    val limit = 1L << 53
    // Powers of ten up to 10^22 are exact doubles
    if scale <= 22 && unscaled <= limit && unscaled >= -limit then
      unscaled / ValueOps.DoublePow10(scale)
    else
      java.math.BigDecimal.valueOf(unscaled, scale).doubleValue

  /**
    * Decimal values as doubles, or null when some |unscaled| exceeds 2^53. Below that bound both
    * the unscaled value and 10^scale are exact doubles, so one division rounds the decimal value
    * correctly, as `BigDecimal.doubleValue` does
    */
  private def decimalToDoubles(values: Array[Long], scale: Int): Array[Double] =
    if scale > 22 then
      null
    else
      val p     = ValueOps.DoublePow10(scale)
      val limit = 1L << 53
      val o     = new Array[Double](values.length)
      var k     = 0
      while k < o.length do
        val x = values(k)
        if x > limit || x < -limit then
          return null
        o(k) = x.toDouble / p
        k += 1
      o

  private def genericCast(v: Vec, to: PType, tryCast: Boolean, checked: Boolean = false): Vec =
    val b                = VecBuilder(to, v.size)
    def one(x: Any): Any =
      val y = ValueOps.cast(x, v.ptype, to)
      to match
        case d: PType.Decimal if checked && decimalOutOfRange(y.asInstanceOf[JBigDecimal], d) =>
          throw decimalCastError(x, d)
        case _ =>
          y
    var i = 0
    while i < v.size do
      val x = v.get(i)
      if x == null then
        b.addNull()
      else if tryCast then
        try
          b.add(one(x))
        catch
          case _: Exception =>
            b.addNull()
      else
        b.add(one(x))
      i += 1
    b.result()

  def negate(v: Vec): Vec =
    v match
      case i: IntVec if i.ptype == PType.Int32 =>
        negationOverflow(i.values.length, i.nulls, j => i.values(j) == Int.MinValue)
        IntVec(PType.Int32, Vec.mapInt(i.values)(-_), i.nulls)
      case l: LongVec if !l.ptype.isTimestamp && l.ptype != PType.TimeT =>
        if l.ptype == PType.Int64 then
          negationOverflow(l.values.length, l.nulls, j => l.values(j) == Long.MinValue)
        LongVec(l.ptype, Vec.mapLong(l.values)(-_), l.nulls)
      case d: DoubleVec =>
        DoubleVec(Vec.mapDouble(d.values)(-_), d.nulls)
      case o: ObjVec if o.ptype.isDecimal =>
        ObjVec(
          o.ptype,
          o.values
            .map(x =>
              if x == null then
                null
              else
                x.asInstanceOf[JBigDecimal].negate()
            ),
          o.nulls
        )
      case other =>
        throw StatusCode.INVALID_ARGUMENT.newException(s"Cannot negate ${other.ptype}")

  /** Fail when a non-NULL value is its type's minimum, which has no negation */
  private def negationOverflow(n: Int, nulls: Array[Boolean], isMin: Int => Boolean): Unit =
    var i = 0
    while i < n do
      if isMin(i) && (nulls == null || !nulls(i)) then
        throw ArithmeticException("Overflow in negation of numeric value")
      i += 1

  /** The error of `//` or `%` by zero, as DuckDB reports it */
  private def divisionByZero(): Nothing =
    throw StatusCode.INVALID_ARGUMENT.newException("Division by zero")

  /** 64-bit results as INTEGER values: an overflow error for one past 32 bits (not NULL) */
  private def toInts(o: Array[Long], nulls: Array[Boolean]): Array[Int] =
    val n   = o.length
    val out = new Array[Int](n)
    var i   = 0
    while i < n do
      val v = o(i)
      if v != v.toInt && (nulls == null || !nulls(i)) then
        throw ArithmeticException("integer overflow")
      out(i) = v.toInt
      i += 1
    out

  def arith(op: ArithOp, l: Vec, r: Vec, out: PType): Vec =
    val n     = l.size
    val nulls = orNulls(l.nulls, r.nulls, n)
    (out, l, r) match
      case (PType.Int32, a: IntVec, b: IntVec) if op != ArithOp.Div =>
        IntVec(PType.Int32, intArith(op, a.values, b.values, nulls), nulls)
      case _ =>
        arithOf(op, l, r, out, nulls)

  /**
    * INTEGER `+ - * // %` of two INTEGER vectors without widening them to longs: the results and
    * errors of [[arithOf]]'s 64-bit path narrowed by [[toInts]]
    */
  private def intArith(
      op: ArithOp,
      a: Array[Int],
      b: Array[Int],
      nulls: Array[Boolean]
  ): Array[Int] =
    val n = a.length
    val o = new Array[Int](n)
    var i = 0
    // A zero divisor fails before any overflow, as in the 64-bit path
    if op == ArithOp.IntDiv || op == ArithOp.Mod then
      while i < n do
        if b(i) == 0 && (nulls == null || !nulls(i)) then
          divisionByZero()
        i += 1
      i = 0
    while i < n do
      if nulls == null || !nulls(i) then
        val x = a(i).toLong
        val y = b(i).toLong
        val v =
          op match
            case ArithOp.Add =>
              x + y
            case ArithOp.Sub =>
              x - y
            case ArithOp.Mul =>
              x * y
            case _ =>
              if op == ArithOp.Mod then
                x % y
              else
                x / y
        if v != v.toInt then
          throw ArithmeticException("integer overflow")
        o(i) = v.toInt
      i += 1
    o

  end intArith

  // o(i) = fn(i) for each row not NULL in `nulls`
  private inline def exactLoop(
      n: Int,
      o: Array[Long],
      nulls: Array[Boolean],
      inline fn: Int => Long
  ): Unit =
    var i = 0
    if nulls == null then
      while i < n do
        o(i) = fn(i)
        i += 1
    else
      while i < n do
        if !nulls(i) then
          o(i) = fn(i)
        i += 1

  private def arithOf(op: ArithOp, l: Vec, r: Vec, out: PType, nulls: Array[Boolean]): Vec =
    val n = l.size
    out match
      case PType.Int64 | PType.Int32 =>
        val a           = asLongs(l)
        val b           = asLongs(r)
        val o           = new Array[Long](n)
        var resultNulls = nulls
        var i           = 0
        // A NULL row's value is unspecified (a CASE leaves another branch's there), so it never
        // overflows, as in intArith
        op match
          case ArithOp.Add =>
            exactLoop(n, o, nulls, j => Math.addExact(a(j), b(j)))
          case ArithOp.Sub =>
            exactLoop(n, o, nulls, j => Math.subtractExact(a(j), b(j)))
          case ArithOp.Mul =>
            exactLoop(n, o, nulls, j => Math.multiplyExact(a(j), b(j)))
          case ArithOp.IntDiv | ArithOp.Div | ArithOp.Mod =>
            val mod = op == ArithOp.Mod
            // `//` and `%` by zero fail, as in DuckDB; `/` of integers is a double in SQL
            val failOnZero = op != ArithOp.Div
            while i < n do
              if nulls == null || !nulls(i) then
                if b(i) == 0 then
                  if failOnZero then
                    divisionByZero()
                  if resultNulls eq nulls then
                    resultNulls =
                      if nulls == null then
                        new Array[Boolean](n)
                      else
                        nulls.clone()
                  resultNulls(i) = true
                else if mod then
                  o(i) = a(i) % b(i)
                else if a(i) == Long.MinValue && b(i) == -1L then
                  throw StatusCode
                    .INVALID_ARGUMENT
                    .newException(s"Overflow in division of ${a(i)} // ${b(i)}")
                else
                  o(i) = a(i) / b(i)
              i += 1
        end match
        if out == PType.Int32 then
          IntVec(PType.Int32, toInts(o, resultNulls), resultNulls)
        else
          LongVec(PType.Int64, o, resultNulls)
      case PType.Float64 =>
        val a           = asDoubles(l)
        val b           = asDoubles(r)
        val o           = new Array[Double](n)
        var resultNulls = nulls
        var i           = 0
        op match
          case ArithOp.Add =>
            while i < n do
              o(i) = a(i) + b(i)
              i += 1
          case ArithOp.Sub =>
            while i < n do
              o(i) = a(i) - b(i)
              i += 1
          case ArithOp.Mul =>
            while i < n do
              o(i) = a(i) * b(i)
              i += 1
          // Division by zero gives an infinity or NaN, as in DuckDB
          case ArithOp.Div =>
            while i < n do
              o(i) = a(i) / b(i)
              i += 1
          case ArithOp.Mod =>
            while i < n do
              o(i) = a(i) % b(i)
              i += 1
          case ArithOp.IntDiv =>
            while i < n do
              if b(i) == 0.0 && (nulls == null || !nulls(i)) then
                divisionByZero()
              o(i) = a(i) / b(i)
              i += 1
        end match
        DoubleVec(o, resultNulls)
      case d: PType.Decimal =>
        decimalArith(op, l, r, d, nulls)
      case _ =>
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(s"Unsupported arithmetic ${l.ptype} ${op.symbol} ${r.ptype}")
    end match

  end arithOf

  private def decimalArith(
      op: ArithOp,
      l: Vec,
      r: Vec,
      out: PType.Decimal,
      nulls: Array[Boolean]
  ): Vec =
    val n = l.size
    // Fast path on unscaled longs
    val fast: Vec =
      op match
        case ArithOp.Add | ArithOp.Sub =>
          val a = asUnscaled(l, out.scale)
          val b = asUnscaled(r, out.scale)
          if a == null || b == null then
            null
          else
            val o  = new Array[Long](n)
            var ok = true
            var i  = 0
            // Decided once: comparing enum cases calls equals, which costs a call per row
            if op == ArithOp.Add then
              while ok && i < n do
                val x = a(i)
                val y = b(i)
                val z = x + y
                // Overflow iff both operands have the same sign and the result's sign differs
                if (
                    (
                      x ^ z
                    ) & (y ^ z)
                  ) < 0
                then
                  ok = false
                o(i) = z
                i += 1
            else
              while ok && i < n do
                val x = a(i)
                val y = b(i)
                val z = x - y
                if (
                    (
                      x ^ y
                    ) & (x ^ z)
                  ) < 0
                then
                  ok = false
                o(i) = z
                i += 1
            if ok then
              LongVec(out, o, nulls)
            else
              null
          end if
        case ArithOp.Mul if decimalScale(l) + decimalScale(r) == out.scale =>
          val a = asUnscaled(l, decimalScale(l))
          val b = asUnscaled(r, decimalScale(r))
          if a == null || b == null then
            null
          else
            val o  = new Array[Long](n)
            var ok = true
            var i  = 0
            while ok && i < n do
              val x  = a(i)
              val y  = b(i)
              val lo = x * y
              if x != 0 && (lo / x != y || (x == -1 && y == Long.MinValue)) then
                ok = false
              o(i) = lo
              i += 1
            if ok then
              LongVec(out, o, nulls)
            else
              null
        case _ =>
          null
    if fast != null then
      fast
    else
      val a           = asBig(l)
      val b           = asBig(r)
      val o           = new Array[AnyRef](n)
      var resultNulls = nulls
      var i           = 0
      while i < n do
        if (
            nulls == null || !nulls(i)
          ) && a(i) != null && b(i) != null
        then
          val x              = a(i)
          val y              = b(i)
          val z: JBigDecimal =
            op match
              case ArithOp.Add =>
                x.add(y)
              case ArithOp.Sub =>
                x.subtract(y)
              case ArithOp.Mul =>
                x.multiply(y)
              case ArithOp.Div | ArithOp.IntDiv | ArithOp.Mod =>
                if y.signum() == 0 then
                  if op != ArithOp.Div then
                    divisionByZero()
                  null
                else
                  op match
                    case ArithOp.Div =>
                      x.divide(y, DivContext)
                    case ArithOp.IntDiv =>
                      x.divideToIntegralValue(y)
                    case _ =>
                      x.remainder(y)
          if z == null then
            if resultNulls eq nulls then
              resultNulls =
                if nulls == null then
                  new Array[Boolean](n)
                else
                  nulls.clone()
            resultNulls(i) = true
          else
            val r = ValueOps.rescale(z, out.scale)
            if arithOutOfRange(r, out) then
              throw ArithmeticException(s"Overflow in ${op.symbol} of DECIMAL")
            o(i) = r
        end if
        i += 1
      end while
      // Try to narrow back to Long storage
      val bld = VecBuilder(out, n)
      i = 0
      while i < n do
        if resultNulls != null && resultNulls(i) then
          bld.addNull()
        else
          bld.add(o(i))
        i += 1
      bld.result()
    end if

  end decimalArith

  /** The value of a row-independent expression, evaluated once */
  def scalarOf(e: VExpr): Option[Any] =
    if e.isConstant then
      Some(e.eval(Batch.ofRows(1)).get(0))
    else
      None

  /** Fill `o(i) = test(i)` for every row, with the comparison operator resolved outside the loop */
  private inline def cmpLoop(op: CmpOp, n: Int, o: Array[Boolean], inline c: Int => Int): Unit =
    var i = 0
    op match
      case CmpOp.Eq =>
        while i < n do
          o(i) = c(i) == 0
          i += 1
      case CmpOp.Ne =>
        while i < n do
          o(i) = c(i) != 0
          i += 1
      case CmpOp.Lt =>
        while i < n do
          o(i) = c(i) < 0
          i += 1
      case CmpOp.Le =>
        while i < n do
          o(i) = c(i) <= 0
          i += 1
      case CmpOp.Gt =>
        while i < n do
          o(i) = c(i) > 0
          i += 1
      case CmpOp.Ge =>
        while i < n do
          o(i) = c(i) >= 0
          i += 1

  /** Compare a vector with a scalar of type `vt` (the vector's type) */
  def compareScalar(op: CmpOp, l: Vec, v: Any, vt: PType): Vec =
    val n = l.size
    if v == null then
      return BoolVec(new Array[Boolean](n), Vec.allTrue(n))
    val o = new Array[Boolean](n)
    l match
      case a: IntVec if vt == a.ptype =>
        val x = a.values
        val y = ValueOps.toInt(v)
        cmpLoop(op, n, o, i => Integer.compare(x(i), y))
        BoolVec(o, a.nulls)
      case a: LongVec if vt == a.ptype && !a.ptype.isDecimal =>
        val x = a.values
        val y = ValueOps.toLong(v)
        cmpLoop(op, n, o, i => java.lang.Long.compare(x(i), y))
        BoolVec(o, a.nulls)
      case a: LongVec if vt == a.ptype =>
        unscaledOf(v, a.ptype) match
          case Some(y) =>
            val x = a.values
            cmpLoop(op, n, o, i => java.lang.Long.compare(x(i), y))
            BoolVec(o, a.nulls)
          case None =>
            compare(op, l, Vec.constant(vt, v, n))
      case a: DoubleVec if vt == PType.Float64 =>
        val x = a.values
        val y = ValueOps.toDouble(v)
        Doubles.compareScalar(op, x, y, n, o)
        BoolVec(o, a.nulls)
      case a: StrVec
          if vt == PType.Str && (op == CmpOp.Eq || op == CmpOp.Ne) &&
            StrVec.asciiBytes(a) != null =>
        IntegerTextBytes.equalTo(a, v.toString, op == CmpOp.Eq, o)
      case a: StrVec if vt == PType.Str =>
        val x     = a.values
        val y     = v.toString
        val nulls = a.nulls
        if op == CmpOp.Eq || op == CmpOp.Ne then
          // equals checks identity and length before the bytes; compareTo walks the common prefix
          val eq = op == CmpOp.Eq
          var i  = 0
          while i < n do
            // NULL slots may hold null strings
            o(i) =
              (
                nulls != null && nulls(i)
              ) || (x(i).equals(y) == eq)
            i += 1
        else if nulls == null then
          cmpLoop(op, n, o, i => x(i).compareTo(y))
        else
          // NULL slots may hold null strings
          cmpLoop(
            op,
            n,
            o,
            i =>
              if nulls(i) then
                0
              else
                x(i).compareTo(y)
          )
        BoolVec(o, nulls)
      case _ =>
        compare(op, l, Vec.constant(vt, v, n))
    end match

  end compareScalar

  /** The unscaled Long of a decimal value at the scale of `t`, when it is exact and fits */
  private def unscaledOf(v: Any, t: PType): Option[Long] =
    t match
      case PType.Decimal(_, s) =>
        try
          val d = ValueOps.toBigDecimal(v).setScale(s)
          val u = d.unscaledValue()
          if u.bitLength() < 64 then
            Some(u.longValue())
          else
            None
        catch
          case _: ArithmeticException =>
            None
      case _ =>
        None

  def compare(op: CmpOp, l: Vec, r: Vec): Vec =
    val n     = l.size
    val nulls = orNulls(l.nulls, r.nulls, n)
    val o     = new Array[Boolean](n)
    (l, r) match
      case (a: IntVec, b: IntVec) =>
        val x = a.values
        val y = b.values
        cmpLoop(op, n, o, i => Integer.compare(x(i), y(i)))
      case (a: LongVec, b: LongVec) if a.ptype == b.ptype =>
        val x = a.values
        val y = b.values
        cmpLoop(op, n, o, i => java.lang.Long.compare(x(i), y(i)))
      case (a: DoubleVec, b: DoubleVec) =>
        val x = a.values
        val y = b.values
        Doubles.compareAll(op, x, y, n, o)
      case (a: StrVec, b: StrVec) =>
        val x = a.values
        val y = b.values
        var i = 0
        while i < n do
          if nulls == null || !nulls(i) then
            o(i) = op.test(x(i).compareTo(y(i)))
          i += 1
      case (a: BoolVec, b: BoolVec) =>
        var i = 0
        while i < n do
          o(i) = op.test(java.lang.Boolean.compare(a.values(i), b.values(i)))
          i += 1
      case _ =>
        var i = 0
        while i < n do
          if nulls == null || !nulls(i) then
            val x = l.get(i)
            val y = r.get(i)
            if x != null && y != null then
              o(i) = op.test(ValueOps.compare(x, y))
          i += 1
    end match
    BoolVec(o, nulls)

  end compare

  /** Three-valued AND */
  def and(l: Vec, r: Vec): Vec = logical(asBool(l), asBool(r), isAnd = true)

  /** Three-valued OR */
  def or(l: Vec, r: Vec): Vec = logical(asBool(l), asBool(r), isAnd = false)

  /**
    * Three-valued AND / OR over raw arrays. The value slot of a NULL row is unspecified, so values
    * are masked by their null arrays. A result row is NULL only when no known operand decides it (a
    * known false for AND, a known true for OR) and an operand is NULL
    */
  private def logical(a: BoolVec, b: BoolVec, isAnd: Boolean): BoolVec =
    val n  = a.size
    val av = a.values
    val bv = b.values
    val an = a.nulls
    val bn = b.nulls
    val o  = new Array[Boolean](n)
    var i  = 0
    if an eq bn then
      // No nulls on either side, or one shared null array (e.g., BETWEEN on one column): a row is
      // NULL exactly when both operands are, so the null array is reused as is
      if isAnd then
        while i < n do
          o(i) = av(i) & bv(i)
          i += 1
      else
        while i < n do
          o(i) = av(i) | bv(i)
          i += 1
      BoolVec(o, an)
    else
      val nulls = new Array[Boolean](n)
      var any   = false
      if an == null || bn == null then
        // x: the operand without nulls, y (with nulls ny): the other
        val (xv, yv, ny) =
          if an == null then
            (av, bv, bn)
          else
            (bv, av, an)
        if isAnd then
          while i < n do
            val yNull = ny(i)
            val x     = xv(i)
            o(i) = x & yv(i) & !yNull
            val isNull = x & yNull
            nulls(i) = isNull
            any = any | isNull
            i += 1
        else
          while i < n do
            val yNull = ny(i)
            val x     = xv(i)
            o(i) = x | (yv(i) & !yNull)
            val isNull = !x & yNull
            nulls(i) = isNull
            any = any | isNull
            i += 1
      else if isAnd then
        while i < n do
          val aN     = an(i)
          val bN     = bn(i)
          val aFalse = !av(i) & !aN
          val bFalse = !bv(i) & !bN
          o(i) = av(i) & !aN & bv(i) & !bN
          val isNull =
            !(
              aFalse | bFalse
            ) & (aN | bN)
          nulls(i) = isNull
          any = any | isNull
          i += 1
      else
        while i < n do
          val aN = an(i)
          val bN = bn(i)
          val t  =
            (
              av(i) & !aN
            ) | (bv(i) & !bN)
          o(i) = t
          val isNull = !t & (aN | bN)
          nulls(i) = isNull
          any = any | isNull
          i += 1
      end if
      BoolVec(
        o,
        if any then
          nulls
        else
          null
      )
    end if

  end logical

  /** Rows where a boolean vector is true (NULL counts as false) */
  def trueMask(v: Vec): Array[Boolean] =
    val b = asBool(v)
    if b.nulls == null then
      b.values
    else
      val o = new Array[Boolean](b.size)
      var i = 0
      while i < o.length do
        o(i) = b.values(i) && !b.nulls(i)
        i += 1
      o

end Kernels
