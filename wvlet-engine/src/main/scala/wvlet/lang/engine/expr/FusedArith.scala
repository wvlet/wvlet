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

import wvlet.lang.engine.plan.VExprs
import wvlet.lang.engine.vector.*

import scala.collection.mutable
import scala.util.control.ControlThrowable

/**
  * A tree of INTEGER, BIGINT, and DOUBLE arithmetic (`+ - * / // %`), negation, and casts among
  * those types, evaluated in one pass per batch (`fused_arith`): instead of a vector per operator,
  * the tree runs as a list of loops over chunk-sized long and double registers, and the NULLs are
  * the union of its leaves' NULLs. Any other expression in the tree is a leaf, evaluated once per
  * batch as usual.
  *
  * The expression prints as, and has the id of, the tree it holds. When a row would overflow,
  * divide by zero, or cast a value out of range (or NaN), the batch is evaluated by the tree's own
  * kernels over the leaves' values instead, so that errors and NULLs come from the same code.
  */
case class FusedArith(tree: VExpr) extends VExpr:
  override def children: Seq[VExpr] = Seq(tree)
  def ptype: PType                  = tree.ptype
  def display: String               = tree.display
  def id: ExprId                    = tree.id

  private lazy val program: FusedArith.Program = FusedArith.compile(tree)

  def eval(b: Batch): Vec = program.eval(b)

end FusedArith

object FusedArith:

  /** Rows per chunk of the registers */
  private[expr] final val Chunk = 1024

  /** The fewest operators a fused tree has: one operator writes one vector either way */
  final val MinOps = 2

  /** Thrown by a loop for a row the fused evaluation doesn't compute as the kernels do */
  private object Bail extends ControlThrowable

  /**
    * `e` with each maximal tree of at least [[MinOps]] numeric operators fused into a
    * [[FusedArith]]. Expression types [[VExprs.mapChildren]] doesn't know stay as they are
    */
  def rewrite(e: VExpr): VExpr =
    e match
      case _: FusedArith =>
        e
      case _ if isOp(e) && ops(e) >= MinOps =>
        FusedArith(leavesOf(e))
      case _ if e.children.isEmpty =>
        e
      case _ =>
        mapped(e, rewrite)

  private def mapped(e: VExpr, f: VExpr => VExpr): VExpr =
    try
      VExprs.mapChildren(e, f)
    catch
      case _: IllegalStateException =>
        e

  // The operators of the tree rooted at e, with their leaves rewritten
  private def leavesOf(e: VExpr): VExpr =
    if isOp(e) then
      mapped(e, leavesOf)
    else
      rewrite(e)

  private def ops(e: VExpr): Int =
    if isOp(e) then
      1 + e.children.map(ops).sum
    else
      0

  private def isNumeric(t: PType): Boolean =
    t == PType.Int32 || t == PType.Int64 || t == PType.Float64

  private def isIntegral(t: PType): Boolean = t == PType.Int32 || t == PType.Int64

  /** Whether `e` is an operator the fused evaluation computes */
  private[expr] def isOp(e: VExpr): Boolean =
    e match
      case Arith(_, l, r, t) =>
        if t == PType.Float64 then
          isNumeric(l.ptype) && isNumeric(r.ptype)
        else
          isIntegral(t) && isIntegral(l.ptype) && isIntegral(r.ptype)
      case Negate(c) =>
        isNumeric(c.ptype)
      case c: CastExpr =>
        !c.textBytes && isNumeric(c.ptype) && isNumeric(c.child.ptype)
      case _ =>
        false

  // Operations
  private final val Add    = 0
  private final val Sub    = 1
  private final val Mul    = 2
  private final val Div    = 3
  private final val IntDiv = 4
  private final val Mod    = 5

  private def opCode(op: ArithOp): Int =
    op match
      case ArithOp.Add =>
        Add
      case ArithOp.Sub =>
        Sub
      case ArithOp.Mul =>
        Mul
      case ArithOp.Div =>
        Div
      case ArithOp.IntDiv =>
        IntDiv
      case ArithOp.Mod =>
        Mod

  /** Registers and leaf values of one evaluation */
  private[expr] final class Frame(longRegs: Int, doubleRegs: Int, leaves: Int, masks: Int):
    val longs: Array[Array[Long]]     = Array.fill(longRegs)(new Array[Long](Chunk))
    val doubles: Array[Array[Double]] = Array.fill(doubleRegs)(new Array[Double](Chunk))
    val leafInts                      = new Array[Array[Int]](leaves)
    val leafLongs                     = new Array[Array[Long]](leaves)
    val leafDoubles                   = new Array[Array[Double]](leaves)
    // The NULLs of the operands of each step that checks its rows (null for none)
    val nulls = new Array[Array[Boolean]](masks)

  // Whether row k is NULL in a step's operands, whose checks then don't apply, as in the kernels
  private inline def isNull(f: Frame, mask: Int, k: Int): Boolean =
    val m = f.nulls(mask)
    m != null && m(k)

  /** One loop over rows s until s + n of a chunk */
  private[expr] sealed trait Step:
    def run(f: Frame, s: Int, n: Int): Unit

  /** An INTEGER or BIGINT leaf into a long register */
  private final class LoadLong(leaf: Int, dst: Int) extends Step:
    def run(f: Frame, s: Int, n: Int): Unit =
      val o  = f.longs(dst)
      val is = f.leafInts(leaf)
      var i  = 0
      if is != null then
        while i < n do
          o(i) = is(s + i)
          i += 1
      else
        val ls = f.leafLongs(leaf)
        while i < n do
          o(i) = ls(s + i)
          i += 1

  /** A DOUBLE leaf into a double register */
  private final class LoadDouble(leaf: Int, dst: Int) extends Step:
    def run(f: Frame, s: Int, n: Int): Unit = System.arraycopy(
      f.leafDoubles(leaf),
      s,
      f.doubles(dst),
      0,
      n
    )

  private final class FillLong(v: Long, dst: Int) extends Step:
    def run(f: Frame, s: Int, n: Int): Unit = java.util.Arrays.fill(f.longs(dst), 0, n, v)

  private final class FillDouble(v: Double, dst: Int) extends Step:
    def run(f: Frame, s: Int, n: Int): Unit = java.util.Arrays.fill(f.doubles(dst), 0, n, v)

  /** INTEGER or BIGINT values as doubles, as [[Kernels.asDoubles]] converts them */
  private final class ToDouble(src: Int, dst: Int) extends Step:
    def run(f: Frame, s: Int, n: Int): Unit =
      val a = f.longs(src)
      val o = f.doubles(dst)
      var i = 0
      while i < n do
        o(i) = a(i).toDouble
        i += 1

  /**
    * Doubles rounded half to even into INTEGER (`int32`) or BIGINT values, as [[Kernels.cast]]
    * rounds them; NaN and values past the type bail
    */
  private final class ToLong(src: Int, dst: Int, int32: Boolean, mask: Int) extends Step:
    private val (lo, hi) =
      if int32 then
        (Int.MinValue.toDouble, Int.MaxValue.toDouble + 1)
      else
        (-9.223372036854775808e18, 9.223372036854775808e18)

    def run(f: Frame, s: Int, n: Int): Unit =
      val a  = f.doubles(src)
      val o  = f.longs(dst)
      val l  = lo
      val h  = hi
      var i  = 0
      var ok = true
      while i < n do
        val r = Math.rint(a(i))
        ok &= (r >= l && r < h) || isNull(f, mask, s + i)
        o(i) = r.toLong
        i += 1
      if !ok then
        throw Bail

  /** Bails for a value past INTEGER */
  private final class CheckInt(reg: Int) extends Step:
    def run(f: Frame, s: Int, n: Int): Unit = checkInts(f.longs(reg), n)

  private def checkInts(a: Array[Long], n: Int): Unit =
    var i  = 0
    var ok = true
    while i < n do
      val v = a(i)
      ok &= v == v.toInt
      i += 1
    if !ok then
      throw Bail

  private final class NegateLong(reg: Int, int32: Boolean) extends Step:
    def run(f: Frame, s: Int, n: Int): Unit =
      val a = f.longs(reg)
      var i = 0
      while i < n do
        a(i) = Math.negateExact(a(i))
        i += 1
      if int32 then
        checkInts(a, n)

  private final class NegateDouble(reg: Int) extends Step:
    def run(f: Frame, s: Int, n: Int): Unit =
      val a = f.doubles(reg)
      var i = 0
      while i < n do
        a(i) = -a(i)
        i += 1

  /**
    * An operand of a binary step: a register, or a constant when `reg` is -1. Operands are never
    * both constants
    */
  private final case class Operand(reg: Int, l: Long, d: Double):
    def isConst: Boolean = reg < 0

  // One loop of `fn` over register or constant operands into dst
  private inline def loopLong(
      f: Frame,
      s: Int,
      n: Int,
      dst: Int,
      a: Operand,
      b: Operand,
      inline fn: (Long, Long, Int) => Long
  ): Unit =
    val o = f.longs(dst)
    var i = 0
    if a.isConst then
      val x  = a.l
      val ys = f.longs(b.reg)
      while i < n do
        o(i) = fn(x, ys(i), s + i)
        i += 1
    else if b.isConst then
      val xs = f.longs(a.reg)
      val y  = b.l
      while i < n do
        o(i) = fn(xs(i), y, s + i)
        i += 1
    else
      val xs = f.longs(a.reg)
      val ys = f.longs(b.reg)
      while i < n do
        o(i) = fn(xs(i), ys(i), s + i)
        i += 1

  private inline def loopDouble(
      f: Frame,
      s: Int,
      n: Int,
      dst: Int,
      a: Operand,
      b: Operand,
      inline fn: (Double, Double, Int) => Double
  ): Unit =
    val o = f.doubles(dst)
    var i = 0
    if a.isConst then
      val x  = a.d
      val ys = f.doubles(b.reg)
      while i < n do
        o(i) = fn(x, ys(i), s + i)
        i += 1
    else if b.isConst then
      val xs = f.doubles(a.reg)
      val y  = b.d
      while i < n do
        o(i) = fn(xs(i), y, s + i)
        i += 1
    else
      val xs = f.doubles(a.reg)
      val ys = f.doubles(b.reg)
      while i < n do
        o(i) = fn(xs(i), ys(i), s + i)
        i += 1

  // A quotient that the kernels compute otherwise: by zero (an error, or NULL for `/`), or the
  // overflowing Long.MinValue / -1. A NULL row's value is never read
  private inline def quotient(f: Frame, mask: Int, x: Long, y: Long, k: Int): Long =
    if y == 0 || (y == -1 && x == Long.MinValue) then
      if !isNull(f, mask, k) then
        throw Bail
      0L
    else
      x / y

  private inline def remainder(f: Frame, mask: Int, x: Long, y: Long, k: Int): Long =
    if y == 0 then
      if !isNull(f, mask, k) then
        throw Bail
      0L
    else
      x % y

  /** INTEGER or BIGINT arithmetic, exact: an overflow bails */
  private final class LongArith(
      op: Int,
      a: Operand,
      b: Operand,
      dst: Int,
      int32: Boolean,
      mask: Int
  ) extends Step:
    def run(f: Frame, s: Int, n: Int): Unit =
      op match
        case Add =>
          loopLong(f, s, n, dst, a, b, (x, y, _) => Math.addExact(x, y))
        case Sub =>
          loopLong(f, s, n, dst, a, b, (x, y, _) => Math.subtractExact(x, y))
        case Mul =>
          loopLong(f, s, n, dst, a, b, (x, y, _) => Math.multiplyExact(x, y))
        case Mod =>
          loopLong(f, s, n, dst, a, b, (x, y, k) => remainder(f, mask, x, y, k))
        case _ =>
          loopLong(f, s, n, dst, a, b, (x, y, k) => quotient(f, mask, x, y, k))
      if int32 then
        checkInts(f.longs(dst), n)

  private inline def floorQuotient(f: Frame, mask: Int, x: Double, y: Double, k: Int): Double =
    if y == 0.0 && !isNull(f, mask, k) then
      throw Bail
    math.floor(x / y)

  /** DOUBLE arithmetic, as [[Kernels.arith]] computes it */
  private final class DoubleArith(op: Int, a: Operand, b: Operand, dst: Int, mask: Int)
      extends Step:
    def run(f: Frame, s: Int, n: Int): Unit =
      op match
        case Add =>
          loopDouble(f, s, n, dst, a, b, (x, y, _) => x + y)
        case Sub =>
          loopDouble(f, s, n, dst, a, b, (x, y, _) => x - y)
        case Mul =>
          loopDouble(f, s, n, dst, a, b, (x, y, _) => x * y)
        case Div =>
          loopDouble(f, s, n, dst, a, b, (x, y, _) => x / y)
        case Mod =>
          loopDouble(f, s, n, dst, a, b, (x, y, _) => x % y)
        case _ =>
          loopDouble(f, s, n, dst, a, b, (x, y, k) => floorQuotient(f, mask, x, y, k))

  /** The compiled tree: its leaves, its steps, and the register holding the result */
  private[expr] final class Program(
      tree: VExpr,
      leaves: IndexedSeq[VExpr],
      leafOf: java.util.IdentityHashMap[VExpr, Integer],
      steps: Array[Step],
      masks: IndexedSeq[Array[Int]],
      result: Int,
      longRegs: Int,
      doubleRegs: Int
  ):
    private val frames =
      new ThreadLocal[Frame]:
        override def initialValue(): Frame = Frame(longRegs, doubleRegs, leaves.size, masks.size)

    def eval(b: Batch): Vec =
      val n     = b.size
      val vs    = leaves.map(_.eval(b))
      var nulls = null: Array[Boolean]
      vs.foreach(v => nulls = Kernels.orNulls(nulls, v.nulls, n))
      val f = frames.get()
      try
        vs.indices
          .foreach { k =>
            val v = vs(k)
            f.leafInts(k) = null
            f.leafLongs(k) = null
            f.leafDoubles(k) = null
            if leaves(k).ptype == PType.Float64 then
              f.leafDoubles(k) = Kernels.asDoubles(v)
            else
              v match
                case i: IntVec =>
                  f.leafInts(k) = i.values
                case _ =>
                  f.leafLongs(k) = Kernels.asLongs(v)
          }
        var m = 0
        while m < masks.size do
          var u = null: Array[Boolean]
          masks(m).foreach(k => u = Kernels.orNulls(u, vs(k).nulls, n))
          f.nulls(m) = u
          m += 1
        run(f, n, nulls)
      catch
        case _: ArithmeticException =>
          fallback(b, vs)
        case Bail =>
          fallback(b, vs)
      finally
        java.util.Arrays.fill(f.leafInts.asInstanceOf[Array[AnyRef]], null)
        java.util.Arrays.fill(f.leafLongs.asInstanceOf[Array[AnyRef]], null)
        java.util.Arrays.fill(f.leafDoubles.asInstanceOf[Array[AnyRef]], null)
        java.util.Arrays.fill(f.nulls.asInstanceOf[Array[AnyRef]], null)
      end try

    end eval

    private def run(f: Frame, n: Int, nulls: Array[Boolean]): Vec =
      tree.ptype match
        case PType.Float64 =>
          val o = new Array[Double](n)
          chunks(f, n)((s, k) => System.arraycopy(f.doubles(result), 0, o, s, k))
          DoubleVec(o, nulls)
        case PType.Int32 =>
          val o = new Array[Int](n)
          chunks(f, n) { (s, k) =>
            val r = f.longs(result)
            var i = 0
            while i < k do
              o(s + i) = r(i).toInt
              i += 1
          }
          IntVec(PType.Int32, o, nulls)
        case _ =>
          val o = new Array[Long](n)
          chunks(f, n)((s, k) => System.arraycopy(f.longs(result), 0, o, s, k))
          LongVec(PType.Int64, o, nulls)

    private inline def chunks(f: Frame, n: Int)(inline store: (Int, Int) => Unit): Unit =
      var s = 0
      while s < n do
        val k = math.min(Chunk, n - s)
        var j = 0
        while j < steps.length do
          steps(j).run(f, s, k)
          j += 1
        store(s, k)
        s += k

    /** The tree evaluated by its kernels over the leaves' values `vs` */
    private def fallback(b: Batch, vs: IndexedSeq[Vec]): Vec =
      def sub(e: VExpr): VExpr =
        val k = leafOf.get(e)
        if k != null then
          Materialized(vs(k))
        else
          VExprs.mapChildren(e, sub)
      sub(tree).eval(b)

  end Program

  /** The steps computing `tree`, whose root is an operator */
  private[expr] def compile(tree: VExpr): Program =
    val leaves           = mutable.ArrayBuffer.empty[VExpr]
    val leafOf           = java.util.IdentityHashMap[VExpr, Integer]()
    val steps            = mutable.ArrayBuffer.empty[Step]
    val masks            = mutable.ArrayBuffer.empty[Array[Int]]
    val freeLongs        = mutable.Stack.empty[Int]
    val freeDoubles      = mutable.Stack.empty[Int]
    var longRegs         = 0
    var doubleRegs       = 0
    def allocLong(): Int =
      if freeLongs.nonEmpty then
        freeLongs.pop()
      else
        longRegs += 1
        longRegs - 1
    def allocDouble(): Int =
      if freeDoubles.nonEmpty then
        freeDoubles.pop()
      else
        doubleRegs += 1
        doubleRegs - 1
    def release(v: Operand, double: Boolean): Unit =
      if !v.isConst then
        if double then
          freeDoubles.push(v.reg)
        else
          freeLongs.push(v.reg)

    def constOf(e: VExpr): Option[Number] =
      e match
        case Const(v: Number, t) if isNumeric(t) && !v.isInstanceOf[java.math.BigDecimal] =>
          Some(v)
        case _ =>
          None

    def leaf(e: VExpr): Int =
      val k = leaves.indexWhere(VExpr.equal(_, e))
      val i =
        if k >= 0 then
          k
        else
          leaves += e
          leaves.size - 1
      leafOf.put(e, i)
      i

    // The value of e in the long (or double, with `double`) registers, or a constant
    def gen(e: VExpr, double: Boolean): Operand =
      val natural = e.ptype == PType.Float64
      if natural != double then
        // An INTEGER or BIGINT value as a double operand
        val v = gen(e, double = false)
        if v.isConst then
          Operand(-1, 0, v.l.toDouble)
        else
          val d = allocDouble()
          steps += ToDouble(v.reg, d)
          release(v, double = false)
          Operand(d, 0, 0)
      else
        constOf(e) match
          case Some(c) =>
            Operand(-1, c.longValue, c.doubleValue)
          case None if !isOp(e) =>
            val k = leaf(e)
            if double then
              val d = allocDouble()
              steps += LoadDouble(k, d)
              Operand(d, 0, 0)
            else
              val r = allocLong()
              steps += LoadLong(k, r)
              Operand(r, 0, 0)
          case None =>
            genOp(e, double)

    def inRegister(v: Operand, double: Boolean): Operand =
      if !v.isConst then
        v
      else if double then
        val d = allocDouble()
        steps += FillDouble(v.d, d)
        Operand(d, 0, 0)
      else
        val r = allocLong()
        steps += FillLong(v.l, r)
        Operand(r, 0, 0)

    // The leaves under e, whose NULLs are the NULLs of e's value; called after e is generated
    def maskOf(e: VExpr): Int =
      val under                 = mutable.SortedSet.empty[Int]
      def visit(x: VExpr): Unit =
        val k = leafOf.get(x)
        if k != null then
          under += k
        else
          x.children.foreach(visit)
      visit(e)
      val a = under.toArray
      val i = masks.indexWhere(_.sameElements(a))
      if i >= 0 then
        i
      else
        masks += a
        masks.size - 1

    def genOp(e: VExpr, double: Boolean): Operand =
      e match
        case Arith(op, l, r, t) =>
          val a = gen(l, double)
          val b =
            if a.isConst then
              inRegister(gen(r, double), double)
            else
              gen(r, double)
          release(a, double)
          release(b, double)
          if double then
            val d    = allocDouble()
            val mask =
              if op == ArithOp.IntDiv then
                maskOf(e)
              else
                -1
            steps += DoubleArith(opCode(op), a, b, d, mask)
            Operand(d, 0, 0)
          else
            val d    = allocLong()
            val mask =
              if op == ArithOp.Div || op == ArithOp.IntDiv || op == ArithOp.Mod then
                maskOf(e)
              else
                -1
            steps += LongArith(opCode(op), a, b, d, int32 = t == PType.Int32, mask)
            Operand(d, 0, 0)
        case Negate(c) =>
          val v = inRegister(gen(c, double), double)
          if double then
            steps += NegateDouble(v.reg)
          else
            steps += NegateLong(v.reg, int32 = c.ptype == PType.Int32)
          v
        case c: CastExpr =>
          val from = c.child.ptype
          if from == PType.Float64 && !double then
            val v = inRegister(gen(c.child, double = true), double = true)
            val r = allocLong()
            steps += ToLong(v.reg, r, int32 = c.ptype == PType.Int32, maskOf(c.child))
            release(v, double = true)
            Operand(r, 0, 0)
          else
            // DOUBLE to DOUBLE, or between INTEGER and BIGINT
            val v = gen(c.child, double)
            if c.ptype == PType.Int32 && from == PType.Int64 then
              val r = inRegister(v, double = false)
              steps += CheckInt(r.reg)
              r
            else
              v
        case other =>
          throw IllegalStateException(s"Not a fused operator: ${other}")

    val root = inRegister(gen(tree, tree.ptype == PType.Float64), tree.ptype == PType.Float64)
    Program(
      tree,
      leaves.toIndexedSeq,
      leafOf,
      steps.toArray,
      masks.toIndexedSeq,
      root.reg,
      longRegs,
      doubleRegs
    )

  end compile

end FusedArith
