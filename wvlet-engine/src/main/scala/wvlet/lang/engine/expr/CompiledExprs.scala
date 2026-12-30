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

import java.util.concurrent.atomic.AtomicInteger
import scala.collection.mutable
import scala.util.control.ControlThrowable
import scala.util.control.NonFatal

/**
  * A scalar expression compiled into a program of loops over chunk-sized registers
  * (`compiled_exprs`): BOOLEAN, INTEGER/BIGINT, and DOUBLE registers, each with its own NULL mask.
  * The program covers arithmetic, negation, and casts among those types, comparisons, AND / OR /
  * NOT, IS NULL, COALESCE, and CASE (a CASE testing one integer operand against constants looks
  * each row's branch up in a table). Any other expression in the tree is a leaf, evaluated by its
  * kernel.
  *
  * The expression prints as, and has the id of, the tree it holds. A leaf that a guard needs on
  * some rows only (a CASE branch or later condition, a later COALESCE argument, the right side of
  * AND / OR), and that can fail, is evaluated on those rows only, as [[Guarded]] evaluates it. When
  * a row would overflow, divide by zero, or cast a value out of range, or a leaf fails, the batch
  * is evaluated by the tree's own kernels instead, so that errors and NULLs come from the same
  * code. A node whose batches fall back that way more than once in 16 evaluates by its kernels from
  * then on.
  */
case class CompiledExpr(tree: VExpr) extends VExpr:
  override def children: Seq[VExpr] = Seq(tree)
  def ptype: PType                  = tree.ptype
  def display: String               = tree.display
  def id: ExprId                    = tree.id

  private lazy val program: CompiledExpr.Program = CompiledExpr.compile(tree)

  // Shared by the operator's parallel morsels: the node is created per query and operator
  private val batches = AtomicInteger()
  private val bails   = AtomicInteger()
  @volatile
  private var disabled = false

  def eval(b: Batch): Vec =
    // The kernels evaluate constant operands even over no rows, failing as they do
    if disabled || b.size == 0 then
      tree.eval(b)
    else
      val v = program.eval(b)
      val k = batches.incrementAndGet()
      if v == null then
        val f = bails.incrementAndGet()
        if k >= CompiledExpr.MinBatchesToDisable && f * CompiledExpr.DisableRatio > k then
          disabled = true
        program.fallback(b)
      else
        v

  /**
    * The positions of the rows of `b` for which this expression is TRUE, ascending, or null when
    * every row is, as `b.maskPositions` of its TRUE rows
    */
  def positions(b: Batch): Array[Int] =
    // The program gives positions of BOOLEAN values only; a condition may be of another type
    if disabled || b.size == 0 || ptype != PType.Bool then
      b.maskPositions(Kernels.trueMask(tree.eval(b)))
    else
      val p = program.positions(b)
      val k = batches.incrementAndGet()
      if p == null then
        val f = bails.incrementAndGet()
        if k >= CompiledExpr.MinBatchesToDisable && f * CompiledExpr.DisableRatio > k then
          disabled = true
        b.maskPositions(Kernels.trueMask(program.fallback(b)))
      else if p eq CompiledExpr.AllRows then
        null
      else
        p

  /** Whether the node evaluates by its kernels after too many fallbacks (for tests) */
  private[expr] def isDisabled: Boolean = disabled

end CompiledExpr

object CompiledExpr:

  // Every row of a batch, from `Program.positions`
  private[expr] val AllRows: Array[Int] = new Array[Int](0)

  /** Rows per chunk of the registers */
  private[expr] final val Chunk = 1024

  /** The fewest operators a compiled tree has: one operator writes one vector either way */
  final val MinOps = 2

  /** More than one fallback in this many batches switches a node to its kernels */
  private final val DisableRatio = 16

  private final val MinBatchesToDisable = 16

  /** Fewer WHENs than this compare one by one: a branch table pays off only over several */
  private final val MinSwitchWhens = 3

  // A dense switch table covers constants this close together
  private final val MaxDenseSwitch = 4096

  /** Thrown for a row the program doesn't compute as the kernels do, or a failing leaf */
  private[expr] object Bail extends ControlThrowable

  // Register kinds
  private[expr] final val B = 0
  private[expr] final val L = 1
  private[expr] final val D = 2
  // Bytes: strings as UTF-8, and binary values ([[CompiledBytes]])
  private[expr] final val Y = 3

  private def kindOf(t: PType): Int =
    t match
      case PType.Bool =>
        B
      case PType.Int32 | PType.Int64 =>
        L
      case PType.Float64 =>
        D
      case PType.Str | PType.BinaryT =>
        Y
      case _ =>
        -1

  // A leaf's register kind: a DATE or TIMESTAMP leaf, which only a date part reads, in a long one
  private def leafKindOf(t: PType): Int =
    if DateParts.isTemporal(t) then
      L
    else
      kindOf(t)

  /** Whether a value of type `t` can be held in a register */
  private[engine] def inRegisters(t: PType): Boolean = kindOf(t) >= 0

  // All-false NULLs of a register or leaf without NULLs; never written
  private[expr] val NoNulls = new Array[Boolean](Chunk)

  /**
    * `e` with each maximal tree of at least [[MinOps]] operators the program computes compiled into
    * a [[CompiledExpr]]. Expression types [[VExprs.mapChildren]] doesn't know stay as they are
    */
  def rewrite(e: VExpr): VExpr =
    e match
      case _: CompiledExpr | _: FusedArith =>
        e
      case x: InList if x.substringRegions && SubstringInList.of(x.child, x.values) != null =>
        // Compares each string's region in place (`substring_in_lists`): a compiled substring
        // would build the substrings, encoding a column held as Strings first
        x.copy(child = mapped(x.child, rewrite))
      case _ if compilable(e) =>
        CompiledExpr(leavesOf(e))
      case _ if e.children.isEmpty =>
        e
      case _ =>
        mapped(e, rewrite)

  /**
    * A filter condition rewritten as [[rewrite]] does below its top-level ANDs and ORs, which
    * [[Selection]] evaluates part by part, short-circuited and reordered
    */
  def rewriteCondition(e: VExpr): VExpr =
    e match
      case AndExpr(l, r) =>
        AndExpr(rewriteCondition(l), rewriteCondition(r))
      case OrExpr(l, r) =>
        OrExpr(rewriteCondition(l), rewriteCondition(r))
      case _ =>
        rewrite(e)

  private def mapped(e: VExpr, f: VExpr => VExpr): VExpr =
    try
      VExprs.mapChildren(e, f)
    catch
      case _: IllegalStateException =>
        e

  // The operators of the tree rooted at e, with their leaves rewritten. A CASE the program
  // computes doesn't look its branches up with the kernel's table (`case_lookup`)
  private def leavesOf(e: VExpr): VExpr =
    if isOp(e) then
      mapped(e, leavesOf) match
        case c: CaseWhen if c.lookup =>
          c.copy(lookup = false)
        case other =>
          other
    else
      rewrite(e)

  /**
    * Whether `e` is a tree [[rewrite]] compiles: at least [[MinOps]] operators, or one that a
    * special kernel would otherwise compute ([[outsideCompiled]]), such as a substring that common
    * subexpressions leave as a column of its own
    */
  private def compilable(e: VExpr): Boolean =
    isOp(e) && (
      ops(e) >= MinOps || {
        e match
          case r: RowFn =>
            DateParts.of(r) >= 0 ||
            CompiledBytes
              .fnOf(r)
              .exists {
                case _: CompiledBytes.Fn.Substring | _: CompiledBytes.Fn.Concat |
                    _: CompiledBytes.Fn.Digest | CompiledBytes.Fn.Utf8 =>
                  true
                case _ =>
                  false
              }
          case c: CastExpr =>
            c.ptype == PType.Str && c.child.ptype != PType.Str
          case _ =>
            false
      }
    )

  private def ops(e: VExpr): Int =
    if isOp(e) then
      1 + e.children.map(ops).sum
    else
      0

  private def isNullConst(e: VExpr): Boolean =
    e match
      case Const(null, _) =>
        true
      case _ =>
        false

  // Whether a branch of type `from` casts to `to` as the program computes it: a widening
  private def castable(from: PType, to: PType): Boolean =
    from == to && kindOf(to) >= 0 ||
      (from == PType.Int32 && to == PType.Int64) ||
      (from.isIntegral && to == PType.Float64)

  /**
    * `e` with `f` applied outside the operator trees that [[rewrite]] compiles: lowering's special
    * kernels (`vector_substring`, `vector_utf8`, `integer_text_bytes`, ...) would turn their calls
    * into leaves the program doesn't compute. Their leaves are still rewritten by `f`
    */
  def outsideCompiled(e: VExpr, f: VExpr => VExpr): VExpr =
    def protect(x: VExpr): VExpr =
      if compilable(x) then
        Held(regionLeaves(x))
      else if x.children.isEmpty then
        x
      else
        mapped(x, protect)
    def regionLeaves(x: VExpr): VExpr =
      if isOp(x) then
        mapped(x, regionLeaves)
      else
        outsideCompiled(x, f)
    def release(x: VExpr): VExpr =
      x match
        case Held(t) =>
          t
        case _ if x.children.isEmpty =>
          x
        case _ =>
          mapped(x, release)
    def holds(x: VExpr): Boolean = x.isInstanceOf[Held] || x.children.exists(holds)
    val held                     = protect(e)
    if !holds(held) then
      f(e)
    else
      val out = release(f(held))
      // A rewrite that kept a held tree where it can't be released: rewrite all of e instead
      if holds(out) then
        f(e)
      else
        out

  end outsideCompiled

  /** A compiled tree kept from lowering's rewrites, opaque to them: it has no children */
  private final case class Held(tree: VExpr) extends VExpr:
    def ptype: PType        = tree.ptype
    def display: String     = tree.display
    def id: ExprId          = tree.id
    def eval(b: Batch): Vec = tree.eval(b)

  /** Whether `e` is an operator the program computes */
  private[engine] def isOp(e: VExpr): Boolean =
    e.children.forall(CompiledBytes.constOk) && isOpOf(e)

  private def isOpOf(e: VExpr): Boolean =
    e match
      case c: CastExpr if CompiledBytes.isByteCast(c) =>
        true
      case _: Arith | _: Negate | _: CastExpr =>
        FusedArith.isOp(e)
      case Compare(op, l, r) if l.ptype == r.ptype && kindOf(l.ptype) == Y =>
        (
          op == CmpOp.Eq || op == CmpOp.Ne
        ) && CompiledBytes.constOk(l) && CompiledBytes.constOk(r)
      case Compare(_, l, r) =>
        l.ptype == r.ptype && (kindOf(l.ptype) == L || kindOf(l.ptype) == D)
      case c: InList =>
        CompiledBytes.isByteIn(c)
      case l: LikeExpr =>
        l.child.ptype == PType.Str && LikeBytes.compile(
          l.pattern,
          l.caseInsensitive,
          l.escape
        ) != null
      case r: RowFn =>
        CompiledBytes.fnOf(r).isDefined || DateParts.of(r) >= 0
      case AndExpr(l, r) =>
        l.ptype == PType.Bool && r.ptype == PType.Bool && !perDictEntry(e)
      case OrExpr(l, r) =>
        l.ptype == PType.Bool && r.ptype == PType.Bool && !perDictEntry(e)
      case NotExpr(c) =>
        c.ptype == PType.Bool && !perDictEntry(e)
      case IsNullExpr(c, _, deferred) =>
        !deferred && kindOf(c.ptype) >= 0
      case Coalesce(args, t) =>
        kindOf(t) >= 0 && args.exists(!isNullConst(_)) &&
        args.forall(a =>
          (
            isNullConst(a) || castable(a.ptype, t)
          ) && CompiledBytes.constOk(a)
        )
      case c: CaseWhen =>
        def branch(v: VExpr): Boolean = isNullConst(v) || castable(v.ptype, c.ptype)
        kindOf(c.ptype) >= 0 && c.whens.forall((w, v) => w.ptype == PType.Bool && branch(v)) &&
        c.elseExpr.forall(branch) && c.elseExpr.forall(CompiledBytes.constOk) &&
        c.whens.forall((_, v) => CompiledBytes.constOk(v))
      case _ =>
        false

  // A condition that a filter evaluates once per dictionary entry ([[DictionaryPredicates]])
  private def perDictEntry(e: VExpr): Boolean = DictionaryPredicates.singleStrColumn(e).isDefined

  /** A CASE whose conditions all test one operand for equality with constants */
  private final case class Switch(operand: VExpr, consts: IndexedSeq[Any])

  private def switchOf(c: CaseWhen): Option[Switch] =
    if c.whens.size < MinSwitchWhens then
      None
    else
      // Only literal constants, as CaseWhen.Lookup takes them
      val tests = c
        .whens
        .map(_._1)
        .map {
          case Compare(CmpOp.Eq, l, Const(v, t)) if t == l.ptype && !l.isInstanceOf[Const] =>
            Some((l, v))
          case Compare(CmpOp.Eq, Const(v, t), r) if t == r.ptype && !r.isInstanceOf[Const] =>
            Some((r, v))
          case _ =>
            None
        }
      if tests.exists(_.isEmpty) then
        None
      else
        val ts                        = tests.flatten
        val operand                   = ts.head._1
        def constant(v: Any): Boolean =
          v match
            case null =>
              false
            case s: String =>
              CompiledBytes.validText(s)
            case _ =>
              true
        if ts.forall((x, v) => x == operand && constant(v)) && !RowFn.callsVolatile(operand) &&
          (kindOf(operand.ptype) == L || operand.ptype == PType.Str)
        then
          Some(Switch(operand, ts.map(_._2).toIndexedSeq))
        else
          None

  /** Registers, leaf values, and spilled values of one evaluation */
  private[expr] final class Frame(
      kinds: Array[Int],
      leafCount: Int,
      slotKinds: Array[Int],
      outputCount: Int = 1
  ):
    private def regs[A](k: Int, mk: => A)(using scala.reflect.ClassTag[A]): Array[A] =
      Array.tabulate(kinds.length)(r =>
        if kinds(r) == k then
          mk
        else
          null.asInstanceOf[A]
      )

    val longs: Array[Array[Long]]     = regs(L, new Array[Long](Chunk))
    val doubles: Array[Array[Double]] = regs(D, new Array[Double](Chunk))
    val bools: Array[Array[Boolean]]  = regs(B, new Array[Boolean](Chunk))
    // A register's NULLs in the current chunk are in `nulls` when `has` is set; none otherwise
    val nulls: Array[Array[Boolean]] = Array.fill(kinds.length)(new Array[Boolean](Chunk))
    val has: Array[Boolean]          = new Array[Boolean](kinds.length)

    // Byte registers: row i of register r is `bases(r)` from `starts(r)(i)` for `lens(r)(i)` bytes,
    // where `bases(r)` is the register's own `arenas(r)` or an array that outlives the chunk (a
    // leaf's bytes, a constant, a spill slot). `ascii(r)`: every row is ASCII
    val starts: Array[Array[Int]]  = regs(Y, new Array[Int](Chunk))
    val lens: Array[Array[Int]]    = regs(Y, new Array[Int](Chunk))
    val arenas: Array[Array[Byte]] = regs(Y, new Array[Byte](CompiledBytes.InitArena))
    val bases: Array[Array[Byte]]  = new Array[Array[Byte]](kinds.length)
    val ascii: Array[Boolean]      = new Array[Boolean](kinds.length)
    // An arena a blend writes into before it becomes the register's own
    var spare: Array[Byte] = new Array[Byte](CompiledBytes.InitArena)

    // Leaf values over the whole batch
    val leafInts: Array[Array[Int]]       = new Array[Array[Int]](leafCount)
    val leafLongs: Array[Array[Long]]     = new Array[Array[Long]](leafCount)
    val leafDoubles: Array[Array[Double]] = new Array[Array[Double]](leafCount)
    val leafBools: Array[Array[Boolean]]  = new Array[Array[Boolean]](leafCount)
    val leafNulls: Array[Array[Boolean]]  = new Array[Array[Boolean]](leafCount)
    // A guarded leaf that no row needs: every row is NULL
    val leafAllNull: Array[Boolean] = new Array[Boolean](leafCount)
    // Byte leaves, as [[StrVec.Bytes]] holds them: row i is source row `leafIndex(i)` (i without an
    // index), from `leafOffsets(r)` until `leafOffsets(r + 1)` in `leafData`
    val leafData: Array[Array[Byte]]   = new Array[Array[Byte]](leafCount)
    val leafOffsets: Array[Array[Int]] = new Array[Array[Int]](leafCount)
    val leafIndex: Array[Array[Int]]   = new Array[Array[Int]](leafCount)
    val leafAscii: Array[Boolean]      = new Array[Boolean](leafCount)

    // Registers spilled over the whole batch between stages, kept for the next batches
    val slotLongs: Array[Array[Long]]     = new Array[Array[Long]](slotKinds.length)
    val slotDoubles: Array[Array[Double]] = new Array[Array[Double]](slotKinds.length)
    val slotBools: Array[Array[Boolean]]  = new Array[Array[Boolean]](slotKinds.length)
    val slotNulls: Array[Array[Boolean]]  = new Array[Array[Boolean]](slotKinds.length)
    // Spilled bytes, copied: the register's base may be its arena, which the next chunk reuses
    val slotStarts: Array[Array[Int]] = new Array[Array[Int]](slotKinds.length)
    val slotLens: Array[Array[Int]]   = new Array[Array[Int]](slotKinds.length)
    val slotData: Array[Array[Byte]]  = new Array[Array[Byte]](slotKinds.length)
    val slotPos: Array[Int]           = new Array[Int](slotKinds.length)
    val slotAscii: Array[Boolean]     = new Array[Boolean](slotKinds.length)

    // The results, one per output of the program
    val outInts: Array[Array[Int]]       = new Array[Array[Int]](outputCount)
    val outLongs: Array[Array[Long]]     = new Array[Array[Long]](outputCount)
    val outDoubles: Array[Array[Double]] = new Array[Array[Double]](outputCount)
    val outBools: Array[Array[Boolean]]  = new Array[Array[Boolean]](outputCount)
    val outNulls: Array[Array[Boolean]]  = new Array[Array[Boolean]](outputCount)
    val outAnyNull: Array[Boolean]       = new Array[Boolean](outputCount)
    var outLength: Int                   = 0
    // A byte result: row i from `outOffsets(j)(i)` until `outOffsets(j)(i + 1)` in `outData(j)`
    val outData: Array[Array[Byte]]   = new Array[Array[Byte]](outputCount)
    val outOffsets: Array[Array[Int]] = new Array[Array[Int]](outputCount)
    val outAscii: Array[Boolean]      = new Array[Boolean](outputCount)
    // In place of the BOOLEAN result of a condition: the positions of its TRUE rows, in order
    var outPositions: Array[Int]   = null
    var outCount: Int              = 0
    var positionBuffer: Array[Int] = null
    def prepare(n: Int): Unit      =
      var k = 0
      while k < slotKinds.length do
        if slotNulls(k) == null || slotNulls(k).length < n then
          slotNulls(k) = new Array[Boolean](n)
          slotKinds(k) match
            case L =>
              slotLongs(k) = new Array[Long](n)
            case D =>
              slotDoubles(k) = new Array[Double](n)
            case Y =>
              slotStarts(k) = new Array[Int](n)
              slotLens(k) = new Array[Int](n)
              if slotData(k) == null then
                slotData(k) = new Array[Byte](CompiledBytes.InitArena)
            case _ =>
              slotBools(k) = new Array[Boolean](n)
        slotPos(k) = 0
        slotAscii(k) = true
        k += 1
      java.util.Arrays.fill(outNulls.asInstanceOf[Array[AnyRef]], null)
      java.util.Arrays.fill(outAnyNull, false)
      java.util.Arrays.fill(outAscii, true)
      outLength = n

    def clear(): Unit =
      java.util.Arrays.fill(leafInts.asInstanceOf[Array[AnyRef]], null)
      java.util.Arrays.fill(leafLongs.asInstanceOf[Array[AnyRef]], null)
      java.util.Arrays.fill(leafDoubles.asInstanceOf[Array[AnyRef]], null)
      java.util.Arrays.fill(leafBools.asInstanceOf[Array[AnyRef]], null)
      java.util.Arrays.fill(leafNulls.asInstanceOf[Array[AnyRef]], null)
      java.util.Arrays.fill(leafData.asInstanceOf[Array[AnyRef]], null)
      java.util.Arrays.fill(leafOffsets.asInstanceOf[Array[AnyRef]], null)
      java.util.Arrays.fill(leafIndex.asInstanceOf[Array[AnyRef]], null)
      java.util.Arrays.fill(bases.asInstanceOf[Array[AnyRef]], null)
      java.util.Arrays.fill(leafAllNull, false)
      java.util.Arrays.fill(outInts.asInstanceOf[Array[AnyRef]], null)
      java.util.Arrays.fill(outLongs.asInstanceOf[Array[AnyRef]], null)
      java.util.Arrays.fill(outDoubles.asInstanceOf[Array[AnyRef]], null)
      java.util.Arrays.fill(outBools.asInstanceOf[Array[AnyRef]], null)
      java.util.Arrays.fill(outNulls.asInstanceOf[Array[AnyRef]], null)
      java.util.Arrays.fill(outData.asInstanceOf[Array[AnyRef]], null)
      java.util.Arrays.fill(outOffsets.asInstanceOf[Array[AnyRef]], null)
      outPositions = null

  end Frame

  /** One loop over rows s until s + n of a chunk */
  private[expr] trait Step:
    def run(f: Frame, s: Int, n: Int): Unit

  // NULLs of register r in this chunk, or null for none
  private[expr] inline def nullsOf(f: Frame, r: Int): Array[Boolean] =
    if f.has(r) then
      f.nulls(r)
    else
      null

  // The active rows `act` (-1 for all), or null for all
  private[expr] inline def activeOf(f: Frame, act: Int): Array[Boolean] =
    if act >= 0 then
      f.bools(act)
    else
      null

  // Whether row i is NULL or inactive, where the kernels don't check it
  private[expr] inline def skip(nl: Array[Boolean], ac: Array[Boolean], i: Int): Boolean =
    (
      nl != null && nl(i)
    ) || (ac != null && !ac(i))

  private[expr] def copyNulls(f: Frame, src: Int, dst: Int, n: Int): Unit =
    val h = f.has(src)
    if h && src != dst then
      System.arraycopy(f.nulls(src), 0, f.nulls(dst), 0, n)
    f.has(dst) = h

  /**
    * An operand of a binary step: a register, or a constant when `reg` is -1. Operands are never
    * both constants, and constants are never NULL
    */
  private[expr] final case class Operand(reg: Int, l: Long, d: Double):
    def isConst: Boolean = reg < 0

  // NULLs of a strict operator over a and b into dst
  private[expr] def strictNulls(f: Frame, a: Operand, b: Operand, dst: Int, n: Int): Unit =
    val ha = !a.isConst && f.has(a.reg)
    val hb = !b.isConst && f.has(b.reg)
    if ha && hb then
      val x = f.nulls(a.reg)
      val y = f.nulls(b.reg)
      val o = f.nulls(dst)
      var i = 0
      while i < n do
        o(i) = x(i) || y(i)
        i += 1
    else if ha then
      if a.reg != dst then
        System.arraycopy(f.nulls(a.reg), 0, f.nulls(dst), 0, n)
    else if hb then
      if b.reg != dst then
        System.arraycopy(f.nulls(b.reg), 0, f.nulls(dst), 0, n)
    f.has(dst) = ha || hb

  /** A leaf's values into a register of its kind */
  private final class Load(leaf: Int, dst: Int, kind: Int) extends Step:
    def run(f: Frame, s: Int, n: Int): Unit =
      if f.leafAllNull(leaf) then
        java.util.Arrays.fill(f.nulls(dst), 0, n, true)
        f.has(dst) = true
      else
        kind match
          case L =>
            val o  = f.longs(dst)
            val is = f.leafInts(leaf)
            if is != null then
              var i = 0
              while i < n do
                o(i) = is(s + i)
                i += 1
            else
              System.arraycopy(f.leafLongs(leaf), s, o, 0, n)
          case D =>
            System.arraycopy(f.leafDoubles(leaf), s, f.doubles(dst), 0, n)
          case _ =>
            System.arraycopy(f.leafBools(leaf), s, f.bools(dst), 0, n)
        val ln = f.leafNulls(leaf)
        if ln != null then
          System.arraycopy(ln, s, f.nulls(dst), 0, n)
          f.has(dst) = true
        else
          f.has(dst) = false

  private final class FillLong(v: Long, dst: Int) extends Step:
    def run(f: Frame, s: Int, n: Int): Unit =
      java.util.Arrays.fill(f.longs(dst), 0, n, v)
      f.has(dst) = false

  private final class FillDouble(v: Double, dst: Int) extends Step:
    def run(f: Frame, s: Int, n: Int): Unit =
      java.util.Arrays.fill(f.doubles(dst), 0, n, v)
      f.has(dst) = false

  private final class FillBool(v: Boolean, dst: Int) extends Step:
    def run(f: Frame, s: Int, n: Int): Unit =
      java.util.Arrays.fill(f.bools(dst), 0, n, v)
      f.has(dst) = false

  /** Every row NULL */
  private[expr] final class FillNull(dst: Int, kind: Int) extends Step:
    def run(f: Frame, s: Int, n: Int): Unit =
      kind match
        case L =>
          java.util.Arrays.fill(f.longs(dst), 0, n, 0L)
        case D =>
          java.util.Arrays.fill(f.doubles(dst), 0, n, 0.0)
        case Y =>
          CompiledBytes.empty(f, dst, n)
        case _ =>
          java.util.Arrays.fill(f.bools(dst), 0, n, false)
      java.util.Arrays.fill(f.nulls(dst), 0, n, true)
      f.has(dst) = true

  /** INTEGER or BIGINT values as doubles, as [[Kernels.asDoubles]] converts them */
  private final class ToDouble(src: Int, dst: Int) extends Step:
    def run(f: Frame, s: Int, n: Int): Unit =
      val a = f.longs(src)
      val o = f.doubles(dst)
      var i = 0
      while i < n do
        o(i) = a(i).toDouble
        i += 1
      copyNulls(f, src, dst, n)

  /**
    * Doubles rounded half to even into INTEGER (`int32`) or BIGINT values, as [[Kernels.cast]]
    * rounds them; NaN and values past the type bail
    */
  private final class ToLong(src: Int, dst: Int, int32: Boolean, act: Int) extends Step:
    private val (lo, hi) =
      if int32 then
        (Int.MinValue.toDouble, Int.MaxValue.toDouble + 1)
      else
        (-9.223372036854775808e18, 9.223372036854775808e18)

    def run(f: Frame, s: Int, n: Int): Unit =
      copyNulls(f, src, dst, n)
      val a  = f.doubles(src)
      val o  = f.longs(dst)
      val nl = nullsOf(f, dst)
      val ac = activeOf(f, act)
      val l  = lo
      val h  = hi
      var i  = 0
      var ok = true
      while i < n do
        val r = Math.rint(a(i))
        ok &= (
          r >= l && r < h
        ) || skip(nl, ac, i)
        o(i) = r.toLong
        i += 1
      if !ok then
        throw Bail

  /** Bails for a value past INTEGER */
  private final class CheckInt(reg: Int, act: Int) extends Step:
    def run(f: Frame, s: Int, n: Int): Unit = checkInts(f, reg, act, n)

  private def checkInts(f: Frame, reg: Int, act: Int, n: Int): Unit =
    val a  = f.longs(reg)
    val nl = nullsOf(f, reg)
    val ac = activeOf(f, act)
    var i  = 0
    var ok = true
    if nl == null && ac == null then
      while i < n do
        val v = a(i)
        ok &= v == v.toInt
        i += 1
    else
      while i < n do
        val v = a(i)
        ok &= v == v.toInt || skip(nl, ac, i)
        i += 1
    if !ok then
      throw Bail

  private final class NegateLong(reg: Int, int32: Boolean, act: Int) extends Step:
    def run(f: Frame, s: Int, n: Int): Unit =
      val a  = f.longs(reg)
      val nl = nullsOf(f, reg)
      val ac = activeOf(f, act)
      var i  = 0
      var ok = true
      while i < n do
        val x = a(i)
        ok &= x != Long.MinValue || skip(nl, ac, i)
        a(i) = -x
        i += 1
      if !ok then
        throw Bail
      if int32 then
        checkInts(f, reg, act, n)

  private final class NegateDouble(reg: Int) extends Step:
    def run(f: Frame, s: Int, n: Int): Unit =
      val a = f.doubles(reg)
      var i = 0
      while i < n do
        a(i) = -a(i)
        i += 1

  // One loop of `fn` over register or constant operands into o
  private inline def loopLong[A](
      f: Frame,
      n: Int,
      o: Array[A],
      a: Operand,
      b: Operand,
      inline fn: (Long, Long, Int) => A
  ): Unit =
    var i = 0
    if a.isConst then
      val x  = a.l
      val ys = f.longs(b.reg)
      while i < n do
        o(i) = fn(x, ys(i), i)
        i += 1
    else if b.isConst then
      val xs = f.longs(a.reg)
      val y  = b.l
      while i < n do
        o(i) = fn(xs(i), y, i)
        i += 1
    else
      val xs = f.longs(a.reg)
      val ys = f.longs(b.reg)
      while i < n do
        o(i) = fn(xs(i), ys(i), i)
        i += 1

  private inline def loopDouble[A](
      f: Frame,
      n: Int,
      o: Array[A],
      a: Operand,
      b: Operand,
      inline fn: (Double, Double, Int) => A
  ): Unit =
    var i = 0
    if a.isConst then
      val x  = a.d
      val ys = f.doubles(b.reg)
      while i < n do
        o(i) = fn(x, ys(i), i)
        i += 1
    else if b.isConst then
      val xs = f.doubles(a.reg)
      val y  = b.d
      while i < n do
        o(i) = fn(xs(i), y, i)
        i += 1
    else
      val xs = f.doubles(a.reg)
      val ys = f.doubles(b.reg)
      while i < n do
        o(i) = fn(xs(i), ys(i), i)
        i += 1

  // Operations
  private final val Add    = 0
  private final val Sub    = 1
  private final val Mul    = 2
  private final val Div    = 3
  private final val IntDiv = 4
  private final val Mod    = 5
  private final val Xor    = 6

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

  // A quotient that the kernels compute otherwise: by zero (an error, or NULL for `/`), or the
  // overflowing Long.MinValue / -1. A skipped row's value is never read
  private inline def quotient(x: Long, y: Long, skipped: Boolean): Long =
    if y == 0 || (y == -1 && x == Long.MinValue) then
      if !skipped then
        throw Bail
      0L
    else
      x / y

  private inline def remainder(x: Long, y: Long, skipped: Boolean): Long =
    if y == 0 then
      if !skipped then
        throw Bail
      0L
    else
      x % y

  // Exact `fn`, or 0 in a skipped row, where an overflow is no error
  private inline def exact(skipped: Boolean, inline fn: Long): Long =
    if skipped then
      0L
    else
      fn

  /** INTEGER or BIGINT arithmetic, exact: an overflow bails */
  private final class LongArith(op: Int, a: Operand, b: Operand, dst: Int, int32: Boolean, act: Int)
      extends Step:
    def run(f: Frame, s: Int, n: Int): Unit =
      strictNulls(f, a, b, dst, n)
      val o  = f.longs(dst)
      val nl = nullsOf(f, dst)
      val ac = activeOf(f, act)
      if nl == null && ac == null then
        op match
          case Add =>
            loopLong(f, n, o, a, b, (x, y, _) => Math.addExact(x, y))
          case Sub =>
            loopLong(f, n, o, a, b, (x, y, _) => Math.subtractExact(x, y))
          case Mul =>
            loopLong(f, n, o, a, b, (x, y, _) => Math.multiplyExact(x, y))
          case Mod =>
            loopLong(f, n, o, a, b, (x, y, _) => remainder(x, y, false))
          case Xor =>
            loopLong(f, n, o, a, b, (x, y, _) => x ^ y)
          case _ =>
            loopLong(f, n, o, a, b, (x, y, _) => quotient(x, y, false))
      else
        op match
          case Add =>
            loopLong(f, n, o, a, b, (x, y, i) => exact(skip(nl, ac, i), Math.addExact(x, y)))
          case Sub =>
            loopLong(f, n, o, a, b, (x, y, i) => exact(skip(nl, ac, i), Math.subtractExact(x, y)))
          case Mul =>
            loopLong(f, n, o, a, b, (x, y, i) => exact(skip(nl, ac, i), Math.multiplyExact(x, y)))
          case Mod =>
            loopLong(f, n, o, a, b, (x, y, i) => remainder(x, y, skip(nl, ac, i)))
          case Xor =>
            loopLong(f, n, o, a, b, (x, y, _) => x ^ y)
          case _ =>
            loopLong(f, n, o, a, b, (x, y, i) => quotient(x, y, skip(nl, ac, i)))
      if int32 then
        checkInts(f, dst, act, n)

    end run

  end LongArith

  private inline def floorQuotient(x: Double, y: Double, skipped: Boolean): Double =
    if y == 0.0 && !skipped then
      throw Bail
    math.floor(x / y)

  /** DOUBLE arithmetic, as [[Kernels.arith]] computes it */
  private final class DoubleArith(op: Int, a: Operand, b: Operand, dst: Int, act: Int) extends Step:
    def run(f: Frame, s: Int, n: Int): Unit =
      strictNulls(f, a, b, dst, n)
      val o = f.doubles(dst)
      op match
        case Add =>
          loopDouble(f, n, o, a, b, (x, y, _) => x + y)
        case Sub =>
          loopDouble(f, n, o, a, b, (x, y, _) => x - y)
        case Mul =>
          loopDouble(f, n, o, a, b, (x, y, _) => x * y)
        case Div =>
          loopDouble(f, n, o, a, b, (x, y, _) => x / y)
        case Mod =>
          loopDouble(f, n, o, a, b, (x, y, _) => x % y)
        case _ =>
          val nl = nullsOf(f, dst)
          val ac = activeOf(f, act)
          loopDouble(f, n, o, a, b, (x, y, i) => floorQuotient(x, y, skip(nl, ac, i)))

  /** INTEGER or BIGINT comparison */
  private final class CompareLong(op: CmpOp, a: Operand, b: Operand, dst: Int) extends Step:
    def run(f: Frame, s: Int, n: Int): Unit =
      strictNulls(f, a, b, dst, n)
      val o = f.bools(dst)
      op match
        case CmpOp.Eq =>
          loopLong(f, n, o, a, b, (x, y, _) => x == y)
        case CmpOp.Ne =>
          loopLong(f, n, o, a, b, (x, y, _) => x != y)
        case CmpOp.Lt =>
          loopLong(f, n, o, a, b, (x, y, _) => x < y)
        case CmpOp.Le =>
          loopLong(f, n, o, a, b, (x, y, _) => x <= y)
        case CmpOp.Gt =>
          loopLong(f, n, o, a, b, (x, y, _) => x > y)
        case CmpOp.Ge =>
          loopLong(f, n, o, a, b, (x, y, _) => x >= y)

  /** DOUBLE comparison in SQL's order ([[Doubles.compare]]): NaN equals NaN and is above all */
  private final class CompareDouble(op: CmpOp, a: Operand, b: Operand, dst: Int) extends Step:
    def run(f: Frame, s: Int, n: Int): Unit =
      strictNulls(f, a, b, dst, n)
      val o = f.bools(dst)
      op match
        case CmpOp.Eq =>
          loopDouble(f, n, o, a, b, (x, y, _) => Doubles.compare(x, y) == 0)
        case CmpOp.Ne =>
          loopDouble(f, n, o, a, b, (x, y, _) => Doubles.compare(x, y) != 0)
        case CmpOp.Lt =>
          loopDouble(f, n, o, a, b, (x, y, _) => Doubles.compare(x, y) < 0)
        case CmpOp.Le =>
          loopDouble(f, n, o, a, b, (x, y, _) => Doubles.compare(x, y) <= 0)
        case CmpOp.Gt =>
          loopDouble(f, n, o, a, b, (x, y, _) => Doubles.compare(x, y) > 0)
        case CmpOp.Ge =>
          loopDouble(f, n, o, a, b, (x, y, _) => Doubles.compare(x, y) >= 0)

  /** Three-valued AND (or OR with `or`) of registers l and r, into l, as [[Kernels.and]] */
  private final class Logical(l: Int, r: Int, or: Boolean) extends Step:
    def run(f: Frame, s: Int, n: Int): Unit =
      val av = f.bools(l)
      val bv = f.bools(r)
      var i  = 0
      if !f.has(l) && !f.has(r) then
        if or then
          while i < n do
            av(i) = av(i) | bv(i)
            i += 1
        else
          while i < n do
            av(i) = av(i) & bv(i)
            i += 1
      else
        val an =
          if f.has(l) then
            f.nulls(l)
          else
            NoNulls
        val bn =
          if f.has(r) then
            f.nulls(r)
          else
            NoNulls
        val o = f.nulls(l)
        if or then
          while i < n do
            val aN = an(i)
            val bN = bn(i)
            val t  =
              (
                av(i) & !aN
              ) | (bv(i) & !bN)
            av(i) = t
            o(i) = !t & (aN | bN)
            i += 1
        else
          while i < n do
            val aN     = an(i)
            val bN     = bn(i)
            val aFalse = !av(i) & !aN
            val bFalse = !bv(i) & !bN
            av(i) = av(i) & !aN & bv(i) & !bN
            o(i) =
              !(
                aFalse | bFalse
              ) & (aN | bN)
            i += 1
        f.has(l) = true
      end if

    end run

  end Logical

  /**
    * The active rows of the right side of AND (or OR with `or`): the rows of `act` where l is not
    * FALSE (not TRUE), counting NULL as either
    */
  private final class RightRows(l: Int, act: Int, dst: Int, or: Boolean) extends Step:
    def run(f: Frame, s: Int, n: Int): Unit =
      val v  = f.bools(l)
      val nl =
        if f.has(l) then
          f.nulls(l)
        else
          NoNulls
      val ac = activeOf(f, act)
      val o  = f.bools(dst)
      var i  = 0
      while i < n do
        o(i) =
          (
            nl(i) || v(i) != or
          ) && (ac == null || ac(i))
        i += 1
      f.has(dst) = false

  private final class Not(reg: Int) extends Step:
    def run(f: Frame, s: Int, n: Int): Unit =
      val a = f.bools(reg)
      var i = 0
      while i < n do
        a(i) = !a(i)
        i += 1

  private final class IsNull(src: Int, dst: Int, negate: Boolean) extends Step:
    def run(f: Frame, s: Int, n: Int): Unit =
      val o = f.bools(dst)
      if f.has(src) then
        val nl = f.nulls(src)
        var i  = 0
        while i < n do
          o(i) = nl(i) != negate
          i += 1
      else
        java.util.Arrays.fill(o, 0, n, negate)
      f.has(dst) = false

  /** A copy of active rows */
  private final class CopyBool(src: Int, dst: Int) extends Step:
    def run(f: Frame, s: Int, n: Int): Unit =
      System.arraycopy(f.bools(src), 0, f.bools(dst), 0, n)
      f.has(dst) = false

  /**
    * The rows of `pending` where condition c is TRUE into `taken`, which leave `pending`: a WHEN
    * takes the rows no earlier WHEN took
    */
  private final class Take(c: Int, pending: Int, taken: Int) extends Step:
    def run(f: Frame, s: Int, n: Int): Unit =
      val cv = f.bools(c)
      val cn =
        if f.has(c) then
          f.nulls(c)
        else
          NoNulls
      val p = f.bools(pending)
      val t = f.bools(taken)
      var i = 0
      while i < n do
        val x = p(i) & cv(i) & !cn(i)
        t(i) = x
        p(i) = p(i) & !x
        i += 1
      f.has(taken) = false

  /** The value and NULL of src into acc on the rows of `mask` */
  private final class Blend(acc: Int, src: Int, mask: Int, kind: Int) extends Step:
    def run(f: Frame, s: Int, n: Int): Unit =
      if kind == Y then
        CompiledBytes.blend(f, acc, src, f.bools(mask), n, pending = false)
      else
        blend(f, s, n)

    private def blend(f: Frame, s: Int, n: Int): Unit =
      val m  = f.bools(mask)
      val an = f.nulls(acc)
      val sn =
        if f.has(src) then
          f.nulls(src)
        else
          NoNulls
      var i = 0
      kind match
        case L =>
          val o = f.longs(acc)
          val x = f.longs(src)
          while i < n do
            if m(i) then
              o(i) = x(i)
              an(i) = sn(i)
            i += 1
        case D =>
          val o = f.doubles(acc)
          val x = f.doubles(src)
          while i < n do
            if m(i) then
              o(i) = x(i)
              an(i) = sn(i)
            i += 1
        case _ =>
          val o = f.bools(acc)
          val x = f.bools(src)
          while i < n do
            if m(i) then
              o(i) = x(i)
              an(i) = sn(i)
            i += 1
      end match

    end blend

  end Blend

  /** The rows of `act` where acc is NULL, into `pending`: those a later COALESCE argument fills */
  private final class NullRows(acc: Int, act: Int, pending: Int) extends Step:
    def run(f: Frame, s: Int, n: Int): Unit =
      val o = f.bools(pending)
      if f.has(acc) then
        val an = f.nulls(acc)
        val ac = activeOf(f, act)
        var i  = 0
        while i < n do
          o(i) = an(i) && (ac == null || ac(i))
          i += 1
      else
        java.util.Arrays.fill(o, 0, n, false)
      f.has(pending) = false

  /** The non-NULL rows of src among `pending` into acc */
  private final class FillPending(acc: Int, src: Int, pending: Int, kind: Int) extends Step:
    def run(f: Frame, s: Int, n: Int): Unit =
      if kind == Y then
        if f.has(acc) then
          CompiledBytes.blend(f, acc, src, f.bools(pending), n, pending = true)
      else if f.has(acc) then
        val p  = f.bools(pending)
        val an = f.nulls(acc)
        val sn =
          if f.has(src) then
            f.nulls(src)
          else
            NoNulls
        var i = 0
        kind match
          case L =>
            val o = f.longs(acc)
            val x = f.longs(src)
            while i < n do
              if p(i) && !sn(i) then
                o(i) = x(i)
                an(i) = false
              i += 1
          case D =>
            val o = f.doubles(acc)
            val x = f.doubles(src)
            while i < n do
              if p(i) && !sn(i) then
                o(i) = x(i)
                an(i) = false
              i += 1
          case _ =>
            val o = f.bools(acc)
            val x = f.bools(src)
            while i < n do
              if p(i) && !sn(i) then
                o(i) = x(i)
                an(i) = false
              i += 1
        end match

  end FillPending

  /**
    * The branch of a [[Switch]] each row takes, from the operand x's value: `m` (ELSE) for a NULL x
    * or a value no WHEN tests. A table indexed by `x - base` when the constants are close together,
    * else a binary search over the sorted constants
    */
  private final class SwitchTable(
      base: Long,
      dense: Array[Int],
      keys: Array[Long],
      whens: Array[Int],
      m: Int
  ):
    inline def branch(x: Long): Int =
      if dense != null then
        val k = x - base
        if k >= 0 && k < dense.length then
          dense(k.toInt)
        else
          m
      else
        val j = java.util.Arrays.binarySearch(keys, x)
        if j < 0 then
          m
        else
          whens(j)

  private object SwitchTable:
    def of(consts: IndexedSeq[Any], m: Int): SwitchTable =
      // The first WHEN of each constant, sorted by the constant
      val firsts = consts
        .zipWithIndex
        .map((c, k) => (ValueOps.toLong(c), k))
        .groupBy(_._1)
        .map((c, ks) => (c, ks.map(_._2).min))
        .toArray
        .sortBy(_._1)
      val lo   = firsts.head._1
      val hi   = firsts.last._1
      val span = BigInt(hi) - BigInt(lo)
      if span < MaxDenseSwitch then
        val t = Array.fill(span.toInt + 1)(m)
        firsts.foreach((c, k) =>
          t(
            (
              c - lo
            ).toInt
          ) = k
        )
        SwitchTable(lo, t, null, null, m)
      else
        SwitchTable(0L, null, firsts.map(_._1), firsts.map(_._2), m)

  /** Each row's branch index into dst (a long register without NULLs) */
  private final class SwitchBranch(x: Int, table: SwitchTable, dst: Int, m: Int) extends Step:
    def run(f: Frame, s: Int, n: Int): Unit =
      val v  = f.longs(x)
      val nl = nullsOf(f, x)
      val o  = f.longs(dst)
      var i  = 0
      if nl == null then
        while i < n do
          o(i) = table.branch(v(i))
          i += 1
      else
        while i < n do
          o(i) =
            if nl(i) then
              m
            else
              table.branch(v(i))
          i += 1
      f.has(dst) = false

  private inline def branchAt(
      t: SwitchTable,
      m: Int,
      v: Array[Long],
      nl: Array[Boolean],
      i: Int
  ): Int =
    if nl != null && nl(i) then
      m
    else
      t.branch(v(i))

  /** The rows of `act` whose branch is k */
  private final class TakeBranch(branch: Int, k: Int, act: Int, dst: Int) extends Step:
    def run(f: Frame, s: Int, n: Int): Unit =
      val b  = f.longs(branch)
      val ac = activeOf(f, act)
      val o  = f.bools(dst)
      var i  = 0
      if ac == null then
        while i < n do
          o(i) = b(i) == k
          i += 1
      else
        while i < n do
          o(i) = b(i) == k && ac(i)
          i += 1
      f.has(dst) = false

  /**
    * A switch whose branches are all constants: each row's value read from the table of branch
    * values (`nullv` marks the NULL branches), without a mask per branch
    */
  private final class SwitchConsts(
      x: Int,
      table: SwitchTable,
      m: Int,
      dst: Int,
      kind: Int,
      longv: Array[Long],
      doublev: Array[Double],
      boolv: Array[Boolean],
      nullv: Array[Boolean],
      bytev: CompiledBytes.Consts
  ) extends Step:
    private val anyNull = nullv.exists(identity)

    def run(f: Frame, s: Int, n: Int): Unit =
      val v  = f.longs(x)
      val nl = nullsOf(f, x)
      val on = f.nulls(dst)
      val nv = nullv
      val t  = table
      val e  = m
      var i  = 0
      kind match
        case L =>
          val o  = f.longs(dst)
          val vs = longv
          while i < n do
            val k = branchAt(t, e, v, nl, i)
            o(i) = vs(k)
            on(i) = nv(k)
            i += 1
        case D =>
          val o  = f.doubles(dst)
          val vs = doublev
          while i < n do
            val k = branchAt(t, e, v, nl, i)
            o(i) = vs(k)
            on(i) = nv(k)
            i += 1
        case Y =>
          val c  = bytev
          val st = f.starts(dst)
          val ln = f.lens(dst)
          while i < n do
            val k = branchAt(t, e, v, nl, i)
            st(i) = c.starts(k)
            ln(i) = c.lens(k)
            on(i) = nv(k)
            i += 1
          f.bases(dst) = c.data
          f.ascii(dst) = c.ascii
        case _ =>
          val o  = f.bools(dst)
          val vs = boolv
          while i < n do
            val k = branchAt(t, e, v, nl, i)
            o(i) = vs(k)
            on(i) = nv(k)
            i += 1
      end match
      f.has(dst) = anyNull

    end run

  end SwitchConsts

  /** A register's chunk into a slot over the whole batch, kept over a stage boundary */
  private final class Spill(reg: Int, slot: Int, kind: Int) extends Step:
    def run(f: Frame, s: Int, n: Int): Unit =
      kind match
        case L =>
          System.arraycopy(f.longs(reg), 0, f.slotLongs(slot), s, n)
        case D =>
          System.arraycopy(f.doubles(reg), 0, f.slotDoubles(slot), s, n)
        case Y =>
          CompiledBytes.spill(f, reg, slot, s, n)
        case _ =>
          System.arraycopy(f.bools(reg), 0, f.slotBools(slot), s, n)
      if f.has(reg) then
        System.arraycopy(f.nulls(reg), 0, f.slotNulls(slot), s, n)
      else
        java.util.Arrays.fill(f.slotNulls(slot), s, s + n, false)

  private final class Reload(slot: Int, reg: Int, kind: Int) extends Step:
    def run(f: Frame, s: Int, n: Int): Unit =
      kind match
        case L =>
          System.arraycopy(f.slotLongs(slot), s, f.longs(reg), 0, n)
        case D =>
          System.arraycopy(f.slotDoubles(slot), s, f.doubles(reg), 0, n)
        case Y =>
          System.arraycopy(f.slotStarts(slot), s, f.starts(reg), 0, n)
          System.arraycopy(f.slotLens(slot), s, f.lens(reg), 0, n)
          f.bases(reg) = f.slotData(slot)
          f.ascii(reg) = f.slotAscii(slot)
        case _ =>
          System.arraycopy(f.slotBools(slot), s, f.bools(reg), 0, n)
      val sn  = f.slotNulls(slot)
      val o   = f.nulls(reg)
      var any = false
      var i   = 0
      while i < n do
        val x = sn(s + i)
        o(i) = x
        any |= x
        i += 1
      f.has(reg) = any

  /** Register `src`'s chunk into `dst`; byte rows as views of the same base */
  private final class CopyReg(src: Int, dst: Int, kind: Int) extends Step:
    def run(f: Frame, s: Int, n: Int): Unit =
      kind match
        case L =>
          System.arraycopy(f.longs(src), 0, f.longs(dst), 0, n)
        case D =>
          System.arraycopy(f.doubles(src), 0, f.doubles(dst), 0, n)
        case Y =>
          System.arraycopy(f.starts(src), 0, f.starts(dst), 0, n)
          System.arraycopy(f.lens(src), 0, f.lens(dst), 0, n)
          f.bases(dst) = f.bases(src)
          f.ascii(dst) = f.ascii(src)
        case _ =>
          System.arraycopy(f.bools(src), 0, f.bools(dst), 0, n)
      val any = f.has(src)
      if any then
        System.arraycopy(f.nulls(src), 0, f.nulls(dst), 0, n)
      f.has(dst) = any

  /** A result register's chunk into output `j` */
  private final class Store(reg: Int, ptype: PType, j: Int) extends Step:
    def run(f: Frame, s: Int, n: Int): Unit =
      val nl = nullsOf(f, reg)
      if f.outPositions != null then
        positions(f, f.bools(reg), nl, s, n)
      else
        values(f, nl, s, n)

    // The TRUE rows, of which none is NULL
    private def positions(f: Frame, r: Array[Boolean], nl: Array[Boolean], s: Int, n: Int): Unit =
      val o = f.outPositions
      var c = f.outCount
      var i = 0
      if nl == null then
        while i < n do
          o(c) = s + i
          c += (
            if r(i) then
              1
            else
              0
          )
          i += 1
      else
        while i < n do
          o(c) = s + i
          c += (
            if r(i) && !nl(i) then
              1
            else
              0
          )
          i += 1
      f.outCount = c

    private def values(f: Frame, nl: Array[Boolean], s: Int, n: Int): Unit =
      ptype match
        case PType.Float64 =>
          System.arraycopy(f.doubles(reg), 0, f.outDoubles(j), s, n)
        case PType.Int64 =>
          System.arraycopy(f.longs(reg), 0, f.outLongs(j), s, n)
        case PType.Int32 =>
          val r = f.longs(reg)
          val o = f.outInts(j)
          var i = 0
          while i < n do
            o(s + i) = r(i).toInt
            i += 1
        case PType.Str | PType.BinaryT =>
          CompiledBytes.store(f, reg, s, n, j)
        case _ =>
          // A NULL row's value is FALSE, as readers that skip the NULLs expect nothing else
          val r = f.bools(reg)
          val o = f.outBools(j)
          var i = 0
          if nl == null then
            System.arraycopy(r, 0, o, s, n)
          else
            while i < n do
              o(s + i) = r(i) && !nl(i)
              i += 1
      if nl != null then
        if f.outNulls(j) == null then
          f.outNulls(j) = new Array[Boolean](f.outLength)
        val o   = f.outNulls(j)
        var any = false
        var i   = 0
        while i < n do
          val x = nl(i)
          o(s + i) = x
          any |= x
          i += 1
        f.outAnyNull(j) |= any

    end values

  end Store

  /**
    * A leaf that a guard needs on some rows only: evaluated before a stage, on the rows of `need`
    */
  private[expr] final case class GuardedLeaf(leaf: Int, need: Int)

  /** Loops run over every chunk, after evaluating the guarded leaves they load */
  private[expr] final class Stage(val leaves: Array[GuardedLeaf], val steps: Array[Step])

  /**
    * The compiled trees: their leaves, their stages, and the registers holding the results. The
    * `temps` are computed first, in order, over every row; the trees read them as [[TempRef]]s
    */
  private[expr] final class Program(
      outputs: IndexedSeq[VExpr],
      temps: IndexedSeq[VExpr],
      leaves: IndexedSeq[VExpr],
      prelude: Array[Int],
      leafOf: java.util.IdentityHashMap[VExpr, Integer],
      stages: Array[Stage],
      kinds: Array[Int],
      slotKinds: Array[Int],
      leafPrefixes: Array[Int]
  ):
    private val leafKinds = leaves.map(e => leafKindOf(e.ptype)).toArray
    private val tree      = outputs.head

    private val frames =
      new ThreadLocal[Frame]:
        override def initialValue(): Frame = Frame(
          kinds,
          leaves.size,
          slotKinds.clone(),
          outputs.size
        )

    // The values of the prelude leaves of the last batch that fell back, for `fallback`
    private val fellBack = new ThreadLocal[Array[Vec]]

    /**
      * The tree's values over `b`, or null when the batch must fall back to the kernels
      * ([[fallback]])
      */
    def eval(b: Batch): Vec =
      val vs = evalAll(b)
      if vs == null then
        null
      else
        vs(0)

    /** The outputs' values over `b`, or null when the batch must fall back to the kernels */
    def evalAll(b: Batch): Array[Vec] = run(b, positions = false)

    /**
      * The positions of the rows of `b` for which the BOOLEAN tree is TRUE, ascending, or null when
      * the batch must fall back to the kernels
      */
    def positions(b: Batch): Array[Int] =
      if run(b, positions = true) == null then
        null
      else
        val f = frames.get()
        val c = f.outCount
        f.outPositions = null
        if c == b.size then
          CompiledExpr.AllRows
        else
          java.util.Arrays.copyOf(f.positionBuffer, c)

    private def run(b: Batch, positions: Boolean): Array[Vec] =
      val n  = b.size
      val f  = frames.get()
      val vs = new Array[Vec](prelude.length)
      try
        var j = 0
        while j < prelude.length do
          val k = prelude(j)
          val v =
            try
              leaves(k).eval(b)
            catch
              case NonFatal(_) =>
                throw Bail
          vs(j) = v
          setLeaf(f, k, v)
          j += 1
        f.prepare(n)
        if positions then
          if f.positionBuffer == null || f.positionBuffer.length < n then
            f.positionBuffer = new Array[Int](n)
          f.outPositions = f.positionBuffer
          f.outCount = 0
        var o = 0
        while o < outputs.length && !positions do
          val j = o
          outputs(j).ptype match
            case PType.Float64 =>
              f.outDoubles(j) = new Array[Double](n)
            case PType.Int64 =>
              f.outLongs(j) = new Array[Long](n)
            case PType.Int32 =>
              f.outInts(j) = new Array[Int](n)
            case PType.Str | PType.BinaryT =>
              f.outData(j) = new Array[Byte](math.max(16, n * 8))
              f.outOffsets(j) = new Array[Int](n + 1)
            case _ =>
              f.outBools(j) = new Array[Boolean](n)
          o += 1
        var st = 0
        while st < stages.length do
          val stage = stages(st)
          stage.leaves.foreach(g => evalGuarded(b, f, g))
          val steps = stage.steps
          var s     = 0
          while s < n do
            val k = math.min(Chunk, n - s)
            var i = 0
            while i < steps.length do
              steps(i).run(f, s, k)
              i += 1
            s += k
          st += 1
        if positions then
          Array.empty[Vec]
        else
          Array.tabulate(outputs.length)(result(f, _))
      catch
        case Bail | _: ArithmeticException =>
          fellBack.set(vs)
          null
      finally
        f.clear()
      end try

    end run

    private def result(f: Frame, j: Int): Vec =
      val nulls =
        if f.outAnyNull(j) then
          f.outNulls(j)
        else
          null
      val t = outputs(j).ptype
      t match
        case PType.Float64 =>
          DoubleVec(f.outDoubles(j), nulls)
        case PType.Int64 =>
          LongVec(PType.Int64, f.outLongs(j), nulls)
        case PType.Int32 =>
          IntVec(PType.Int32, f.outInts(j), nulls)
        case PType.Str | PType.BinaryT =>
          CompiledBytes.result(f, t, nulls, j)
        case _ =>
          BoolVec(f.outBools(j), nulls)

    private def setLeaf(f: Frame, k: Int, v: Vec): Unit =
      f.leafAllNull(k) = false
      leafKinds(k) match
        case L =>
          v match
            case i: IntVec =>
              f.leafInts(k) = i.values
            case _ =>
              f.leafLongs(k) = Kernels.asLongs(v)
          f.leafNulls(k) = v.nulls
        case D =>
          f.leafDoubles(k) = Kernels.asDoubles(v)
          f.leafNulls(k) = v.nulls
        case Y =>
          CompiledBytes.setLeaf(f, k, v, leaves(k).ptype == PType.BinaryT, leafPrefixes(k))
        case _ =>
          val x = Kernels.asBool(v)
          f.leafBools(k) = x.values
          f.leafNulls(k) = x.nulls

    /**
      * A guarded leaf over the rows that need it: over the whole batch when most rows do (another
      * evaluation on the needed rows only after a failure, as [[Guarded]] does), else over those
      * rows only. Not at all when none does
      */
    private def evalGuarded(b: Batch, f: Frame, g: GuardedLeaf): Unit =
      val n      = b.size
      val needed = f.slotBools(g.need)
      var count  = 0
      var i      = 0
      while i < n do
        if needed(i) then
          count += 1
        i += 1
      if count == 0 then
        f.leafAllNull(g.leaf) = true
      else
        val e = leaves(g.leaf)
        val v =
          try
            if count * 2 >= n then
              Guarded(b, e.ptype, needed)(x => e.eval(x))
            else
              Guarded.selected(b, e.ptype, needed, x => e.eval(x))
          catch
            case NonFatal(_) =>
              throw Bail
        setLeaf(f, g.leaf, v)

    /**
      * The tree evaluated by its kernels over `b`, with the leaf values the program computed before
      * falling back on this thread
      */
    def fallback(b: Batch): Vec =
      val vs = fellBack.get()
      fellBack.remove()
      // Only where the kernels evaluate over the whole batch: a part under a guard may run again
      // over some rows only, which a computed vector doesn't follow
      def sub(e: VExpr, inGuard: Boolean): VExpr =
        if isOp(e) then
          val g = kernelGuarded(e)
          VExprs.mapChildren(e, c => sub(c, inGuard || g.containsKey(c)))
        else if inGuard then
          e
        else
          val k =
            val j = leafOf.get(e)
            if j != null then
              j.intValue
            else
              prelude.indexWhere(p => VExpr.equal(leaves(p), e))
          if k >= 0 && vs(k) != null then
            Materialized(vs(k))
          else
            e
      sub(tree, false).eval(b)

    /**
      * The outputs evaluated by their kernels over `b`: each temporary over every row, in order,
      * and then the outputs over their values
      */
    def fallbackAll(b: Batch): Array[Vec] =
      if temps.isEmpty && outputs.length == 1 && fellBack.get() != null then
        Array(fallback(b))
      else
        fellBack.remove()
        // Temporaries as columns after the batch's, which a guarded part's rows gather as they do
        // its leaves (a whole vector in their place would misalign them)
        val base                 = b.numColumns
        val values               = new Array[Vec](temps.length)
        def sub(e: VExpr): VExpr =
          e match
            case TempRef(k, t) =>
              ColRef(base + k, t, s"temp${k}")
            case _ if !hasTemp(e) =>
              e
            case _ =>
              VExprs.mapChildren(e, sub)
        // `++` keeps a deferred input's columns deferred
        def over(k: Int): Batch =
          if k == 0 then
            b
          else
            b ++ Batch(values.take(k), b.size)
        temps.indices.foreach(k => values(k) = sub(temps(k)).eval(over(k)))
        val all = over(temps.length)
        outputs.map(o => sub(o).eval(all)).toArray

  end Program

  private def hasTemp(e: VExpr): Boolean = e.isInstanceOf[TempRef] || e.children.exists(hasTemp)

  /**
    * A value of a program computed before its outputs (a temporary), read by position: it holds a
    * shared subexpression that only the program reads, so it stays in a register
    */
  private[engine] final case class TempRef(k: Int, ptype: PType) extends VExpr:
    def eval(b: Batch): Vec          = throw IllegalStateException(s"Unresolved temporary ${k}")
    def display: String              = s"temp${k}"
    def id: ExprId                   = ExprId.of("temp", ptype, k)
    override def isConstant: Boolean = false

  /**
    * The children of operator `e` that its kernel evaluates under a guard ([[Guarded]]), by
    * identity: a child also read unguarded counts as guarded
    */
  private def kernelGuarded(e: VExpr): java.util.IdentityHashMap[VExpr, Unit] =
    val g = java.util.IdentityHashMap[VExpr, Unit]()
    e match
      case AndExpr(_, r) =>
        g.put(r, ())
      case OrExpr(_, r) =>
        g.put(r, ())
      case c: CaseWhen =>
        c.whens.drop(1).foreach(w => g.put(w._1, ()))
        c.whens.foreach(w => g.put(w._2, ()))
        c.elseExpr.foreach(g.put(_, ()))
      case Coalesce(args, _) =>
        args.filterNot(isNullConst).drop(1).foreach(g.put(_, ()))
      case _ =>
    g

  /** The program computing `tree`, whose root is an operator */
  private[expr] def compile(tree: VExpr): Program = Compiler(IndexedSeq(tree)).program()

  /**
    * The program computing `outputs`, over `temps` computed first in order: a tree reads temporary
    * k as `TempRef(k)`, in the place of an operator's operand only (never inside a leaf)
    */
  private[expr] def compileAll(outputs: IndexedSeq[VExpr], temps: IndexedSeq[VExpr]): Program =
    if temps.isEmpty then
      Compiler(outputs).program()
    else
      // A first pass counts the reads of each temporary, so the last one can free its register
      val dry = Compiler(outputs, temps)
      dry.program()
      Compiler(outputs, temps, dry.tempReads).program()

  private final class Compiler(
      outputs: IndexedSeq[VExpr],
      temps: IndexedSeq[VExpr] = IndexedSeq.empty,
      reads: Array[Int] = null
  ):
    private val tree  = outputs.head
    private val kinds = mutable.ArrayBuffer.empty[Int]
    private val free  = Array.fill(4)(mutable.Stack.empty[Int])
    // Registers holding a value still to be read, in allocation order
    private val live      = mutable.LinkedHashSet.empty[Int]
    private val leaves    = mutable.ArrayBuffer.empty[VExpr]
    private val prelude   = mutable.ArrayBuffer.empty[Int]
    private val leafOf    = java.util.IdentityHashMap[VExpr, Integer]()
    private val slotKinds = mutable.ArrayBuffer.empty[Int]
    private val stages    = mutable.ArrayBuffer.empty[Stage]
    private var steps     = mutable.ArrayBuffer.empty[Step]
    private var guarded   = mutable.ArrayBuffer.empty[GuardedLeaf]
    // Leaves evaluated over every row: those that never fail, or that some unguarded part reads
    private val unguarded = mutable.ArrayBuffer.empty[VExpr]
    private val needs     = java.util.IdentityHashMap[VExpr, java.lang.Boolean]()
    // The register of each temporary, and its reads so far
    private val tempRegs                = Array.fill(temps.size)(-1)
    private[CompiledExpr] val tempReads = new Array[Int](temps.size)

    private def alloc(k: Int): Int =
      val r =
        if free(k).nonEmpty then
          free(k).pop()
        else
          kinds += k
          kinds.size - 1
      live += r
      r

    private def release(v: Operand): Unit =
      if !v.isConst then
        release(v.reg)

    private def release(r: Int): Unit =
      live -= r
      free(kinds(r)).push(r)

    private def reg(r: Int): Operand = Operand(r, 0, 0)

    private def isUnguarded(e: VExpr): Boolean =
      Selection.isSafe(e) || unguarded.exists(VExpr.equal(_, e))

    // Leaves read by a part that every row evaluates
    private def walk(e: VExpr, inGuard: Boolean): Unit =
      if e.isInstanceOf[TempRef] then
        ()
      else if !isOp(e) then
        if !inGuard && !unguarded.exists(VExpr.equal(_, e)) then
          unguarded += e
      else
        e match
          case AndExpr(l, r) =>
            walk(l, inGuard)
            walk(r, true)
          case OrExpr(l, r) =>
            walk(l, inGuard)
            walk(r, true)
          case c: CaseWhen =>
            switchOf(c) match
              case Some(sw) =>
                walk(sw.operand, inGuard)
              case _ =>
                c.whens.zipWithIndex.foreach((w, k) => walk(w._1, inGuard || k > 0))
            c.whens.foreach(w => walk(w._2, true))
            c.elseExpr.foreach(walk(_, true))
          case Coalesce(args, _) =>
            args.filterNot(isNullConst).zipWithIndex.foreach((a, k) => walk(a, inGuard || k > 0))
          case _ =>
            e.children.foreach(walk(_, inGuard))

    /**
      * Whether evaluating `e` under a guard needs the active rows: it has a check that can fail, or
      * a leaf that can fail and that no unguarded part reads
      */
    private def needsActive(e: VExpr): Boolean =
      val c = needs.get(e)
      if c != null then
        c.booleanValue
      else
        val v =
          if e.isInstanceOf[TempRef] then
            false
          else if !isOp(e) then
            !isUnguarded(e)
          else
            val self =
              e match
                case c: CastExpr if CompiledBytes.isByteCast(c) =>
                  c.ptype != c.child.ptype
                case r: RowFn =>
                  CompiledBytes.fnOf(r).exists(_.onActiveRows)
                case Arith(op, _, _, t) =>
                  t != PType.Float64 || op == ArithOp.IntDiv
                case Negate(c) =>
                  c.ptype != PType.Float64
                case CastExpr(c, t, _, _, _) =>
                  c.ptype == PType.Float64 && t != PType.Float64 ||
                  (t == PType.Int32 && c.ptype == PType.Int64)
                case _ =>
                  false
            self || e.children.exists(needsActive)
        needs.put(e, v)
        v

    // The active rows for a guarded part `e`: `rows` if it needs them, else -1 (computed densely)
    private def activeFor(e: VExpr, rows: Int): Int =
      if needsActive(e) then
        rows
      else
        -1

    def program(): Program =
      temps.foreach(walk(_, false))
      outputs.foreach(walk(_, false))
      temps
        .indices
        .foreach { t =>
          val k = kindOf(temps(t).ptype)
          tempRegs(t) = inRegister(gen(temps(t), k, -1), k).reg
          if reads != null && reads(t) == 0 && k != Y then
            release(tempRegs(t))
        }
      outputs
        .indices
        .foreach { j =>
          val o    = outputs(j)
          val k    = kindOf(o.ptype)
          val root = inRegister(gen(o, k, -1), k)
          steps += Store(root.reg, o.ptype, j)
          release(root)
        }
      stages += Stage(guarded.toArray, steps.toArray)
      Program(
        outputs,
        temps,
        leaves.toIndexedSeq,
        prelude.toArray,
        leafOf,
        stages.toArray,
        kinds.toArray,
        slotKinds.toArray,
        leaves.map(prefixOf).toArray
      )

    end program

    /**
      * The code points of `leaf` that the program reads when every read is a text substring of
      * constant bounds from the start (TPC-H q22's `substring(c_phone, 1, 2)`), else -1: a leaf
      * held as Strings is then encoded up to there only
      */
    private def prefixOf(leaf: VExpr): Int =
      if leaf.ptype != PType.Str then
        -1
      else
        var need                  = 0L
        var found                 = false
        def visit(e: VExpr): Unit = e
          .children
          .foreach { c =>
            if isOp(c) then
              visit(c)
            else if VExpr.equal(c, leaf) then
              found = true
              val read =
                e match
                  case r: RowFn if r.args.headOption.exists(_ eq c) =>
                    CompiledBytes.fnOf(r) match
                      case Some(CompiledBytes.Fn.Substring(st, len, false))
                          if st >= 1 && len >= 0 =>
                        st - 1 + len
                      case _ =>
                        -1L
                  case _ =>
                    -1L
              if read < 0 || need < 0 then
                need = -1
              else
                need = math.max(need, read)
          }
        // Every output and temporary reads its leaves
        (
          outputs ++ temps
        ).foreach { root =>
          if isOp(root) then
            visit(root)
          else if VExpr.equal(root, leaf) then
            found = true
            need = -1
        }
        if !found || need < 0 || need > Int.MaxValue / 2 then
          -1
        else
          need.toInt

    private def constOf(e: VExpr): Option[Number] =
      e match
        case Const(v: Number, t) if kindOf(t) > B && !v.isInstanceOf[java.math.BigDecimal] =>
          Some(v)
        case _ =>
          None

    private def inRegister(v: Operand, k: Int): Operand =
      if !v.isConst then
        v
      else
        val r = alloc(k)
        if k == D then
          steps += FillDouble(v.d, r)
        else
          steps += FillLong(v.l, r)
        reg(r)

    // The value of e in a register of kind k (or a constant), on the active rows `act`
    private def gen(e: VExpr, k: Int, act: Int): Operand =
      val natural = kindOf(e.ptype)
      if isNullConst(e) then
        val r = alloc(k)
        steps += FillNull(r, k)
        reg(r)
      else if k == D && natural == L then
        // An INTEGER or BIGINT value as a double operand
        val v = gen(e, L, act)
        if v.isConst then
          Operand(-1, 0, v.l.toDouble)
        else
          val d = alloc(D)
          steps += ToDouble(v.reg, d)
          release(v)
          reg(d)
      else
        e match
          case Const(b: Boolean, PType.Bool) =>
            val r = alloc(B)
            steps += FillBool(b, r)
            reg(r)
          case c: Const if k == Y =>
            val r = alloc(Y)
            steps += ByteSteps.Fill(CompiledBytes.constBytes(c).get, r)
            reg(r)
          case _ =>
            constOf(e) match
              case Some(c) =>
                Operand(-1, c.longValue, c.doubleValue)
              case None if e.isInstanceOf[TempRef] =>
                readTemp(e.asInstanceOf[TempRef].k)
              case None if !isOp(e) =>
                load(e, act)
              case None =>
                genOp(e, k, act)
      end if

    end gen

    /**
      * Temporary t copied into a new register, which its reader may overwrite in place. After its
      * last read, its register is freed; a byte register never is, as copies view its arena
      */
    private def readTemp(t: Int): Operand =
      val src  = tempRegs(t)
      val kind = kinds(src)
      val r    = alloc(kind)
      steps += CopyReg(src, r, kind)
      tempReads(t) += 1
      if reads != null && tempReads(t) == reads(t) && kind != Y then
        release(src)
      reg(r)

    private def load(e: VExpr, act: Int): Operand =
      val k =
        if act < 0 || isUnguarded(e) then
          preludeLeaf(e)
        else
          guardedLeaf(e, act)
      val kind = leafKindOf(e.ptype)
      val r    = alloc(kind)
      if kind == Y then
        steps += ByteSteps.Load(k, r)
      else
        steps += Load(k, r, kind)
      reg(r)

    private def preludeLeaf(e: VExpr): Int =
      val j = prelude.indexWhere(k => VExpr.equal(leaves(k), e))
      val p =
        if j >= 0 then
          j
        else
          leaves += e
          prelude += leaves.size - 1
          prelude.size - 1
      leafOf.put(e, p)
      prelude(p)

    /**
      * A leaf evaluated on the rows of `act` only: the live registers spill over the whole batch,
      * the leaf is evaluated, and a new stage reloads them
      */
    private def guardedLeaf(e: VExpr, act: Int): Int =
      leaves += e
      val leaf    = leaves.size - 1
      val spilled = live
        .toSeq
        .map { r =>
          slotKinds += kinds(r)
          val slot = slotKinds.size - 1
          steps += Spill(r, slot, kinds(r))
          (r, slot)
        }
      val need = spilled.find(_._1 == act).get._2
      stages += Stage(guarded.toArray, steps.toArray)
      steps = mutable.ArrayBuffer.empty[Step]
      guarded = mutable.ArrayBuffer(GuardedLeaf(leaf, need))
      spilled.foreach((r, slot) => steps += Reload(slot, r, kinds(r)))
      leaf

    private def genOp(e: VExpr, k: Int, act: Int): Operand =
      e match
        case c: CastExpr if CompiledBytes.isByteCast(c) =>
          byteCast(c, act)
        case Compare(op, l, r) if kindOf(l.ptype) == Y =>
          equal(l, r, negate = op == CmpOp.Ne, act)
        case c: InList =>
          val a = gen(c.child, Y, act)
          release(a)
          val d        = alloc(B)
          val values   = c.values.toSeq.map(v => CompiledBytes.constBytes(Const(v, PType.Str)).get)
          val noValues = c.values.isEmpty && !c.hasNullValue
          steps +=
            ByteSteps.In(
              a.reg,
              CompiledBytes.ByteTable(values.toArray, values.indices.toArray),
              c.hasNullValue,
              noValues,
              c.negate,
              d
            )
          reg(d)
        case l: LikeExpr =>
          val a = gen(l.child, Y, act)
          release(a)
          val d = alloc(B)
          steps +=
            ByteSteps.Like(
              a.reg,
              LikeBytes.compile(l.pattern, l.caseInsensitive, l.escape),
              l.negate,
              d
            )
          reg(d)
        case r: RowFn if DateParts.of(r) >= 0 =>
          val v = gen(r.args.head, L, act)
          release(v)
          val d = alloc(L)
          steps += DateParts.PartStep(v.reg, d, DateParts.of(r), r.args.head.ptype == PType.Date)
          reg(d)
        case r: RowFn =>
          byteFn(r, CompiledBytes.fnOf(r).get, k, act)
        case Arith(op, l, r, t) =>
          val a = gen(l, k, act)
          val b =
            if a.isConst then
              inRegister(gen(r, k, act), k)
            else
              gen(r, k, act)
          release(a)
          release(b)
          val d = alloc(k)
          if k == D then
            steps += DoubleArith(opCode(op), a, b, d, act)
          else
            steps += LongArith(opCode(op), a, b, d, int32 = t == PType.Int32, act)
          reg(d)
        case Negate(c) =>
          val v = inRegister(gen(c, k, act), k)
          if k == D then
            steps += NegateDouble(v.reg)
          else
            steps += NegateLong(v.reg, int32 = c.ptype == PType.Int32, act)
          v
        case c: CastExpr =>
          val from = c.child.ptype
          if from == PType.Float64 && k == L then
            val v = inRegister(gen(c.child, D, act), D)
            release(v)
            val r = alloc(L)
            steps += ToLong(v.reg, r, int32 = c.ptype == PType.Int32, act)
            reg(r)
          else
            // DOUBLE to DOUBLE, or between INTEGER and BIGINT
            val v = gen(c.child, k, act)
            if c.ptype == PType.Int32 && from == PType.Int64 then
              val r = inRegister(v, L)
              steps += CheckInt(r.reg, act)
              r
            else
              v
        case Compare(op, l, r) =>
          val ok = kindOf(l.ptype)
          val a  = gen(l, ok, act)
          val b  =
            if a.isConst then
              inRegister(gen(r, ok, act), ok)
            else
              gen(r, ok, act)
          release(a)
          release(b)
          val d = alloc(B)
          if ok == D then
            steps += CompareDouble(op, a, b, d)
          else
            steps += CompareLong(op, a, b, d)
          reg(d)
        case AndExpr(l, r) =>
          logical(l, r, or = false, act)
        case OrExpr(l, r) =>
          logical(l, r, or = true, act)
        case NotExpr(c) =>
          val v = gen(c, B, act)
          steps += Not(v.reg)
          v
        case IsNullExpr(c, negate, _) =>
          val v = gen(c, kindOf(c.ptype), act)
          release(v)
          val d = alloc(B)
          if v.isConst then
            steps += FillBool(negate, d)
          else
            steps += IsNull(v.reg, d, negate)
          reg(d)
        case Coalesce(args, t) =>
          coalesce(args.filterNot(isNullConst), k, act)
        case c: CaseWhen =>
          switchOf(c) match
            case Some(sw) =>
              switchCase(c, sw, k, act)
            case _ =>
              caseWhen(c, k, act)
        case other =>
          throw IllegalStateException(s"Not a compiled operator: ${other}")

    private def byteCast(c: CastExpr, act: Int): Operand =
      val from = c.child.ptype
      if c.ptype == from then
        gen(c.child, Y, act)
      else if c.ptype == PType.Str then
        val v = inRegister(gen(c.child, L, act), L)
        release(v)
        val d = alloc(Y)
        steps += ByteSteps.IntToStr(v.reg, d, act)
        reg(d)
      else
        val v = gen(c.child, Y, act)
        release(v)
        val d = alloc(L)
        steps += ByteSteps.StrToInt(v.reg, d, int32 = c.ptype == PType.Int32, act)
        reg(d)

    private def equal(l: VExpr, r: VExpr, negate: Boolean, act: Int): Operand =
      def const(e: VExpr): Option[Array[Byte]] =
        e match
          case c: Const =>
            CompiledBytes.constBytes(c)
          case _ =>
            None
      val (a, b, c) =
        (const(l), const(r)) match
          case (None, Some(c)) =>
            (gen(l, Y, act), -1, c)
          case (Some(c), None) =>
            (gen(r, Y, act), -1, c)
          case _ =>
            val a = gen(l, Y, act)
            (a, gen(r, Y, act).reg, null)
      release(a)
      if b >= 0 then
        release(b)
      val d = alloc(B)
      steps += ByteSteps.Equal(a.reg, b, c, d, negate)
      reg(d)

    private def byteFn(r: RowFn, fn: CompiledBytes.Fn, k: Int, act: Int): Operand =
      fn match
        case CompiledBytes.Fn.Substring(start, len, binary) =>
          val v = gen(r.args.head, Y, act)
          if binary then
            steps += ByteSteps.SubstrBinary(v.reg, start, len)
          else
            steps += ByteSteps.SubstrText(v.reg, start, len)
          v
        case CompiledBytes.Fn.Utf8 =>
          gen(r.args.head, Y, act)
        case CompiledBytes.Fn.Concat(skipNulls) =>
          concat(r, skipNulls, act)
        case CompiledBytes.Fn.Digest(alg, hex) =>
          val v = gen(r.args.head, Y, act)
          // Allocated before the source is released: the digest reads it while writing
          val d = alloc(Y)
          steps += ByteSteps.Digest(v.reg, d, alg, hex, act)
          release(v)
          reg(d)
        case CompiledBytes.Fn.BigEndian64 =>
          val v = gen(r.args.head, Y, act)
          release(v)
          val d = alloc(L)
          steps += ByteSteps.BigEndian64(v.reg, d, act)
          reg(d)
        case CompiledBytes.Fn.Xor =>
          val a = gen(r.args(0), L, act)
          val b =
            if a.isConst then
              inRegister(gen(r.args(1), L, act), L)
            else
              gen(r.args(1), L, act)
          release(a)
          release(b)
          val d = alloc(L)
          steps += LongArith(Xor, a, b, d, int32 = false, act)
          reg(d)
        case CompiledBytes.Fn.Length(binary) =>
          val v = gen(r.args.head, Y, act)
          release(v)
          val d = alloc(L)
          steps += ByteSteps.Length(v.reg, d, binary)
          reg(d)
        case CompiledBytes.Fn.CaseMap(upper) =>
          val v = gen(r.args.head, Y, act)
          // Allocated before the source is released: the mapping reads it while writing
          val d = alloc(Y)
          steps += ByteSteps.CaseMap(v.reg, d, upper, act)
          release(v)
          reg(d)
        case CompiledBytes.Fn.Trim(left, right) =>
          val v = gen(r.args.head, Y, act)
          steps += ByteSteps.Trim(v.reg, left, right)
          v
        case CompiledBytes.Fn.StartsWith =>
          val a      = gen(r.args(0), Y, act)
          val (b, c) =
            r.args(1) match
              case x: Const if x.value != null =>
                (-1, CompiledBytes.constBytes(x).get)
              case x =>
                (gen(x, Y, act).reg, null)
          release(a)
          if b >= 0 then
            release(b)
          val d = alloc(B)
          steps += ByteSteps.StartsWith(a.reg, b, c, d)
          reg(d)
        case CompiledBytes.Fn.Replace(from, to) =>
          val v = gen(r.args.head, Y, act)
          val d = alloc(Y)
          steps += ByteSteps.Replace(v.reg, from, to, d, act)
          release(v)
          reg(d)

    // A concatenation, with the arguments of nested concatenations of the same kind as its parts
    private def concat(r: RowFn, skipNulls: Boolean, act: Int): Operand =
      def parts(e: VExpr): Seq[VExpr] =
        e match
          case x: RowFn
              if isOp(x) && CompiledBytes.fnOf(x).contains(CompiledBytes.Fn.Concat(skipNulls)) =>
            x.args.flatMap(parts)
          case other =>
            Seq(other)
      val ps = parts(r).filterNot(p => skipNulls && isNullConst(p))
      if ps.exists(isNullConst) then
        val d = alloc(Y)
        steps += FillNull(d, Y)
        reg(d)
      else
        val consts = ps.map {
          case c: Const =>
            CompiledBytes.constBytes(c).get
          case _ =>
            null
        }
        val regs = ps
          .zip(consts)
          .map((p, c) =>
            if c == null then
              gen(p, Y, act).reg
            else
              -1
          )
        // Allocated before the parts are released: the concatenation reads them while writing
        val d = alloc(Y)
        steps += ByteSteps.Concat(regs.toArray, consts.toArray, d, skipNulls, act)
        regs.filter(_ >= 0).foreach(release)
        reg(d)

    end concat

    private def logical(l: VExpr, r: VExpr, or: Boolean, act: Int): Operand =
      val a     = gen(l, B, act)
      val right =
        if needsActive(r) then
          val rows = alloc(B)
          steps += RightRows(a.reg, act, rows, or)
          rows
        else
          -1
      val b = gen(r, B, right)
      if right >= 0 then
        release(right)
      steps += Logical(a.reg, b.reg, or)
      release(b)
      a

    private def coalesce(args: Seq[VExpr], k: Int, act: Int): Operand =
      args.head match
        case c: Const =>
          // Never NULL: the later arguments are never read
          return gen(c, k, act)
        case _ =>
      val acc = inRegister(gen(args.head, k, act), k)
      args
        .tail
        .foreach { arg =>
          val pending = alloc(B)
          steps += NullRows(acc.reg, act, pending)
          val v = inRegister(gen(arg, k, activeFor(arg, pending)), k)
          steps += FillPending(acc.reg, v.reg, pending, k)
          release(v)
          release(pending)
        }
      acc

    // The rows of `act` (all with -1) as a register of their own
    private def rowsOf(act: Int): Int =
      val r = alloc(B)
      if act >= 0 then
        steps += CopyBool(act, r)
      else
        steps += FillBool(true, r)
      r

    private def caseWhen(c: CaseWhen, k: Int, act: Int): Operand =
      val acc = alloc(k)
      steps += FillNull(acc, k)
      // The rows no WHEN took yet
      val pending = rowsOf(act)
      c.whens
        .zipWithIndex
        .foreach { case ((cond, value), j) =>
          val ca =
            if j == 0 then
              act
            else
              activeFor(cond, pending)
          val cv    = gen(cond, B, ca)
          val taken = alloc(B)
          steps += Take(cv.reg, pending, taken)
          release(cv)
          branch(value, acc, taken, k)
          release(taken)
        }
      c.elseExpr.foreach(branch(_, acc, pending, k))
      release(pending)
      reg(acc)

    // A branch's value into acc on the rows of `rows`
    private def branch(value: VExpr, acc: Int, rows: Int, k: Int): Unit =
      if !isNullConst(value) then
        val v = inRegister(gen(value, k, activeFor(value, rows)), k)
        steps += Blend(acc, v.reg, rows, k)
        release(v)

    private def switchCase(c: CaseWhen, sw: Switch, k: Int, act: Int): Operand =
      val m = c.whens.size
      // Over a string, each row's branch first, which a table of branch indexes then reads
      val (x, table) =
        if kindOf(sw.operand.ptype) == Y then
          val v      = gen(sw.operand, Y, act)
          val branch = alloc(L)
          val bytes  = sw.consts.map(v => CompiledBytes.constBytes(Const(v, PType.Str)).get)
          steps += ByteSteps.SwitchBranch(v.reg, CompiledBytes.ByteSwitch(bytes, m), branch, m)
          release(v)
          (reg(branch), SwitchTable.of(0 until m, m))
        else
          (inRegister(gen(sw.operand, L, act), L), SwitchTable.of(sw.consts, m))
      val values = c.whens.map(_._2) ++ Seq(c.elseExpr.getOrElse(Const(null, c.ptype)))
      val consts = values.forall {
        case Const(_: Boolean, PType.Bool) =>
          true
        case v =>
          isNullConst(v) || constOf(v).isDefined || k == Y && CompiledBytes.constBytes(v).isDefined
      }
      if consts then
        // Every branch a constant: one table read per row
        val nullv   = values.map(isNullConst).toArray
        val longv   = values.map(v => constOf(v).map(_.longValue).getOrElse(0L)).toArray
        val doublev = values.map(v => constOf(v).map(_.doubleValue).getOrElse(0.0)).toArray
        val boolv   =
          values
            .map {
              case Const(b: Boolean, _) =>
                b
              case _ =>
                false
            }
            .toArray
        val bytev =
          if k == Y then
            CompiledBytes.Consts.of(values.map(CompiledBytes.constBytes))
          else
            null
        release(x)
        val d = alloc(k)
        steps += SwitchConsts(x.reg, table, m, d, k, longv, doublev, boolv, nullv, bytev)
        reg(d)
      else
        val branchReg = alloc(L)
        steps += SwitchBranch(x.reg, table, branchReg, m)
        release(x)
        val acc = alloc(k)
        steps += FillNull(acc, k)
        values
          .zipWithIndex
          .foreach { (value, j) =>
            if !isNullConst(value) then
              val rows = alloc(B)
              steps += TakeBranch(branchReg, j, act, rows)
              branch(value, acc, rows, k)
              release(rows)
          }
        release(branchReg)
        reg(acc)
      end if

    end switchCase

  end Compiler

end CompiledExpr
