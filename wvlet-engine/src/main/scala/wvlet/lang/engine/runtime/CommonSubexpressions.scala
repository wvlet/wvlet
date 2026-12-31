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
package wvlet.lang.engine.runtime

import wvlet.lang.engine.udf.UserFunctionExpr
import wvlet.lang.engine.exec.AggCall
import wvlet.lang.engine.exec.Operator
import wvlet.lang.engine.exec.ProjectOp
import wvlet.lang.engine.expr.*
import wvlet.lang.engine.plan.VExprs
import wvlet.lang.engine.vector.*

import scala.collection.mutable
import scala.util.control.NonFatal

/**
  * Common subexpression elimination over the expressions of one operator (`common_subexpressions`):
  * a non-trivial subexpression that occurs more than once across them is computed once, in a
  * [[ProjectOp]] below the operator that appends it to the input columns, and the expressions read
  * it by position. TPC-H q1's `l_extendedprice * (1 - l_discount)` is computed once and read by
  * both `sum(...)` and `sum(... * (1 + l_tax))`.
  *
  *   - The largest repeated subexpression is shared first; its own repeated parts are shared again,
  *     in an earlier projection.
  *   - A subexpression is shared only when at least one occurrence is evaluated for every row (not
  *     only in a later CASE branch or COALESCE argument, or, when it can fail, in the right side of
  *     an AND / OR), so that sharing never evaluates what the expressions would have skipped.
  *   - Volatile functions (`random()`) are never shared. Expressions are matched with `==`, not by
  *     [[VExpr.display]]: a closure equals itself only.
  */
object CommonSubexpressions:
  /** The most subexpressions shared over one operator */
  private val MaxShared = 32

  /** The most with `cse_function_ids`: the copies of inlined `def`s repeat many parts */
  private val MaxSharedByFunctionId = 256

  /** A shared subexpression while they are chosen: resolved to a column position at the end */
  private[engine] case class SharedRef(k: Int, ptype: PType) extends VExpr:
    def eval(b: Batch): Vec = throw IllegalStateException(s"Unresolved shared expression ${k}")
    def display: String     = s"shared${k}"
    def id: ExprId          = ExprId.of("shared", ptype, k)
    override def isConstant: Boolean = false

  /**
    * The input with the shared subexpressions of `exprs` appended as columns, and the expressions
    * over it, each computed expression passed through `finish` (the expressions themselves through
    * `finishRoot`). The input and `exprs` (finished) as they are when nothing repeats. With
    * `condition`, `exprs` are filter conditions, whose top-level ANDs and ORs [[Selection]]
    * evaluates part by part
    */
  def share(
      input: Operator,
      exprs: IndexedSeq[VExpr],
      hashedKeys: Boolean = false,
      byFunctionId: Boolean = false,
      finish: VExpr => VExpr = identity,
      finishRoot: Option[VExpr => VExpr] = None,
      programs: Boolean = false,
      rootsInPrograms: Boolean = false,
      condition: Boolean = false
  ): (Operator, IndexedSeq[VExpr]) =
    val rootFinish = finishRoot.getOrElse(finish)
    var roots      =
      if byFunctionId then
        sameFunctions(exprs)
      else
        exprs
    val defs  = mutable.ArrayBuffer.empty[VExpr]
    var more  = true
    val limit =
      if byFunctionId then
        MaxSharedByFunctionId
      else
        MaxShared
    while more && defs.size < limit do
      // The definitions are evaluated for every row, as the projection computes them
      mostShared(roots, defs.toSeq, hashedKeys || byFunctionId, condition) match
        case Some(e) =>
          val ref = SharedRef(defs.size, e.ptype)
          roots = roots.map(replace(_, e, ref))
          defs.mapInPlace(replace(_, e, ref))
          defs += e
        case None =>
          more = false
    if defs.isEmpty then
      (input, exprs.map(rootFinish))
    else if programs then
      LayerPrograms(input, roots, defs.toIndexedSeq, finish, rootFinish, rootsInPrograms).build()
    else
      project(input, roots, defs.toIndexedSeq, finish, rootFinish)

  end share

  /**
    * The shared subexpressions computed by compiled programs (`compiled_exprs`, [[CompiledLayer]]),
    * so that one that only operators of the same program read stays in a register (a temporary)
    * instead of becoming a column. One that a leaf of a program reads (an expression the program
    * doesn't compute, given its operands as columns), that isn't an operator of a program itself,
    * that more than one program reads, or that a root outside the programs reads, is a column,
    * appended by a projection as [[project]] appends them. With `rootsInPrograms` (a projection's
    * expressions), the roots that are operators compute in one more program, over the temporaries
    * it alone reads, read by the projection as [[CompiledOutput]]s
    */
  private final class LayerPrograms(
      input: Operator,
      roots: IndexedSeq[VExpr],
      defs: IndexedSeq[VExpr],
      finish: VExpr => VExpr,
      rootFinish: VExpr => VExpr,
      rootsInPrograms: Boolean
  ):
    private val n = defs.size
    // Whether a definition is an operator tree a program computes
    private val prog = defs.map(d => CompiledExpr.inRegisters(d.ptype) && CompiledExpr.isOp(d))

    // The definitions a tree reads as an operator's operand, and those it reads otherwise
    private def reads(t: VExpr): (Seq[Int], Seq[Int]) =
      val op   = mutable.ArrayBuffer.empty[Int]
      val leaf = mutable.ArrayBuffer.empty[Int]
      // Below a leaf, operators are the leaf's kernels: their reads are leaf reads too
      def visit(e: VExpr, operand: Boolean): Unit =
        e match
          case SharedRef(k, _) =>
            if operand && prog(k) then
              op += k
            else
              leaf += k
          case _ =>
            val inOp = operand && CompiledExpr.isOp(e)
            e.children.foreach(visit(_, inOp))
      // A tree that is a definition itself, or a leaf, reads its definitions as columns
      visit(t, CompiledExpr.isOp(t))
      (op.distinct.toSeq, leaf.distinct.toSeq)

    private val defReads = defs.map(reads)
    // Roots computed by the last program
    private val inProgram = roots.map(r =>
      rootsInPrograms && CompiledExpr.inRegisters(r.ptype) && CompiledExpr.isOp(r)
    )

    private val rootReads = roots.map(reads)

    // The definitions that are columns
    private val columns = mutable.BitSet()

    // The program computing each definition that isn't a column: the level of the columns whose
    // program reads it, or -1 for the roots' program
    private val owner = Array.fill(n)(-2)

    private def ownership(): Unit =
      java.util.Arrays.fill(owner, -2)
      var shared                    = mutable.BitSet()
      def own(k: Int, p: Int): Unit = defReads(k)
        ._1
        .foreach { j =>
          if !columns(j) then
            if owner(j) == -2 then
              owner(j) = p
              own(j, p)
            else if owner(j) != p then
              shared += j
        }
      columns.foreach(k => own(k, level(k)))
      roots
        .indices
        .foreach { i =>
          if inProgram(i) then
            rootReads(i)
              ._1
              .foreach { j =>
                if !columns(j) then
                  if owner(j) == -2 then
                    owner(j) = -1
                    own(j, -1)
                  else if owner(j) != -1 then
                    shared += j
              }
        }
      if shared.nonEmpty then
        columns ++= shared
        ownership()

    end ownership

    // The projection that computes each definition: one after those of the definitions it reads
    private val level =
      val lv                       = Array.fill(n)(-1)
      def refs(e: VExpr): Seq[Int] =
        e match
          case SharedRef(k, _) =>
            Seq(k)
          case other =>
            other.children.flatMap(refs)
      def levelOf(k: Int): Int =
        if lv(k) < 0 then
          lv(k) = refs(defs(k)).map(levelOf(_) + 1).maxOption.getOrElse(0)
        lv(k)
      defs.indices.foreach(levelOf)
      lv

    private val order = defs.indices.sortBy(k => (level(k), k))

    // Whether a tree reads a definition that is a column
    private def readsColumn(t: VExpr): Boolean =
      t match
        case SharedRef(j, _) =>
          columns(j)
        case _ =>
          t.children.exists(readsColumn)

    // The trees a program computes, by key (a definition, or -1 - i for root i): the operator
    // columns of a level, or the roots in programs (-1)
    private def outputsOf(p: Int): Seq[(VExpr, Int)] =
      if p < 0 then
        roots.indices.filter(inProgram).map(i => (roots(i), -1 - i))
      else
        order.filter(k => level(k) == p && columns(k) && prog(k)).map(k => (defs(k), k))

    private def tempsOf(p: Int): Seq[Int] = order.filter(j => !columns(j) && owner(j) == p)

    def build(): (Operator, IndexedSeq[VExpr]) =
      defs
        .indices
        .foreach { k =>
          if !prog(k) then
            columns += k
          columns ++= defReads(k)._2
        }
      roots
        .indices
        .foreach { i =>
          if inProgram(i) then
            columns ++= rootReads(i)._2
          else
            columns ++= rootReads(i)._1 ++ rootReads(i)._2
        }
      ownership()
      // A program runs where the input columns are, below every column: one that reads a column
      // computes as it would without programs, its temporaries as columns
      val ids     = (-1 +: order.map(level(_)).distinct).toIndexedSeq
      val demoted = mutable.BitSet()
      var more    = true
      while more do
        more = false
        ids.foreach { p =>
          val id = p + 1
          if !demoted(id) then
            val ts = tempsOf(p)
            if (outputsOf(p).map(_._1) ++ ts.map(defs)).exists(readsColumn) then
              demoted += id
              if ts.nonEmpty then
                columns ++= ts
                more = true
        }
        if more then
          ownership()
      val width    = input.schema.size
      val position = Array.fill(n)(-1)
      order.zipWithIndex.foreach((k, i) => position(k) = width + i)
      val outputs = mutable.HashMap.empty[Int, VExpr]
      // The layer each temporary at the lowest level anchors
      val anchors = mutable.HashMap.empty[Int, CompiledLayer]
      ids.foreach { p =>
        val trees = outputsOf(p)
        val ts    = tempsOf(p)
        if !demoted(p + 1) && trees.nonEmpty && (ts.nonEmpty || trees.size >= 2) then
          val local                 = ts.zipWithIndex.toMap
          def body(e: VExpr): VExpr =
            e match
              case SharedRef(k, t) =>
                CompiledExpr.TempRef(local(k), t)
              case _: ColRef | _: Const | _: Materialized =>
                e
              case _ if e.children.isEmpty =>
                e
              case _ =>
                VExprs.mapChildren(e, body)
          val layer = CompiledLayer(
            trees.map(t => body(t._1)).toIndexedSeq,
            ts.map(k => body(defs(k))).toIndexedSeq,
            anchored = ts.nonEmpty
          )
          trees
            .zipWithIndex
            .foreach((t, j) => outputs(t._2) = CompiledOutput(layer, j, resolve(t._1, position)))
          ts.filter(level(_) == 0).foreach(anchors(_) = layer)
      }
      // The columns and their positions as [[project]] lays them out, so plans print the same: a
      // temporary's column is a placeholder that prints as its definition
      var op = input
      order
        .groupBy(level(_))
        .toSeq
        .sortBy(_._1)
        .foreach { (_, ks) =>
          val in     = op.schema
          val pass   = in.fields.indices.map(i => ColRef(i, in(i).ptype, in(i).name): VExpr)
          val values = ks.map { k =>
            if !columns(k) then
              TempColumn(resolve(defs(k), position), anchors.getOrElse(k, null))
            else
              outputs.getOrElse(k, finish(resolve(defs(k), position)))
          }
          val fields = ks.map(k => Field(s"__cse_${position(k) - width}", defs(k).ptype))
          op = ProjectOp(op, pass ++ values, Schema(in.fields ++ fields))
        }
      (
        op,
        roots.indices.map(i => outputs.getOrElse(-1 - i, rootFinish(resolve(roots(i), position))))
      )

    end build

    private def column(k: Int, t: PType, position: Array[Int]): VExpr = ColRef(
      position(k),
      t,
      s"__cse_${position(k) - input.schema.size}"
    )

    // A tree over the columns only
    private def resolve(e: VExpr, position: Array[Int]): VExpr =
      e match
        case SharedRef(k, t) =>
          column(k, t, position)
        case _: ColRef | _: Const | _: Materialized =>
          e
        case _ =>
          VExprs.mapChildren(e, resolve(_, position))

  end LayerPrograms

  /**
    * A subexpression keyed by a structural hash computed bottom-up from its class and its
    * children's hashes, so that counting the subexpressions of a deep OR tree doesn't hash every
    * subtree again at each of its ancestors (`cse_hashed_keys`). Equal expressions have equal
    * children, so they get the same hash
    */
  private final class HashedKey(val expr: VExpr, override val hashCode: Int):
    override def equals(o: Any): Boolean =
      o match
        case k: HashedKey =>
          (k eq this) || k.hashCode == hashCode && k.expr == expr
        case _ =>
          false

  /**
    * `exprs` with each row function holding the closure of the first call of the same
    * [[RowFn.functionId]], so that `==` matches calls made apart (`cse_function_ids`): each inlined
    * call of a `def` binds its functions again
    */
  private[runtime] def sameFunctions(exprs: IndexedSeq[VExpr]): IndexedSeq[VExpr] =
    val first                  = mutable.HashMap.empty[ValueId, RowFn]
    def visit(e: VExpr): VExpr =
      e match
        case _: ColRef | _: Const | _: Materialized =>
          e
        case _ =>
          mapChanged(e, visit) match
            case r: RowFn =>
              r.functionId match
                case Some(id) =>
                  val f = first.getOrElseUpdate(id, r)
                  if f.f eq r.f then
                    r
                  else
                    r.withFunctionOf(f)
                case None =>
                  r
            case other =>
              other
    exprs.map(visit)

  /** The largest subexpression worth sharing, if any */
  private def mostShared(
      roots: Seq[VExpr],
      defs: Seq[VExpr],
      hashedKeys: Boolean,
      condition: Boolean
  ): Option[VExpr] =
    // Occurrences, and those evaluated for every row, in first-seen order, with the size: keyed by
    // the expression, or with hashedKeys by its HashedKey
    val counts = mutable.LinkedHashMap.empty[Any, Array[Int]]
    // The structural hash of the expression visit returned last (with hashedKeys)
    var hash = 0

    // The size of e, or -1 when e (or a part of it) can't be shared. Under the right side of an
    // AND / OR (`guarded`), which runs only where the left doesn't decide ([[Guarded]]), a part
    // that can fail counts as conditional. So does an AND or OR of a filter condition's top-level
    // ones (`selected`): Selection runs an AND's right side only where its left is TRUE, but a
    // column of it (or of an OR over it) would run the right side where the left is NULL too
    def visit(
        e: VExpr,
        conditional: Boolean,
        guarded: Boolean = false,
        selected: Boolean = false
    ): Int =
      e match
        case _: ColRef | _: Const | _: SharedRef | _: Materialized =>
          if hashedKeys then
            hash = e.hashCode
          1
        case f: RowFn if !PushDownFilters.isDeterministic(f) =>
          // Still look inside: deterministic arguments may repeat elsewhere
          f.args.foreach(visit(_, conditional, guarded))
          -1
        case u: UserFunctionExpr if !u.fn.deterministic =>
          u.args.foreach(visit(_, conditional, guarded))
          -1
        case _ if e.children.isEmpty =>
          -1
        case _ =>
          val kids         = e.children
          val conditionals = conditionalChildren(e)
          // The child that runs only where the left side doesn't decide
          val right =
            e match
              case _: AndExpr | _: OrExpr =>
                1
              case _ =>
                -1
          var size      = 1
          var shareable = true
          var h         = e.getClass.hashCode
          kids
            .indices
            .foreach { i =>
              val s = visit(
                kids(i),
                conditional || conditionals(i),
                guarded || i == right,
                selected && right >= 0
              )
              if s < 0 then
                shareable = false
              else
                size += s
                h = 31 * h + hash
            }
          if shareable && !e.isConstant then
            val key =
              if hashedKeys then
                HashedKey(e, h)
              else
                e
            val c = counts.getOrElseUpdate(key, Array(0, 0, size))
            c(0) += 1
            if !conditional && !((guarded || selected && right >= 0) && !Selection.isSafe(e)) then
              c(1) += 1
            hash = h
            size
          else
            -1
    roots.foreach(visit(_, false, selected = condition))
    defs.foreach(visit(_, false))
    var best: Option[VExpr] = None
    var bestSize            = 0
    counts.foreach { (key, c) =>
      if c(0) >= 2 && c(1) >= 1 && c(2) > bestSize then
        best = Some(
          key match
            case k: HashedKey =>
              k.expr
            case e: VExpr =>
              e
            case other =>
              throw IllegalStateException(s"Unexpected key: ${other}")
        )
        bestSize = c(2)
    }
    best

  end mostShared

  /** For each child of e, whether it is evaluated only for some rows */
  private def conditionalChildren(e: VExpr): Seq[Boolean] =
    e match
      case c: CaseWhen =>
        // Only the first condition is evaluated for every row
        c.children.indices.map(_ > 0)
      case c: Coalesce =>
        // Later arguments are evaluated only while some rows are NULL
        c.children.indices.map(_ > 0)
      case other =>
        other.children.map(_ => false)

  private def replace(e: VExpr, target: VExpr, by: VExpr): VExpr =
    if e == target then
      by
    else
      e match
        case _: ColRef | _: Const | _: SharedRef | _: Materialized =>
          e
        case _ =>
          mapChanged(e, replace(_, target, by))

  /** `e` with `f` applied to its children, or `e` itself when `f` returns every child as it is */
  private def mapChanged(e: VExpr, f: VExpr => VExpr): VExpr =
    val kids    = e.children
    val mapped  = java.util.IdentityHashMap[VExpr, VExpr]()
    var changed = false
    kids.foreach { k =>
      val r = f(k)
      mapped.put(k, r)
      if !(r eq k) then
        changed = true
    }
    if changed then
      VExprs.mapChildren(e, k => mapped.getOrDefault(k, k))
    else
      e

  /**
    * Projections appending the definitions to the input, one per level: a definition reading
    * another is computed in a later projection than the one it reads
    */
  private def project(
      input: Operator,
      roots: IndexedSeq[VExpr],
      defs: IndexedSeq[VExpr],
      finish: VExpr => VExpr,
      rootFinish: VExpr => VExpr
  ): (Operator, IndexedSeq[VExpr]) =
    val level                    = Array.fill(defs.size)(-1)
    def refs(e: VExpr): Seq[Int] =
      e match
        case SharedRef(k, _) =>
          Seq(k)
        case other =>
          other.children.flatMap(refs)
    def levelOf(k: Int): Int =
      if level(k) < 0 then
        level(k) = refs(defs(k)).map(levelOf(_) + 1).maxOption.getOrElse(0)
      level(k)
    defs.indices.foreach(levelOf)
    val order    = defs.indices.sortBy(k => (level(k), k))
    val position = Array.fill(defs.size)(-1)
    val width    = input.schema.size
    order.zipWithIndex.foreach((k, i) => position(k) = width + i)

    def resolve(e: VExpr): VExpr =
      e match
        case SharedRef(k, t) =>
          ColRef(position(k), t, s"__cse_${position(k) - width}")
        case _: ColRef | _: Const | _: Materialized =>
          e
        case _ =>
          VExprs.mapChildren(e, resolve)

    var op = input
    order
      .groupBy(level(_))
      .toSeq
      .sortBy(_._1)
      .foreach { (_, ks) =>
        val in       = op.schema
        val pass     = in.fields.indices.map(i => ColRef(i, in(i).ptype, in(i).name): VExpr)
        val computed = ks.map(k => finish(resolve(defs(k))))
        val fields   = ks.map(k => Field(s"__cse_${position(k) - width}", defs(k).ptype))
        op = ProjectOp(op, pass ++ computed, Schema(in.fields ++ fields))
      }
    (op, roots.map(e => rootFinish(resolve(e))))

  end project

end CommonSubexpressions

/**
  * Constant folding over bound expressions (`fold_constants`): a row-independent subexpression is
  * evaluated once, at plan time, instead of once per batch. An integral or narrower-scale decimal
  * constant added to or subtracted from a decimal becomes a decimal constant at the result's scale,
  * so that the kernel doesn't widen and rescale it per batch (TPC-H's `1 - l_discount`).
  */
object FoldConstants:
  def apply(e: VExpr): VExpr =
    e match
      case _: ColRef | _: Const | _: Materialized =>
        e
      case _ if e.isConstant && PushDownFilters.isDeterministic(e) =>
        evaluated(e).getOrElse(e)
      case _ if e.children.isEmpty =>
        e
      case _ =>
        try
          VExprs.mapChildren(e, apply) match
            case a @ Arith(ArithOp.Add | ArithOp.Sub, l, r, d: PType.Decimal) =>
              a.copy(left = scaled(l, d), right = scaled(r, d))
            case other =>
              other
        catch
          case _: IllegalStateException =>
            e

  /**
    * A row-independent expression evaluated into a literal, or None when the evaluation fails: an
    * expression that fails at plan time (`1 / 0`) still fails only when rows exist
    */
  private[engine] def evaluated(e: VExpr): Option[Const] =
    try
      Some(Const(e.eval(Batch.ofRows(1)).get(0), e.ptype))
    catch
      case NonFatal(_) =>
        None

  /** A numeric constant as a decimal at the scale of `d`, when that is exact and fits */
  private def scaled(e: VExpr, d: PType.Decimal): VExpr =
    e match
      case Const(v, t) if v != null && (t.isIntegral || t.isDecimal) && t != d =>
        try
          val x = ValueOps.toBigDecimal(v).setScale(d.scale)
          if x.precision() <= d.precision then
            Const(x, d)
          else
            e
        catch
          case _: ArithmeticException =>
            e
      case other =>
        other

end FoldConstants

/**
  * Mark every CASE WHEN of an expression to mask the THEN vector of a single WHEN without ELSE
  * (`masked_case_when`, [[CaseWhen.maskNulls]]) and to pick between constant THEN and ELSE values
  * per row (`const_case_select`, [[CaseWhen.selectConsts]]), and to look up the branch of each row
  * when the conditions test one operand for equality with constants (`case_lookup`,
  * [[CaseWhen.lookup]]). Parts of unknown expression types stay as they are
  */
object MaskCaseWhen:
  def apply(
      e: VExpr,
      mask: Boolean = true,
      consts: Boolean = false,
      lookup: Boolean = false
  ): VExpr =
    if !(mask || consts || lookup) || !contains(e) then
      e
    else
      try
        VExprs.mapChildren(e, apply(_, mask, consts, lookup)) match
          case c: CaseWhen =>
            c.copy(
              maskNulls = c.maskNulls || mask,
              selectConsts = c.selectConsts || consts,
              lookup = c.lookup || lookup
            )
          case other =>
            other
      catch
        case _: IllegalStateException =>
          e

  private def contains(e: VExpr): Boolean =
    e match
      case _: CaseWhen =>
        true
      case _ =>
        e.children.exists(contains)

end MaskCaseWhen

/**
  * Mark every string IN list of an expression to compare `substring(s, k, n)` regions with its
  * values without building the substrings (`substring_in_lists`, [[InList.substringRegions]]).
  * Parts of unknown expression types stay as they are
  */
object SubstringInLists:
  def apply(e: VExpr): VExpr =
    if !contains(e) then
      e
    else
      try
        VExprs.mapChildren(e, apply) match
          case x: InList if x.child.ptype == PType.Str =>
            x.copy(substringRegions = true)
          case other =>
            other
      catch
        case _: IllegalStateException =>
          e

  private def contains(e: VExpr): Boolean =
    e match
      case x: InList if x.child.ptype == PType.Str =>
        true
      case _ =>
        e.children.exists(contains)

end SubstringInLists

/**
  * `case_agg_filters`: an aggregate of a CASE of one WHEN without ELSE (or ELSE NULL), as in TPC-DS
  * q02's `sum(case when d_day_name = 'Sunday' then sales_price else null end)`, aggregates the THEN
  * value with the condition as its FILTER, so the rows the condition drops are never folded. The
  * aggregates here skip NULL inputs, so the rows the CASE would set to NULL are the rows the FILTER
  * drops. A filtered aggregate evaluates its argument on those rows too, so a value that can fail
  * stays in the CASE
  */
object CaseAggFilters:
  private val names: Set[String] = Set("sum", "count", "min", "max", "avg", "mean")

  def apply(c: AggCall): AggCall =
    if !names.contains(c.name) || c.distinct || c.order.nonEmpty || c.args.size != 1 then
      c
    else
      c.args.head match
        case CaseWhen(Seq((cond, value)), elseExpr, ptype, _, _, _) if elseExpr.forall(isNull) =>
          val arg =
            if value.ptype == ptype then
              value
            else
              CastExpr(value, ptype)
          if Selection.isSafe(arg) then
            c.copy(args = Seq(arg), filter = Some(c.filter.map(AndExpr(_, cond)).getOrElse(cond)))
          else
            c
        case _ =>
          c

  private def isNull(e: VExpr): Boolean =
    e match
      case Const(null, _) =>
        true
      case _ =>
        false

end CaseAggFilters
