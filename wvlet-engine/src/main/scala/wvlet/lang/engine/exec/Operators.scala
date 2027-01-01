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

import scala.collection.mutable

/**
  * A pull-based physical operator. `next()` returns the next non-empty batch, or null at the end
  */
trait Operator:
  def schema: Schema

  // What a profiled query's `explain analyze` shows; null for every other query
  private var profiled: OperatorStats = OperatorStats.forNewOperator()

  /** The next non-empty batch, or null at the end */
  final def next(): Batch =
    if profiled == null then
      nextBatch()
    else
      profiled.pull(() => nextBatch())

  /** Compute the batch that [[next]] returns */
  protected def nextBatch(): Batch

  /** What this operator did, in a profiled query; null otherwise */
  private[engine] def stats: OperatorStats = profiled

  /** Count what this operator does for `op`, which it replaces or runs a part of */
  private[engine] def withStatsOf(op: Operator): this.type = withStats(op.stats)

  private[engine] def withStats(s: OperatorStats): this.type =
    profiled = s
    this

  /**
    * After a pass of the planner replaced `op` by this operator: the same operator rebuilt goes on
    * counting for it, and another one returning the same rows takes over its estimate
    */
  private[engine] def replacing(op: Operator): this.type =
    if op.stats != null && (this ne op) then
      if getClass == op.getClass then
        withStatsOf(op)
      else
        this match
          case p: ProjectOp if p.child.getClass == op.getClass && (p.child ne op) =>
            // The operator rebuilt under a selection of its columns
            p.child.withStatsOf(op)
          case _ =>
        if profiled != null && profiled.estimatedRows < 0 then
          profiled.estimatedRows = op.stats.estimatedRows
    this

  /** `make`, whose operators are copies of this one: what they do counts for this one */
  private[engine] def copies(make: Operator => Operator): Operator => Operator =
    OperatorStats.copies(profiled)(make)

  /** Run `body`, work of this operator outside [[next]] */
  private[engine] def charge[A](body: => A): A =
    if profiled == null then
      body
    else
      profiled.charge(body)

  def children: Seq[Operator] = Nil
  def close(): Unit           = children.foreach(_.close())
  def name: String            = getClass.getSimpleName.stripSuffix("Op")

  /**
    * The physical plan for EXPLAIN, in flow style as the logical plan printer shows it: data flows
    * down, from the scans to this operator. The first child continues the flow (`↓ op`); the other
    * inputs (join build sides, shared CTE bodies) are nested above the operator that reads them (`↙
    * op`). Adding an operator to a plan thus adds one line instead of re-indenting its inputs
    */
  def explain(indent: Int = 0): String =
    val self =
      s"${name}${details} -> [${schema.fields.map(f => s"${f.name}:${f.ptype}").mkString(", ")}]"
    val inputs = children
    val flow   = inputs.headOption.map(_.explain(indent))
    val nested = inputs.drop(1).map(_.explain(indent + 1)) ++ extraInputs(indent + 1)
    val did    =
      if profiled == null then
        ""
      else
        profiled.describe
    val marker =
      if nested.nonEmpty then
        "↙ "
      else if flow.nonEmpty then
        "↓ "
      else
        ""
    val line = s"${"  " * indent}${marker}${self}"
    (flow.toSeq ++ nested ++ Seq(line) ++ Option.when(did.nonEmpty)(s"${"  " * indent}    ${did}"))
      .mkString("\n")

  /**
    * The EXPLAIN text, at `indent`, of inputs that are not children (e.g. a shared CTE body that
    * runs once for every reader)
    */
  protected def extraInputs(indent: Int): Seq[String] = Nil

  /**
    * Inputs that are not children because they are computed once for several readers (e.g. the
    * right input of a parallel cross join), so that a walk over a plan can reach every operator
    */
  def sharedInputs: Seq[Operator] = Nil

  /**
    * Plans that may run instead of this operator ([[OffloadedOp]]). They read shared results only
    * then, so a shared result must keep what they read, but must not be computed for them
    */
  def alternatives: Seq[Operator] = Nil

  protected def details: String = ""

  /** Drain every remaining batch, compacted (see [[Batch]]) */
  def drain(): Seq[Batch] =
    val b = Seq.newBuilder[Batch]
    var x = next()
    while x != null do
      b += x.compact()
      x = next()
    b.result()

end Operator

object Operator:
  /** EXPLAIN marker of a filter or join that gathers its output eagerly (`late_gather` disabled) */
  private[exec] def eagerTag(lateGather: Boolean): String =
    if lateGather then
      ""
    else
      ", eager"

  /** Pull every row of the operator into one batch */
  def materialize(op: Operator): Batch = MemoryContext.NoOp.materialize(op)

/** Batches computed up front (VALUES, materialized subqueries, in-memory tables) */
class BatchesOp(val schema: Schema, batches: Seq[Batch], label: String = "Batches")
    extends Operator:
  private val it                   = batches.iterator.filter(_.size > 0)
  protected def nextBatch(): Batch =
    if it.hasNext then
      QueryToken.check() // Ctrl-C in the npm REPL (see ScanOp.next)
      it.next()
    else
      null

  override def name: String = label

/** Batches produced lazily (file scans) */
class IteratorOp(val schema: Schema, mk: () => Iterator[Batch], label: String, val rows: Long = -1L)
    extends Operator:
  private lazy val it              = mk()
  override def name: String        = label
  protected def nextBatch(): Batch =
    var b: Batch = null
    while b == null && it.hasNext do
      QueryToken.check()
      val x = it.next()
      if x.size > 0 then
        b = x
    b

/** One row without columns: the input of a FROM-less SELECT */
class SingleRowOp extends Operator:
  private var done                 = false
  val schema: Schema               = Schema.empty
  protected def nextBatch(): Batch =
    if done then
      null
    else
      done = true
      Batch.ofRows(1)

/**
  * Rows of the input where `cond` is true. With `keep`, only those input columns are output (in
  * that order), so columns only the condition reads aren't copied
  */
class FilterOp(val child: Operator, val cond: VExpr, val keep: Array[Int] = null) extends Operator:
  /** Whether the output columns are deferred instead of gathered (`late_gather`) */
  var lateGather: Boolean = true

  def withLateGather(enabled: Boolean): this.type =
    lateGather = enabled
    this

  /**
    * Whether AND / OR conditions run each part only on the surviving rows (`short_circuit_filters`)
    */
  var shortCircuit: Boolean = true

  /** Whether the parts of AND / OR run cheapest first (`reorder_conjuncts`) */
  var reorderConjuncts: Boolean = true

  /**
    * Whether parts of the condition over one dictionary-coded string column run once per dictionary
    * entry (`dictionary_filters`, [[DictionaryPredicates]])
    */
  var dictionaryFilters: Boolean = true

  /**
    * Whether per-entry parts of an AND / OR select positions over the surviving rows only
    * (`dictionary_selection`, [[Selection.DictLeaf]])
    */
  var dictionarySelection: Boolean = true

  /** The evaluation settings of `f`, for a copy of it over another input */
  def withSettingsOf(f: FilterOp): this.type =
    lateGather = f.lateGather
    shortCircuit = f.shortCircuit
    reorderConjuncts = f.reorderConjuncts
    dictionaryFilters = f.dictionaryFilters
    dictionarySelection = f.dictionarySelection
    this

  // The condition as evaluated, prepared on the first batch after the settings are final
  private lazy val evalCond: VExpr =
    if dictionaryFilters then
      DictionaryPredicates.wrap(cond, whole = dictionarySelection && shortCircuit)
    else
      cond

  // Prepared on the first batch, after the settings are final
  private lazy val selection: Selection.Node =
    if shortCircuit then
      val node = Selection.compile(evalCond, reorderConjuncts, dictionarySelection)
      if Selection.worthSelecting(node) then
        node
      else
        null
    else
      null

  val schema: Schema =
    if keep == null then
      child.schema
    else
      Schema(keep.toIndexedSeq.map(child.schema(_)))

  override def children: Seq[Operator] = Seq(child)
  override protected def details       =
    s"(${cond.display}${
        if keep == null then
          ""
        else
          s", keep=${keep.mkString(",")}"
      }${Operator.eagerTag(lateGather)}${selectionTag})"

  // Marks a disabled short_circuit_filters / reorder_conjuncts on an AND / OR condition
  private def selectionTag: String =
    cond match
      case _: AndExpr | _: OrExpr if !shortCircuit =>
        ", full_eval"
      case _: AndExpr | _: OrExpr if !reorderConjuncts =>
        ", written_order"
      case _ =>
        ""

  protected def nextBatch(): Batch =
    var out: Batch = null
    while out == null do
      val b = child.next()
      if b == null then
        return null
      val in =
        if keep == null then
          b
        else
          b.select(keep)
      def at(idx: Array[Int]): Batch =
        if idx == null then
          in
        else if lateGather then
          in.take(idx, idx.length)
        else
          in.gather(idx, idx.length)
      val r =
        selection match
          case null =>
            evalCond match
              case c: CompiledExpr =>
                at(c.positions(b))
              case _ =>
                val mask = Kernels.trueMask(evalCond.eval(b))
                if lateGather then
                  in.takeWhere(mask)
                else
                  in.filter(mask)
          case node =>
            at(Selection.select(node, b))
      if r.size > 0 then
        out = r
    end while
    out

  end nextBatch

end FilterOp

class ProjectOp(val child: Operator, val exprs: IndexedSeq[VExpr], val schema: Schema)
    extends Operator:
  override def children: Seq[Operator] = Seq(child)
  override protected def details       = s"(${exprs.map(_.display).mkString(", ")})"

  /**
    * Whether columns of a deferred input pass through deferred, and expressions over them compute
    * over their source rows when [[DenseSelectedRows]] allows (`dense_selected_rows`)
    */
  var denseSelected: Boolean = true

  /** Set [[denseSelected]] */
  def withDenseSelected(enabled: Boolean): this.type =
    denseSelected = enabled
    this

  protected def nextBatch(): Batch =
    val b = child.next()
    if b == null then
      null
    else if denseSelected && b.isDeferred then
      DenseSelectedRows.project(exprs, b)
    else
      Batch(exprs.map(_.eval(b)).toArray, b.size)

class LimitOp(val child: Operator, val limit: Long, val offset: Long) extends Operator:
  private var skipped                  = 0L
  private var emitted                  = 0L
  def schema: Schema                   = child.schema
  override def children: Seq[Operator] = Seq(child)
  override protected def details       = s"(${limit}, offset=${offset})"
  protected def nextBatch(): Batch     =
    var out: Batch = null
    while out == null && emitted < limit do
      val b = child.next()
      if b == null then
        return null
      var from = 0
      if skipped < offset then
        val skip = math.min(offset - skipped, b.size.toLong).toInt
        skipped += skip
        from = skip
      if from < b.size then
        val take = math.min(limit - emitted, (b.size - from).toLong).toInt
        emitted += take
        out = b.slice(from, from + take)
    out

/** Concatenation of inputs with the same column count; values are cast to the output types */
class UnionAllOp(val inputs: Seq[Operator], val schema: Schema) extends Operator:
  private var current                  = 0
  override def children: Seq[Operator] = inputs
  protected def nextBatch(): Batch     =
    while current < inputs.size do
      val b = inputs(current).next()
      if b != null then
        return Batch(
          b.columns.zipWithIndex.map((v, i) => Kernels.castTo(v, schema(i).ptype)),
          b.size
        )
      current += 1
    null

/** Removes duplicate rows */
class DistinctOp(val child: Operator) extends Operator:
  private var table: GroupIndex = null
  // The query's memory budget, captured where the distinct is planned: the seen rows' keys
  private val memory                        = MemoryContext.current.child()
  private val groups: MemoryContext.Growing = memory.growing(
    child.schema.types.map(MemoryContext.valueBytes).sum + HashAggOp.GroupTableBytes
  )

  /** Whether several integer, date, or decimal columns group by one packed key */
  var packKeys: Boolean = true

  /** Whether decimal columns are grouped by their unscaled Long values */
  var longDecimalKeys: Boolean = true

  /** Set [[packKeys]] and [[longDecimalKeys]] */
  def withKeyOptions(pack: Boolean, longDecimals: Boolean): this.type =
    packKeys = pack
    longDecimalKeys = longDecimals
    this

  /**
    * Whether string keys held as ASCII bytes are grouped by their bytes (`string_key_bytes`,
    * [[GroupTable.StrStore]])
    */
  var stringKeyBytes: Boolean = true

  /** Set [[stringKeyBytes]] */
  def withStringKeyBytes(enabled: Boolean): this.type =
    stringKeyBytes = enabled
    this

  def schema: Schema                   = child.schema
  override def children: Seq[Operator] = Seq(child)
  protected def nextBatch(): Batch     =
    var out: Batch = null
    while out == null do
      val b = child.next()
      if b == null then
        // Every row was seen: the table is dropped
        table = null
        memory.release()
        return null
      if table == null then
        table = PackedGroupTable.forKeys(
          child.schema.types,
          0,
          packKeys,
          longDecimalKeys,
          stableCodes = true,
          byteKeys = stringKeyBytes
        )
      val before = table.numGroups
      val ids    = table.groupIds(b.columns, b.size)
      groups.ensure(table.numGroups)
      // Keep the first row of every new group
      val keep = new Array[Int](b.size)
      var k    = 0
      var next = before
      var i    = 0
      while i < b.size do
        if ids(i) == next then
          keep(k) = i
          k += 1
          next += 1
        i += 1
      if k > 0 then
        out = b.gather(keep, k)
    end while
    out

  end nextBatch

end DistinctOp

/** INTERSECT / EXCEPT with set (distinct) or bag (ALL) semantics */
class SetOpOp(
    val left: Operator,
    val right: Operator,
    val isIntersect: Boolean,
    val all: Boolean,
    val schema: Schema
) extends Operator:
  private var done                     = false
  override def children: Seq[Operator] = Seq(left, right)
  override def name: String            =
    if isIntersect then
      "Intersect"
    else
      "Except"

  // The query's memory budget, captured where the set operation is planned: its key maps
  private val memory = MemoryContext.current.child()

  protected def nextBatch(): Batch =
    if done then
      return null
    done = true
    // Reserve the map entries that a batch of `n` rows added, and the rows it put out
    def reserveAdded(entries: Int, rows: Int, cols: Array[Vec], n: Int): Unit = memory.reserve(
      entries *
        (SetOpOp.EntryBytes + 8L * cols.length + MemoryContext.boxedRowBytes(cols, n)) +
        rows * 16L * cols.length
    )
    val counts = mutable.HashMap.empty[AnyRef, Int]
    var b      = right.next()
    while b != null do
      val cols   = b.columns.zipWithIndex.map((v, i) => Kernels.castTo(v, schema(i).ptype))
      val before = counts.size
      var i      = 0
      while i < b.size do
        val k = GroupKey.of(cols, i)
        counts(k) = counts.getOrElse(k, 0) + 1
        i += 1
      reserveAdded(counts.size - before, 0, cols, b.size)
      b = right.next()
    val emitted = mutable.HashMap.empty[AnyRef, Int]
    val out     = schema.types.map(t => VecBuilder(t)).toArray
    var lb      = left.next()
    while lb != null do
      val cols   = lb.columns.zipWithIndex.map((v, i) => Kernels.castTo(v, schema(i).ptype))
      val before = emitted.size
      var rows   = 0
      var i      = 0
      while i < lb.size do
        val k       = GroupKey.of(cols, i)
        val inRight = counts.getOrElse(k, 0)
        val already = emitted.getOrElse(k, 0)
        val emit    =
          if isIntersect then
            if all then
              already < inRight
            else
              inRight > 0 && already == 0
          else if all then
            // EXCEPT ALL: emit occurrences beyond the right count
            val seenLeft = emitted.getOrElse(k, 0)
            emitted(k) = seenLeft + 1
            seenLeft + 1 > inRight
          else
            inRight == 0 && already == 0
        if emit then
          rows += 1
          if isIntersect || !all then
            emitted(k) = already + 1
          var c = 0
          while c < cols.length do
            out(c).add(cols(c).get(i))
            c += 1
        else if isIntersect && !all then
          ()
        i += 1
      reserveAdded(emitted.size - before, rows, cols, lb.size)
      lb = left.next()
    end while
    // The maps are dropped on return
    memory.release()
    val vecs = out.map(_.result())
    val n    =
      if vecs.isEmpty then
        0
      else
        vecs(0).size
    if n == 0 then
      null
    else
      Batch(vecs, n)

  end nextBatch

end SetOpOp

object SetOpOp:
  // Bytes around one row's values in a key map: the entry, its slot, and its key object
  private val EntryBytes = 96L

enum JoinKind:
  case Inner,
    Left,
    Right,
    Full,
    Semi,
    Anti,
    Cross,
    /**
      * Build (right) rows with a match in the probe input, each once: a semi join with swapped
      * inputs
      */
    RightSemi,
    /** Build (right) rows without a match in the probe input: an anti join with swapped inputs */
    RightAnti

  /** Whether the join tracks which build rows matched, and emits build rows at the end */
  def tracksBuildMatches: Boolean =
    this match
      case Right | Full | RightSemi | RightAnti =>
        true
      case _ =>
        false

  /** Whether the output has only the build (right) columns */
  def outputsBuildOnly: Boolean = this == RightSemi || this == RightAnti

  /** Whether the output has only the probe (left) columns */
  def outputsProbeOnly: Boolean = this == Semi || this == Anti
