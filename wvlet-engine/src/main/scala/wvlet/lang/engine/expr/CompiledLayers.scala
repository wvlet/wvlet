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

/**
  * Expressions compiled into one program with several outputs (`compiled_exprs`): the shared
  * subexpressions that only the program reads are temporaries in its registers
  * ([[CompiledExpr.TempRef]]), computed in order over every row before the outputs, so they are
  * never vectors. The outputs are [[CompiledOutput]]s.
  *
  * An `anchored` layer runs where its temporaries' columns would be computed, the lowest of the
  * projections that common subexpressions add ([[TempColumn]]s holding the layer), over the input
  * columns there; its outputs are read by the projections above, over the same rows on the same
  * thread. Otherwise the first output evaluated over a batch runs the program for all of them.
  *
  * Like [[CompiledExpr]], a batch that the program can't compute as the kernels do is evaluated by
  * the kernels (every temporary over every row, then the outputs), and a layer whose batches fall
  * back more than once in 16 uses its kernels from then on.
  */
final class CompiledLayer(
    val outputs: IndexedSeq[VExpr],
    val temps: IndexedSeq[VExpr],
    val anchored: Boolean
):
  private lazy val program: CompiledExpr.Program = CompiledExpr.compileAll(outputs, temps)

  // Shared by the operator's parallel morsels: the layer is created per query and operator
  private val batches = AtomicInteger()
  private val bails   = AtomicInteger()
  @volatile
  private var disabled = false

  // The outputs of the last batch on this thread, which the projections read one by one
  private val last = new ThreadLocal[CompiledLayer.Values]

  /** Run an anchored layer over `b`, unless it ran over `b` already */
  def anchor(b: Batch): Unit =
    val c = last.get()
    if c == null || !(c.batch eq b) then
      last.set(CompiledLayer.Values(b, evalAll(b), new Array[Boolean](outputs.length)))

  /** Output `j` over `b`: of an anchored layer, its value over the rows the anchor ran over */
  def output(b: Batch, j: Int): Vec =
    val c = last.get()
    if anchored then
      if c == null || c.batch.size != b.size || c.read(j) then
        throw IllegalStateException(s"No anchored values for output ${j} of ${b.size} rows")
      c.read(j) = true
      if c.read.forall(identity) then
        // Not kept past the batch once every output is read
        last.remove()
      c.values(j)
    else if c != null && (c.batch eq b) then
      c.read(j) = true
      if c.read.forall(identity) then
        last.remove()
      c.values(j)
    else
      val vs = evalAll(b)
      if outputs.length > 1 then
        val read = new Array[Boolean](outputs.length)
        read(j) = true
        last.set(CompiledLayer.Values(b, vs, read))
      vs(j)

  private def evalAll(b: Batch): Array[Vec] =
    if disabled || b.size == 0 then
      program.fallbackAll(b)
    else
      val vs = program.evalAll(b)
      val k  = batches.incrementAndGet()
      if vs == null then
        val f = bails.incrementAndGet()
        if k >= CompiledLayer.MinBatchesToDisable && f * CompiledLayer.DisableRatio > k then
          disabled = true
        program.fallbackAll(b)
      else
        vs

  /** The layer over input columns moved by `m` (old position -> new) */
  def remap(m: Array[Int]): CompiledLayer = CompiledLayer(
    outputs.map(VExprs.remap(_, m)),
    temps.map(VExprs.remap(_, m)),
    anchored
  )

  /** Whether the layer evaluates by its kernels after too many fallbacks (for tests) */
  private[expr] def isDisabled: Boolean = disabled

end CompiledLayer

object CompiledLayer:
  private final val DisableRatio        = 16
  private final val MinBatchesToDisable = 16

  private final class Values(val batch: Batch, val values: Array[Vec], val read: Array[Boolean])

  // The anchored layers moved by the column pruning running on this thread, which moves an anchor
  // before the projections above it
  private val moving = new ThreadLocal[java.util.IdentityHashMap[CompiledLayer, CompiledLayer]]

  /** `body`, during which [[remap]] keeps the anchored layers it moves for the outputs above */
  def remapping[A](body: => A): A =
    val outer = moving.get()
    moving.set(java.util.IdentityHashMap[CompiledLayer, CompiledLayer]())
    try body
    finally moving.set(outer)

  /**
    * `exprs` with their column positions moved by `m`. A layer evaluated by these expressions is
    * moved once, so that its outputs still share one program; an anchored layer's outputs take the
    * layer as its anchors below moved it
    */
  def remap(exprs: IndexedSeq[VExpr], m: Array[Int]): IndexedSeq[VExpr] =
    val moved   = java.util.IdentityHashMap[CompiledLayer, CompiledLayer]()
    val anchors = moving.get()
    def movedLayer(l: CompiledLayer): CompiledLayer =
      var x = moved.get(l)
      if x == null then
        x = l.remap(m)
        moved.put(l, x)
        if anchors != null && l.anchored then
          anchors.put(l, x)
      x
    exprs.map {
      case c: TempColumn if c.layer != null =>
        TempColumn(VExprs.remap(c.tree, m), movedLayer(c.layer))
      case c: CompiledOutput if c.layer.anchored =>
        val l =
          if anchors == null then
            null
          else
            anchors.get(c.layer)
        CompiledOutput(
          if l == null then
            c.layer
          else
            l
          ,
          c.j,
          VExprs.remap(c.tree, m)
        )
      case c: CompiledOutput =>
        CompiledOutput(movedLayer(c.layer), c.j, VExprs.remap(c.tree, m))
      case e =>
        VExprs.remap(e, m)
    }

  end remap

end CompiledLayer

/**
  * Output `j` of a [[CompiledLayer]]. It prints as, has the id of, and ships to workers as `tree`,
  * the expression it computes over the projection's input, as [[CompiledExpr]] does
  */
final case class CompiledOutput(layer: CompiledLayer, j: Int, tree: VExpr) extends VExpr:
  override def children: Seq[VExpr] = Seq(tree)
  def ptype: PType                  = tree.ptype
  def display: String               = tree.display
  def id: ExprId                    = tree.id
  def eval(b: Batch): Vec           = layer.output(b, j)

/**
  * The column of a shared subexpression that a compiled program holds in a register instead
  * ([[CompiledLayer]]): it prints as, and has the id of, `tree`, keeping the plan as it reads
  * without `compiled_exprs`, and evaluates to NULLs that nothing reads. With a `layer`, it is an
  * anchor of the layer, which runs over its rows
  */
final case class TempColumn(tree: VExpr, layer: CompiledLayer = null) extends VExpr:
  override def children: Seq[VExpr] = Seq(tree)
  def ptype: PType                  = tree.ptype
  def display: String               = tree.display
  def id: ExprId                    = tree.id
  def eval(b: Batch): Vec           =
    if layer != null then
      layer.anchor(b)
    TempColumn.placeholder(ptype, b.size)

object TempColumn:
  // One NULL vector per type, kept for batches of the same size: placeholders are never read
  private val cache = java.util.concurrent.ConcurrentHashMap[PType, Vec]()

  private def placeholder(t: PType, n: Int): Vec =
    val v = cache.get(t)
    if v != null && v.size == n then
      v
    else
      val x = Vec.nullVec(t, n)
      cache.put(t, x)
      x
