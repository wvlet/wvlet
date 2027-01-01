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

/**
  * The connected components of the undirected graph whose edges are the rows of `child` with both
  * endpoints (`src`, `dst`) non-NULL: one (node, component) row per node, in node order, where the
  * component is the smallest node of the node's component in the sort order of the key type.
  *
  * The keys are encoded as dense ids in key order ([[GraphBuild]]), so the smallest id of a
  * component is its smallest key. With `unionFind`, a union-find over the ids links the larger root
  * under the smaller one and halves paths: one pass over the edges. Otherwise each edge gives both
  * endpoints the smaller of their labels until no label changes (min-label propagation), with the
  * same output after O(diameter) passes.
  *
  * With `parallel` and a `runner` of more than one thread, the dictionary and the sort run as tasks
  * over hash partitions of the keys ([[ParallelComponentIds]]) once the input has at least
  * `minParallelRows` edges.
  */
class ConnectedComponentsOp(
    val child: Operator,
    val src: VExpr,
    val dst: VExpr,
    val unionFind: Boolean,
    val schema: Schema,
    val parallel: Boolean = false,
    runner: TaskRunner = TaskRunner.Sequential,
    minParallelRows: Int = SortOp.MinParallelRows
) extends Operator:
  private var result: Iterator[Batch] = null
  // The graph, until the last batch
  private val memory                   = MemoryContext.current.child()
  override def children: Seq[Operator] = Seq(child)

  override def name: String =
    if parallel && runner.parallelism > 1 then
      s"ConnectedComponents[parallelism=${runner.parallelism}]"
    else
      "ConnectedComponents"

  override protected def details = s"(${src.display}, ${dst.display})"

  def withChild(c: Operator): ConnectedComponentsOp = ConnectedComponentsOp(
    c,
    src,
    dst,
    unionFind,
    schema,
    parallel,
    runner,
    minParallelRows
  )

  /** This operator, computing its node ids as tasks of `r` when `parallel` */
  def withRunner(r: TaskRunner): ConnectedComponentsOp = ConnectedComponentsOp(
    child,
    src,
    dst,
    unionFind,
    schema,
    parallel,
    r,
    minParallelRows
  )

  protected def nextBatch(): Batch =
    if result == null then
      result = components()
    if result.hasNext then
      result.next()
    else
      result = Iterator.empty
      memory.release()
      null

  override def close(): Unit =
    try super.close()
    finally memory.release()

  private def components(): Iterator[Batch] =
    val keyType = schema(0).ptype
    val ids     = GraphBuild.nodeIds(
      GraphBuild.pairs(child, src, dst),
      keyType,
      parallel,
      runner,
      minParallelRows,
      memory
    )
    val nodes = ids.nodes
    if nodes == 0 then
      return Iterator.empty
    memory.reserve(nodes.toLong * Integer.BYTES)
    val root =
      if unionFind then
        ConnectedComponentsOp.unionFind(ids.edges, nodes)
      else
        ConnectedComponentsOp.minLabels(ids.edges, nodes)
    val keys  = ids.keys
    val order = ids.order
    Iterator
      .range(0, nodes, Batch.DefaultSize)
      .map { lo =>
        val hi        = math.min(nodes, lo + Batch.DefaultSize)
        val node      = java.util.Arrays.copyOfRange(order, lo, hi)
        val component = new Array[Int](hi - lo)
        var k         = 0
        while k < hi - lo do
          component(k) = order(root(lo + k))
          k += 1
        Batch(Array(keys.gather(node, hi - lo), keys.gather(component, hi - lo)), hi - lo)
      }

  end components

end ConnectedComponentsOp

object ConnectedComponentsOp:
  /**
    * The root of each node: union by the smaller root, so every parent is at most its child and the
    * root of a component is its smallest node, with path halving
    */
  private[exec] def unionFind(edges: GraphBuild.Edges, nodes: Int): Array[Int] =
    val parent = new Array[Int](nodes)
    var i      = 0
    while i < nodes do
      parent(i) = i
      i += 1
    var e = 0
    while e < edges.size do
      if e % GraphBuild.CheckedEdges == 0 then
        QueryToken.check()
      val a = find(parent, edges.from(e))
      val b = find(parent, edges.to(e))
      if a < b then
        parent(b) = a
      else if b < a then
        parent(a) = b
      e += 1
    // A parent is smaller than its child, so in increasing order it already points at its root
    i = 0
    while i < nodes do
      parent(i) = parent(parent(i))
      i += 1
    parent

  private def find(parent: Array[Int], node: Int): Int =
    var x = node
    while parent(x) != x do
      parent(x) = parent(parent(x))
      x = parent(x)
    x

  /** The smallest node of each node's component, by passes over the edges until none changes */
  private[exec] def minLabels(edges: GraphBuild.Edges, nodes: Int): Array[Int] =
    val label = new Array[Int](nodes)
    var i     = 0
    while i < nodes do
      label(i) = i
      i += 1
    var changed = true
    while changed do
      QueryToken.check()
      changed = false
      var e = 0
      while e < edges.size do
        val a  = edges.from(e)
        val b  = edges.to(e)
        val la = label(a)
        val lb = label(b)
        if la < lb then
          label(b) = la
          changed = true
        else if lb < la then
          label(a) = lb
          changed = true
        e += 1
    label

end ConnectedComponentsOp
