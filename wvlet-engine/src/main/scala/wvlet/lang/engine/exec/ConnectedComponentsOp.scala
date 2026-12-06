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
  * The keys are encoded as dense ids in key order (a [[GroupTable]] over the endpoints, then a sort
  * of its distinct keys), so the smallest id of a component is its smallest key. With `unionFind`,
  * a union-find over the ids links the larger root under the smaller one and halves paths: one pass
  * over the edges. Otherwise each edge gives both endpoints the smaller of their labels until no
  * label changes (min-label propagation), with the same output after O(diameter) passes.
  */
class ConnectedComponentsOp(
    val child: Operator,
    val src: VExpr,
    val dst: VExpr,
    val unionFind: Boolean,
    val schema: Schema
) extends Operator:
  private var result: Iterator[Batch]  = null
  override def children: Seq[Operator] = Seq(child)
  override def name: String            = "ConnectedComponents"
  override protected def details       = s"(${src.sig}, ${dst.sig})"

  def withChild(c: Operator): ConnectedComponentsOp = ConnectedComponentsOp(
    c,
    src,
    dst,
    unionFind,
    schema
  )

  def next(): Batch =
    if result == null then
      result = components()
    if result.hasNext then
      result.next()
    else
      null

  private def components(): Iterator[Batch] =
    val keyType = schema(0).ptype
    val dict    = GroupTable(IndexedSeq(keyType))
    val edges   = ConnectedComponentsOp.Edges()
    var b       = child.next()
    while b != null do
      QueryToken.check()
      val s     = src.eval(b)
      val d     = dst.eval(b)
      val n     = b.size
      val keep  = new Array[Boolean](n)
      var count = 0
      var i     = 0
      while i < n do
        if !s.isNull(i) && !d.isNull(i) then
          keep(i) = true
          count += 1
        i += 1
      if count > 0 then
        val (sv, dv) =
          if count == n then
            (s, d)
          else
            (s.filter(keep, count), d.filter(keep, count))
        // Copy each call's ids before the next call, which may reuse the array
        edges.addFrom(dict.groupIds(Array(sv), count), count)
        edges.addTo(dict.groupIds(Array(dv), count), count)
      b = child.next()
    end while

    val nodes = dict.numGroups
    if nodes == 0 then
      return Iterator.empty
    val keys  = dict.keyVectors()(0)
    val order = SortOp.sortRange(
      SortOp.comparator(Array(keys), Seq(SortKey(ColRef(0, keyType, "node"), true, false))),
      0,
      nodes,
      nodes
    )
    val rank = new Array[Int](nodes)
    var r    = 0
    while r < nodes do
      rank(order(r)) = r
      r += 1
    edges.remap(rank)
    val sorted = keys.gather(order, nodes)
    val root   =
      if unionFind then
        ConnectedComponentsOp.unionFind(edges, nodes)
      else
        ConnectedComponentsOp.minLabels(edges, nodes)
    Iterator
      .range(0, nodes, Batch.DefaultSize)
      .map { lo =>
        val hi        = math.min(nodes, lo + Batch.DefaultSize)
        val component = sorted.gather(java.util.Arrays.copyOfRange(root, lo, hi), hi - lo)
        Batch(Array(sorted.slice(lo, hi), component), hi - lo)
      }

  end components

end ConnectedComponentsOp

object ConnectedComponentsOp:
  /** Edges as two growing arrays of endpoint ids */
  private[exec] final class Edges:
    var from: Array[Int] = new Array[Int](1024)
    var to: Array[Int]   = new Array[Int](1024)
    var size: Int        = 0
    private var toSize   = 0

    private def grown(a: Array[Int], n: Int): Array[Int] =
      if n <= a.length then
        a
      else
        java.util.Arrays.copyOf(a, math.max(n, a.length * 2))

    def addFrom(ids: Array[Int], n: Int): Unit =
      from = grown(from, size + n)
      System.arraycopy(ids, 0, from, size, n)
      size += n

    def addTo(ids: Array[Int], n: Int): Unit =
      to = grown(to, toSize + n)
      System.arraycopy(ids, 0, to, toSize, n)
      toSize += n

    /** Replace each endpoint id i with `m(i)` */
    def remap(m: Array[Int]): Unit =
      var e = 0
      while e < size do
        from(e) = m(from(e))
        to(e) = m(to(e))
        e += 1

  end Edges

  /**
    * The root of each node: union by the smaller root, so every parent is at most its child and the
    * root of a component is its smallest node, with path halving
    */
  private[exec] def unionFind(edges: Edges, nodes: Int): Array[Int] =
    val parent = new Array[Int](nodes)
    var i      = 0
    while i < nodes do
      parent(i) = i
      i += 1
    var e = 0
    while e < edges.size do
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
  private[exec] def minLabels(edges: Edges, nodes: Int): Array[Int] =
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
