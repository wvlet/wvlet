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
  * The graph that graph operators ([[ConnectedComponentsOp]], [[ReachableOp]]) build from the rows
  * of their input: the non-NULL endpoint pairs, encoded as dense node ids in key order (a
  * [[GroupTable]] over the endpoints, then a sort of its distinct keys), and, for operators that
  * walk the graph, the out-edges of each node as adjacency arrays.
  */
object GraphBuild:

  /** The (src, dst) values of each child batch's rows with both endpoints, and their count */
  def pairs(child: Operator, src: VExpr, dst: VExpr): Iterator[(Vec, Vec, Int)] = Iterator
    .continually {
      QueryToken.check()
      child.next()
    }
    .takeWhile(_ != null)
    .flatMap { b =>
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
      if count == 0 then
        None
      else if count == n then
        Some((s, d, n))
      else
        Some((s.filter(keep, count), d.filter(keep, count), count))
    }

  /**
    * The node ids of the endpoint `pairs`; with `parallel` and a `runner` of more than one thread,
    * computed as tasks over hash partitions of the keys ([[ParallelComponentIds]]) once there are
    * at least `minParallelRows` edges. What the graph holds stays reserved in `memory`
    */
  def nodeIds(
      pairs: Iterator[(Vec, Vec, Int)],
      keyType: PType,
      parallel: Boolean,
      runner: TaskRunner,
      minParallelRows: Int,
      memory: MemoryContext
  ): Ids =
    if parallel && runner.parallelism > 1 then
      val buffered = scala.collection.mutable.ArrayBuffer.empty[ParallelComponentIds.Pairs]
      var edges    = 0
      // Freed once the nodes have ids
      val input = memory.child()
      pairs.foreach { (s, d, n) =>
        input.reserve(MemoryContext.estimatedBytes(s) + MemoryContext.estimatedBytes(d))
        buffered += ParallelComponentIds.Pairs(s, d, n, edges)
        edges += n
      }
      val ids =
        if edges < minParallelRows then
          serialIds(buffered.iterator.map(p => (p.src, p.dst, p.size)), keyType, memory)
        else
          val all = buffered.toArray
          buffered.clear()
          ParallelComponentIds.ids(all, edges, keyType, runner, memory)
      input.release()
      ids
    else
      serialIds(pairs, keyType, memory)

  /** Bytes that one distinct key of `v` takes in a dictionary, by the average of its rows */
  private[exec] def nodeBytes(v: Vec, rows: Int): Long =
    HashAggOp.GroupTableBytes +
      math.max(MemoryContext.valueBytes(v.ptype), MemoryContext.estimatedBytes(v) / rows)

  /**
    * The keys of the nodes (`keys`), the key index of each node id (`order`), and the edges between
    * node ids, which follow key order
    */
  final class Ids(val keys: Vec, val order: Array[Int], val edges: Edges, val nodes: Int)

  /**
    * Node ids on the calling thread: one [[GroupTable]] over the endpoints, then a sort of its
    * distinct keys
    */
  def serialIds(pairs: Iterator[(Vec, Vec, Int)], keyType: PType, memory: MemoryContext): Ids =
    val dict                            = GroupTable(IndexedSeq(keyType))
    val edges                           = Edges()
    val edgeBytes                       = memory.growing(2L * Integer.BYTES)
    var keyBytes: MemoryContext.Growing = null
    pairs.foreach { (s, d, n) =>
      edgeBytes.ensure(edges.size.toLong + n)
      if keyBytes == null then
        keyBytes = memory.growing(nodeBytes(s, n))
      // Copy each call's ids before the next call, which may reuse the array
      edges.addFrom(dict.groupIds(Array(s), n), n)
      edges.addTo(dict.groupIds(Array(d), n), n)
      keyBytes.ensure(dict.numGroups)
    }
    val nodes = dict.numGroups
    if nodes == 0 then
      return Ids(null, Array.emptyIntArray, edges, 0)
    // The order and the rank of each node
    memory.reserve(2L * Integer.BYTES * nodes)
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
    Ids(keys, order, edges, nodes)

  end serialIds

  /** A loop over all edges checks for cancellation once per so many of them */
  private[exec] val CheckedEdges = 1 << 16

  /** Edges as two growing arrays of endpoint ids: `from(e)` - `to(e)` for e until `size` */
  final class Edges(
      var from: Array[Int] = new Array[Int](1024),
      var to: Array[Int] = new Array[Int](1024),
      var size: Int = 0
  ):
    private var toSize = size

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
        if e % CheckedEdges == 0 then
          QueryToken.check()
        from(e) = m(from(e))
        to(e) = m(to(e))
        e += 1

  end Edges

  /**
    * The out-edges of each node as compressed sparse rows: the targets of node i are
    * `targets(offsets(i))` until `offsets(i + 1)`
    */
  final class Adjacency(val offsets: Array[Int], val targets: Array[Int])

  /**
    * The adjacency of the directed `edges` (from - to) over `nodes` node ids, which stays reserved
    * in `memory`
    */
  def adjacency(edges: Edges, nodes: Int, memory: MemoryContext): Adjacency =
    memory.reserve((2L * nodes + edges.size) * Integer.BYTES)
    val offsets = new Array[Int](nodes + 1)
    var e       = 0
    while e < edges.size do
      if e % CheckedEdges == 0 then
        QueryToken.check()
      offsets(edges.from(e) + 1) += 1
      e += 1
    var i = 0
    while i < nodes do
      offsets(i + 1) += offsets(i)
      i += 1
    val fill    = java.util.Arrays.copyOf(offsets, nodes)
    val targets = new Array[Int](edges.size)
    e = 0
    while e < edges.size do
      if e % CheckedEdges == 0 then
        QueryToken.check()
      val f = edges.from(e)
      targets(fill(f)) = edges.to(e)
      fill(f) += 1
      e += 1
    Adjacency(offsets, targets)

end GraphBuild
