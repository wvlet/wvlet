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
  * The walks of the directed graph whose edges are the rows of `child` with both endpoints (`src` →
  * `dst`) non-NULL: one (origin, node, depth) row per pair of nodes linked by a path of one or more
  * edges, where depth is the length of the shortest such path, up to `maxDepth`.
  *
  * The nodes get dense ids in key order and out-edge arrays ([[GraphBuild]]); a breadth-first
  * search from each start node then visits each node once, at its shortest depth. The start nodes
  * are the nodes with out-edges for which `seed`, an expression over a one-column batch of start
  * keys, holds. Rows come out by start in key order, then by depth.
  *
  * Starts are searched in chunks, whose rows are held until they are read. A chunk has few starts
  * at first, and twice as many as the one before while that one had few rows.
  *
  * With `parallel` and a `runner` of more than one thread, the node ids are computed in parallel,
  * and the searches of a chunk of start nodes run as tasks.
  */
class ReachableOp(
    val child: Operator,
    val src: VExpr,
    val dst: VExpr,
    val seed: Option[VExpr],
    val maxDepth: Option[Long],
    val schema: Schema,
    val parallel: Boolean = false,
    runner: TaskRunner = TaskRunner.Sequential,
    minParallelRows: Int = SortOp.MinParallelRows
) extends Operator:
  private var result: Iterator[Batch] = null
  // The graph, and the rows of the current chunk of starts
  private val memory                   = MemoryContext.current.child()
  override def children: Seq[Operator] = Seq(child)

  override def name: String =
    if parallel && runner.parallelism > 1 then
      s"Reachable[parallelism=${runner.parallelism}]"
    else
      "Reachable"

  override protected def details: String =
    val depth = maxDepth.map(d => s", max_depth=${d}").getOrElse("")
    val start = seed.map(s => s", origin: ${s.display}").getOrElse("")
    s"(${src.display}, ${dst.display}${depth}${start})"

  def withChild(c: Operator): ReachableOp = ReachableOp(
    c,
    src,
    dst,
    seed,
    maxDepth,
    schema,
    parallel,
    runner,
    minParallelRows
  )

  /** This operator, running its searches as tasks of `r` when `parallel` */
  def withRunner(r: TaskRunner): ReachableOp = ReachableOp(
    child,
    src,
    dst,
    seed,
    maxDepth,
    schema,
    parallel,
    r,
    minParallelRows
  )

  protected def nextBatch(): Batch =
    if result == null then
      result = walks()
    if result.hasNext then
      result.next()
    else
      result = Iterator.empty
      memory.release()
      null

  override def close(): Unit =
    try super.close()
    finally memory.release()

  private def walks(): Iterator[Batch] =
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
    val adj    = GraphBuild.adjacency(ids.edges, nodes, memory)
    val starts = startIds(ids, adj)
    val limit  = maxDepth.map(d => math.min(d, Int.MaxValue.toLong).toInt).getOrElse(Int.MaxValue)
    val tasks  =
      if parallel && runner.parallelism > 1 then
        runner.parallelism * 4
      else
        1
    // One searcher per task, kept across chunks: its arrays are as long as the node count
    val searchers                              = new Array[ReachableOp.Searcher](tasks)
    def searcher(t: Int): ReachableOp.Searcher =
      if searchers(t) == null then
        memory.reserve(2L * Integer.BYTES * nodes)
        searchers(t) = ReachableOp.Searcher(adj, nodes)
      searchers(t)
    // Each chunk's searches finish before its rows are emitted, so the output stays in start order
    Iterator
      .unfold((0, tasks, IndexedSeq.empty[ReachableOp.Walks])) { (lo, chunk, emitted) =>
        emitted.foreach(_.free())
        Option.when(lo < starts.length) {
          QueryToken.check()
          val hi    = math.min(starts.length.toLong, lo.toLong + chunk).toInt
          val parts =
            if tasks > 1 && hi - lo > 1 then
              val n = math.min(tasks, hi - lo)
              TaskRunner.runAll(runner, n) { t =>
                // Contiguous ranges keep the start order across tasks
                val from = (lo + (hi - lo).toLong * t / n).toInt
                val to   = (lo + (hi - lo).toLong * (t + 1) / n).toInt
                searcher(t).search(starts, from, to, limit, memory.child())
              }
            else
              IndexedSeq(searcher(0).search(starts, lo, hi, limit, memory.child()))
          val next =
            if parts.map(_.size.toLong).sum * 2 <= ReachableOp.RowsPerTask.toLong * tasks then
              math.min(chunk * 2, ReachableOp.StartsPerTask * tasks)
            else
              math.max(tasks, chunk / 2)
          (parts, (hi, next, parts))
        }
      }
      .flatMap(_.iterator.flatMap(_.batches(ids)))

  end walks

  /** The node ids, in increasing order, that have out-edges and satisfy `seed` */
  private def startIds(ids: GraphBuild.Ids, adj: GraphBuild.Adjacency): Array[Int] =
    val nodes      = ids.nodes
    val candidates = Array.newBuilder[Int]
    var i          = 0
    while i < nodes do
      if adj.offsets(i + 1) > adj.offsets(i) then
        candidates += i
      i += 1
    val all = candidates.result()
    seed match
      case None =>
        all
      case Some(cond) =>
        val kept = Array.newBuilder[Int]
        var lo   = 0
        while lo < all.length do
          val hi  = math.min(all.length, lo + Batch.DefaultSize)
          val n   = hi - lo
          val idx = new Array[Int](n)
          var k   = 0
          while k < n do
            idx(k) = ids.order(all(lo + k))
            k += 1
          val mask = Kernels.trueMask(cond.eval(Batch(Array(ids.keys.gather(idx, n)), n)))
          k = 0
          while k < n do
            if mask(k) then
              kept += all(lo + k)
            k += 1
          lo = hi
        kept.result()

  end startIds

end ReachableOp

object ReachableOp:
  /** The start nodes each task searches from per chunk, at most */
  private val StartsPerTask = 256

  /** The rows per task that a chunk of starts aims at */
  private val RowsPerTask = 1 << 16

  /** The rows of the searches from some start nodes, as node ids and depths */
  private final class Walks(memory: MemoryContext):
    private var start   = new Array[Int](64)
    private var node    = new Array[Int](64)
    private var depth   = new Array[Int](64)
    private var count   = 0
    private val growing = memory.growing(3L * Integer.BYTES)

    def size: Int = count

    /** Drop the rows, which nothing reads any more, and return their reservation */
    def free(): Unit =
      start = null
      node = null
      depth = null
      memory.release()

    def add(from: Int, to: Int, level: Int): Unit =
      if count == start.length then
        val n = math.min(count * 2L, Int.MaxValue - 8L).toInt
        growing.ensure(n.toLong)
        start = java.util.Arrays.copyOf(start, n)
        node = java.util.Arrays.copyOf(node, n)
        depth = java.util.Arrays.copyOf(depth, n)
      start(count) = from
      node(count) = to
      depth(count) = level
      count += 1

    def batches(ids: GraphBuild.Ids): Iterator[Batch] = Iterator
      .range(0, size, Batch.DefaultSize)
      .map { lo =>
        val hi = math.min(size, lo + Batch.DefaultSize)
        val n  = hi - lo
        val s  = new Array[Int](n)
        val v  = new Array[Int](n)
        val d  = new Array[Long](n)
        var k  = 0
        while k < n do
          s(k) = ids.order(start(lo + k))
          v(k) = ids.order(node(lo + k))
          d(k) = depth(lo + k)
          k += 1
        Batch(Array(ids.keys.gather(s, n), ids.keys.gather(v, n), LongVec(PType.Int64, d, null)), n)
      }

  end Walks

  /**
    * Breadth-first searches over `adj`. A visit stamp per node, reset by bumping the stamp, lets
    * every search reuse one array
    */
  private final class Searcher(adj: GraphBuild.Adjacency, nodes: Int):
    private val seen  = new Array[Int](nodes)
    private val queue = new Array[Int](nodes)
    private var stamp = 0

    /**
      * The searches from `starts(from)` until `starts(to)`, following at most `limit` edges, with
      * their rows reserved in `memory`
      */
    def search(starts: Array[Int], from: Int, to: Int, limit: Int, memory: MemoryContext): Walks =
      val walks = Walks(memory)
      var i     = from
      while i < to do
        QueryToken.check()
        val s = starts(i)
        stamp += 1
        // The start is marked only when a path returns to it, so a cycle lists it at depth >= 1
        var head  = 0
        var tail  = 0
        var level = 0
        queue(tail) = s
        tail += 1
        while head < tail && level < limit do
          level += 1
          val end = tail
          while head < end do
            val u = queue(head)
            head += 1
            var e = adj.offsets(u)
            while e < adj.offsets(u + 1) do
              val v = adj.targets(e)
              if seen(v) != stamp then
                seen(v) = stamp
                walks.add(s, v, level)
                if v != s then
                  queue(tail) = v
                  tail += 1
              e += 1
        i += 1
      walks

    end search

  end Searcher

end ReachableOp
