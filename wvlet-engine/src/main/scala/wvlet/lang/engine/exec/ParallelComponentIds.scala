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
  * The node ids of a [[GraphBuild]] computed as tasks of a [[TaskRunner]]
  * (`parallel_connected_components`): the endpoints are split into partitions by key hash, so that
  * equal keys meet in one partition; each partition builds its own dictionary and sorts its keys; a
  * merge of the sorted partitions, cut into ranges, ranks every key; and each partition rewrites
  * its endpoints to the ranks.
  */
private[exec] object ParallelComponentIds:

  /** The non-NULL endpoint pairs of one input batch, whose edges start at `offset` */
  final class Pairs(val src: Vec, val dst: Vec, val size: Int, val offset: Int)

  /**
    * The ids of the `edgeCount` edges of `pairs`, whose entries are cleared once the partitions'
    * dictionaries hold the keys. What the ids hold stays reserved in `memory`
    */
  def ids(
      pairs: Array[Pairs],
      edgeCount: Int,
      keyType: PType,
      runner: TaskRunner,
      memory: MemoryContext
  ): GraphBuild.Ids =
    // The positions by partition, and then the edges
    val positions = memory.child()
    positions.reserve(2L * Integer.BYTES * edgeCount)
    memory.reserve(2L * Integer.BYTES * edgeCount)
    val nodeBytes = pairs.headOption.map(p => GraphBuild.nodeBytes(p.src, p.size)).getOrElse(0L)
    val offsets   = pairs.map(_.offset)
    val parts     = GroupTable.partitionCount(runner.parallelism)
    // Each batch's endpoint positions by partition
    val splits = new Array[(Array[Array[Int]], Array[Array[Int]])](pairs.size)
    val tasks  = math.min(pairs.size, runner.parallelism * 4)
    TaskRunner.runAll(runner, tasks) { t =>
      val hasher = GroupTable(IndexedSeq(keyType))
      var i      = t
      while i < pairs.size do
        val p             = pairs(i)
        def split(v: Vec) = GroupTable.partitionRows(
          hasher.keyHashes(Array(v), p.size),
          p.size,
          parts
        )
        splits(i) = (split(p.src), split(p.dst))
        i += tasks
    }
    val from = new Array[Int](edgeCount)
    val to   = new Array[Int](edgeCount)

    // The dictionary of each partition, which writes each endpoint's local id, and its keys sorted
    val dicts =
      TaskRunner.runAll(runner, parts) { part =>
        val dict  = GroupTable(IndexedSeq(keyType))
        val bytes = memory.growing(nodeBytes)
        def assign(v: Vec, at: Array[Int], out: Array[Int], offset: Int): Unit =
          val n = at.length
          if n > 0 then
            val ids = dict.groupIdsAt(Array(v), at, n, scratch = true)
            var k   = 0
            while k < n do
              out(offset + at(k)) = ids(k)
              k += 1
            bytes.ensure(dict.numGroups)
        var i = 0
        while i < pairs.size do
          QueryToken.check()
          val p = pairs(i)
          assign(p.src, splits(i)._1(part), from, p.offset)
          assign(p.dst, splits(i)._2(part), to, p.offset)
          i += 1
        val n    = dict.numGroups
        val keys =
          if n == 0 then
            null
          else
            dict.keyVectors()(0)
        val sorted =
          if n == 0 then
            Array.emptyIntArray
          else
            SortOp.sortRange(comparator(keys, keyType), 0, n, n)
        (keys, sorted)
      }

    java.util.Arrays.fill(pairs.asInstanceOf[Array[AnyRef]], null)
    val base = new Array[Int](parts + 1)
    var part = 0
    while part < parts do
      base(part + 1) = base(part) + dicts(part)._2.length
      part += 1
    val nodes = base(parts)
    // The order and the rank of each node
    memory.reserve(2L * Integer.BYTES * nodes)
    val keys = Batch.concatVecs(keyType, dicts.map(_._1).filter(_ != null), nodes)
    // Each partition's sorted keys as indexes of `keys`
    val runs =
      TaskRunner
        .runAll(runner, parts) { part =>
          val run = dicts(part)._2
          val b   = base(part)
          var k   = 0
          while k < run.length do
            run(k) += b
            k += 1
          run
        }
        .toArray

    // Equal keys share a partition, so the runs hold no ties
    val cmp    = comparator(keys, keyType)
    val ranges = math.max(1, math.min(runner.parallelism, nodes))
    val cuts   = SortOp.splitRanks(runs, cmp, nodes, ranges)
    val merged =
      TaskRunner.runAll(runner, ranges)(t => SortOp.mergeRange(runs, cmp, cuts(t), cuts(t + 1)))
    val order = new Array[Int](nodes)
    val rank  = new Array[Int](nodes)
    val start = merged.scanLeft(0)(_ + _.length)
    TaskRunner.runAll(runner, ranges) { t =>
      val m = merged(t)
      val s = start(t)
      System.arraycopy(m, 0, order, s, m.length)
      var k = 0
      while k < m.length do
        rank(m(k)) = s + k
        k += 1
    }

    // Each partition rewrites its endpoints' local ids to ranks
    TaskRunner.runAll(runner, parts) { part =>
      val b                                                         = base(part)
      def remap(at: Array[Int], out: Array[Int], offset: Int): Unit =
        var k = 0
        while k < at.length do
          val e = offset + at(k)
          out(e) = rank(b + out(e))
          k += 1
      var i = 0
      while i < offsets.length do
        remap(splits(i)._1(part), from, offsets(i))
        remap(splits(i)._2(part), to, offsets(i))
        i += 1
    }
    positions.release()
    GraphBuild.Ids(keys, order, GraphBuild.Edges(from, to, edgeCount), nodes)

  end ids

  private def comparator(keys: Vec, keyType: PType): SortOp.RowComparator = SortOp.comparator(
    Array(keys),
    Seq(SortKey(ColRef(0, keyType, "node"), true, false))
  )

end ParallelComponentIds
