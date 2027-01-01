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

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.engine.expr.*
import wvlet.lang.engine.vector.*
import wvlet.uni.test.UniTest

import scala.collection.mutable
import scala.util.Random

/**
  * The walks of random directed graphs (chains, trees, cycles, self loops, NULL endpoints) equal a
  * naive breadth-first search from every node, for integer and string keys, with and without a
  * depth limit and a seed condition, with searches on one thread and as tasks
  */
class ReachableOpTest extends UniTest:

  import ReachableOpTest.*

  /** Runs each task when it is submitted, but splits work as if tasks ran four at a time */
  private object FourAtATime extends TaskRunner:
    def parallelism: Int                               = 4
    def submit[A](task: () => A): TaskRunner.Handle[A] = TaskRunner.Sequential.submit(task)

  /** (origin, node, depth) of every pair, by a search from every node */
  private def expected[K](edges: Seq[(K, K)], limit: Int): Set[(K, K, Long)] =
    val adj = mutable.Map.empty[K, List[K]]
    edges.foreach((a, b) => adj(a) = b :: adj.getOrElse(a, Nil))
    adj
      .keys
      .flatMap { s =>
        val depth    = mutable.Map.empty[K, Int]
        var frontier = List(s)
        var level    = 0
        while frontier.nonEmpty && level < limit do
          level += 1
          frontier = frontier
            .flatMap(adj.getOrElse(_, Nil))
            .distinct
            .filter { n =>
              if depth.contains(n) then
                false
              else
                depth(n) = level
                true
            }
        depth.map((n, d) => (s, n, d.toLong))
      }
      .toSet

  private def run(
      edges: Seq[(Any, Any)],
      ptype: PType,
      maxDepth: Option[Long],
      seed: Option[VExpr],
      batchSize: Int,
      parallel: Boolean
  ): Seq[(Any, Any, Any)] =
    val schema  = Schema(IndexedSeq(Field("src", ptype), Field("dst", ptype)))
    val batches =
      edges
        .grouped(batchSize)
        .map(g =>
          Batch(
            Array(Vec.fromValues(ptype, g.map(_._1)), Vec.fromValues(ptype, g.map(_._2))),
            g.size
          )
        )
        .toSeq
    val op = ReachableOp(
      BatchesOp(schema, batches),
      ColRef(0, ptype, "src"),
      ColRef(1, ptype, "dst"),
      seed,
      maxDepth,
      Schema(IndexedSeq(Field("origin", ptype), Field("node", ptype), Field("depth", PType.Int64))),
      parallel,
      FourAtATime,
      minParallelRows = 0
    )
    try op
        .drain()
        .flatMap(b =>
          (0 until b.size).map(i => (b.column(0).get(i), b.column(1).get(i), b.column(2).get(i)))
        )
    finally op.close()

  end run

  private def check[K](edges: Seq[Edge], ptype: PType, key: Int => K)(using ord: Ordering[K]) =
    val keyed = edges.map((a, b) =>
      (a.map(n => key(n): Any).orNull, b.map(n => key(n): Any).orNull)
    )
    val pairs = edges.collect { case (Some(a), Some(b)) =>
      (key(a), key(b))
    }
    for
      limit     <- Seq(None, Some(1L), Some(3L))
      batchSize <- Seq(7, 1024)
      parallel  <- Seq(false, true)
    do
      val rows = run(keyed, ptype, limit, None, batchSize, parallel).map((s, n, d) =>
        (s.asInstanceOf[K], n.asInstanceOf[K], d.asInstanceOf[Long])
      )
      rows.toSet shouldBe expected(pairs, limit.map(_.toInt).getOrElse(Int.MaxValue))
      // One row per pair, by start in key order, then by depth
      rows.size shouldBe rows.toSet.size
      rows.map(r => (r._1, r._3)) shouldBe rows.map(r => (r._1, r._3)).sorted

  test("should find the shortest walks from every node, for integer keys") {
    for seed <- 0 until 6 do
      check(graph(Random(seed)), PType.Int64, n => (n * 7919L - 5000))
  }

  test("should find the shortest walks from every node, for string keys") {
    for seed <- 0 until 3 do
      check(graph(Random(seed)), PType.Str, n => s"id-${n * 31 % 2003}")
  }

  test("should walk only from the start nodes the seed keeps") {
    val edges = Seq[(Any, Any)]((1L, 2L), (2L, 3L), (3L, 1L), (4L, 5L))
    val seed  = Compare(CmpOp.Eq, ColRef(0, PType.Int64, "origin"), Const(2L, PType.Int64))
    for parallel <- Seq(false, true) do
      run(edges, PType.Int64, None, Some(seed), 1024, parallel) shouldBe
        Seq((2L, 3L, 1L), (2L, 1L, 2L), (2L, 2L, 3L))
  }

  test("should return no rows for edges without two endpoints") {
    run(Seq((null, 1L), (2L, null)), PType.Int64, None, None, 1024, false) shouldBe Nil
  }

  /** One cycle of `nodes` nodes, in which every node reaches all of them */
  private def cycle(nodes: Int): ReachableOp =
    val schema = Schema(IndexedSeq(Field("src", PType.Int64), Field("dst", PType.Int64)))
    val from   = LongVec(PType.Int64, Array.tabulate(nodes)(_.toLong), null)
    val to     = LongVec(PType.Int64, Array.tabulate(nodes)(i => (i + 1L) % nodes), null)
    ReachableOp(
      BatchesOp(schema, Seq(Batch(Array(from, to), nodes))),
      ColRef(0, PType.Int64, "src"),
      ColRef(1, PType.Int64, "dst"),
      None,
      None,
      Schema(Seq("origin", "node", "depth").map(Field(_, PType.Int64)).toIndexedSeq)
    )

  test("should hold the rows of few starts at a time, and count them") {
    val memory = MemoryPool().newQuery(limitBytes = 8L << 20)
    MemoryContext.withCurrent(memory) {
      val op = cycle(2000)
      try
        // All rows take 48 MB
        Iterator.continually(op.next()).takeWhile(_ != null).map(_.size).sum shouldBe 2000 * 2000
        memory.reservedBytes shouldBe 0L
        memory.peakBytes > 2000 * 12 shouldBe true
      finally
        op.close()
    }
  }

  test("should fail a search past the memory limit") {
    val memory = MemoryPool().newQuery(limitBytes = 256L << 10)
    MemoryContext.withCurrent(memory) {
      val op = cycle(50000)
      try intercept[WvletLangException](op.next()).statusCode shouldBe StatusCode.RESOURCE_EXHAUSTED
      finally op.close()
    }
  }

end ReachableOpTest

object ReachableOpTest:
  type Edge = (Option[Int], Option[Int])

  /** A directed graph of chains, trees, cycles, self loops, and NULL endpoints, in random order */
  def graph(rnd: Random): Seq[Edge] =
    val edges                          = Seq.newBuilder[Edge]
    var next                           = 0
    def nodes(k: Int): IndexedSeq[Int] =
      val ns = next until next + k
      next += k
      ns
    def edge(a: Int, b: Int): Unit = edges += ((Some(a), Some(b)))
    for _ <- 0 until 1 + rnd.nextInt(3) do
      // A chain, sometimes closed into a cycle
      val ns = rnd.shuffle(nodes(2 + rnd.nextInt(30)))
      ns.sliding(2).foreach(p => edge(p(0), p(1)))
      if rnd.nextBoolean() then
        edge(ns.last, ns.head)
    for _ <- 0 until rnd.nextInt(3) do
      // A tree: each node under a random earlier one
      val ns = nodes(2 + rnd.nextInt(30))
      (1 until ns.size).foreach(i => edge(ns(rnd.nextInt(i)), ns(i)))
    // Random links between everything so far, self loops, and NULL endpoints
    for _ <- 0 until rnd.nextInt(10) do
      edge(rnd.nextInt(next), rnd.nextInt(next))
    for _ <- 0 until rnd.nextInt(3) do
      val n = rnd.nextInt(next)
      edge(n, n)
    edges += ((None, Some(rnd.nextInt(next))))
    edges += ((Some(rnd.nextInt(next)), None))
    rnd.shuffle(edges.result())

  end graph

end ReachableOpTest
