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
import wvlet.lang.engine.expr.ColRef
import wvlet.lang.engine.vector.*
import wvlet.uni.test.UniTest

import scala.collection.mutable
import scala.util.Random

/**
  * Connected components of random graphs (chains, stars, hubs, self loops, NULL endpoints) equal a
  * naive closure, for integer and string keys, with union-find and with min-label propagation, with
  * node ids computed on one thread and in hash partitions
  */
class ConnectedComponentsOpTest extends UniTest:

  import ConnectedComponentsOpTest.*

  /** Runs each task when it is submitted, but partitions as if tasks ran four at a time */
  private object FourAtATime extends TaskRunner:
    def parallelism: Int                               = 4
    def submit[A](task: () => A): TaskRunner.Handle[A] = TaskRunner.Sequential.submit(task)

  /** The smallest node reachable from each node, by a search from every node */
  private def closure[K](edges: Seq[(K, K)])(using ord: Ordering[K]): Map[K, K] =
    val adj = mutable.Map.empty[K, List[K]]
    edges.foreach { (a, b) =>
      adj(a) = b :: adj.getOrElse(a, Nil)
      adj(b) = a :: adj.getOrElse(b, Nil)
    }
    adj
      .keys
      .map { n =>
        val seen  = mutable.Set(n)
        val stack = mutable.Stack(n)
        while stack.nonEmpty do
          adj(stack.pop()).foreach(m =>
            if seen.add(m) then
              stack.push(m)
          )
        n -> seen.min
      }
      .toMap

  /** Output rows of the operator over the edges, given in batches of `batchSize` rows */
  private def run(
      edges: Seq[(Any, Any)],
      ptype: PType,
      unionFind: Boolean,
      batchSize: Int,
      parallel: Boolean = false
  ): Seq[(Any, Any)] =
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
    val op = ConnectedComponentsOp(
      BatchesOp(schema, batches),
      ColRef(0, ptype, "src"),
      ColRef(1, ptype, "dst"),
      unionFind,
      Schema(IndexedSeq(Field("node", ptype), Field("component", ptype))),
      parallel,
      FourAtATime,
      minParallelRows = 0
    )
    try op.drain().flatMap(b => (0 until b.size).map(i => (b.column(0).get(i), b.column(1).get(i))))
    finally op.close()

  end run

  /** Check both algorithms against the closure, with keys `key(n)` of node number n */
  private def check[K](edges: Seq[Edge], ptype: PType, key: Int => K)(using ord: Ordering[K]) =
    val keyed    = edges.map((a, b) => (a.map(key).orNull, b.map(key).orNull))
    val expected = closure(
      edges.collect { case (Some(a), Some(b)) =>
        (key(a), key(b))
      }
    )
    for
      unionFind <- Seq(true, false)
      batchSize <- Seq(7, 1024)
      parallel  <- Seq(false, true)
    do
      val rows = run(keyed, ptype, unionFind, batchSize, parallel).map((n, c) =>
        (n.asInstanceOf[K], c)
      )
      // One row per node, in node order
      rows.map(_._1) shouldBe expected.keys.toSeq.sorted
      rows.toMap shouldBe expected

  test("should give each node the smallest node of its component, for integer keys") {
    for seed <- 0 until 50 do
      val rnd = Random(seed)
      // Sparse keys with negatives, so that key order differs from the order nodes appear in
      val ids = rnd.shuffle((0 until 2000).map(i => i * 7919L - 5000)).toIndexedSeq
      check(graph(rnd), PType.Int64, ids(_))
  }

  test("should give each node the smallest node of its component, for string keys") {
    for seed <- 0 until 30 do
      val rnd = Random(seed)
      val ids = rnd.shuffle((0 until 2000).map(i => s"id-${i * 31 % 2003}")).toIndexedSeq
      check(graph(rnd), PType.Str, ids(_))
  }

  test("should return no rows for edges without two endpoints") {
    run(Seq((null, 1L), (2L, null), (null, null)), PType.Int64, unionFind = true, 2) shouldBe Nil
    run(Nil, PType.Int64, unionFind = false, 2) shouldBe Nil
    run(Seq((null, 1L), (2L, null)), PType.Int64, unionFind = true, 1, parallel = true) shouldBe Nil
    run(Nil, PType.Int64, unionFind = true, 2, parallel = true) shouldBe Nil
  }

  test("should list an isolated node through its self edge") {
    for parallel <- Seq(false, true) do
      run(Seq((5L, 5L), (3L, 4L)), PType.Int64, unionFind = true, 1, parallel) shouldBe
        Seq((3L, 3L), (4L, 3L), (5L, 5L))
  }

  test("should count the graph in the query's memory and return it after the last batch") {
    val nodes  = 100000
    val schema = Schema(IndexedSeq(Field("src", PType.Int64), Field("dst", PType.Int64)))
    def chain(parallel: Boolean) = ConnectedComponentsOp(
      BatchesOp(
        schema,
        Seq(
          Batch(
            Array(
              LongVec(PType.Int64, Array.tabulate(nodes)(_.toLong), null),
              LongVec(PType.Int64, Array.tabulate(nodes)(_ + 1L), null)
            ),
            nodes
          )
        )
      ),
      ColRef(0, PType.Int64, "src"),
      ColRef(1, PType.Int64, "dst"),
      unionFind = true,
      Schema(IndexedSeq(Field("node", PType.Int64), Field("component", PType.Int64))),
      parallel,
      FourAtATime,
      minParallelRows = 0
    )
    for parallel <- Seq(false, true) do
      val memory = MemoryPool().newQuery()
      MemoryContext.withCurrent(memory) {
        val op = chain(parallel)
        op.drain().map(_.size).sum shouldBe nodes + 1
        // The edges, and the key, order, rank, and root of each node
        memory.peakBytes > nodes * 28L shouldBe true
        memory.reservedBytes shouldBe 0L
        op.close()
      }
      val small = MemoryPool().newQuery(limitBytes = 1L << 20)
      MemoryContext.withCurrent(small) {
        val op = chain(parallel)
        intercept[WvletLangException](op.drain()).statusCode shouldBe StatusCode.RESOURCE_EXHAUSTED
        op.close()
      }
  }

  test("should stop the union of a cancelled query") {
    val edges     = GraphBuild.Edges(Array(0), Array(1), 1)
    var completed = false
    val e         = intercept[WvletLangException] {
      QueryToken.asQuery { token =>
        token.cancel()
        ConnectedComponentsOp.unionFind(edges, 2)
        completed = true
      }
    }
    e.statusCode shouldBe StatusCode.QUERY_CANCELLED
    completed shouldBe false
  }

end ConnectedComponentsOpTest

object ConnectedComponentsOpTest:
  /** Edges over node numbers 0 until n; None is a NULL endpoint */
  type Edge = (Option[Int], Option[Int])

  /** A graph mixing the shapes that stress each algorithm, with edges in random order */
  def graph(rnd: Random): Seq[Edge] =
    val edges                          = Seq.newBuilder[Edge]
    var next                           = 0
    def nodes(k: Int): IndexedSeq[Int] =
      val ns = next until next + k
      next += k
      ns
    def edge(a: Int, b: Int): Unit =
      // Undirected: either direction
      if rnd.nextBoolean() then
        edges += ((Some(a), Some(b)))
      else
        edges += ((Some(b), Some(a)))
    for _ <- 0 until 1 + rnd.nextInt(4) do
      // A long chain, whose smallest node is anywhere along it
      val ns = rnd.shuffle(nodes(1 + rnd.nextInt(200)))
      ns.sliding(2)
        .foreach(p =>
          if p.size == 2 then
            edge(p(0), p(1))
        )
    for _ <- 0 until rnd.nextInt(4) do
      // A star
      val ns = nodes(2 + rnd.nextInt(30))
      ns.tail.foreach(edge(ns.head, _))
    for _ <- 0 until rnd.nextInt(3) do
      // A hub joining short chains
      val hub = nodes(1).head
      for _ <- 0 until 1 + rnd.nextInt(5) do
        val ns = nodes(1 + rnd.nextInt(5))
        edge(hub, ns.head)
        ns.sliding(2)
          .foreach(p =>
            if p.size == 2 then
              edge(p(0), p(1))
          )
    for n <- nodes(rnd.nextInt(10)) do
      // Isolated nodes, listed by self edges
      edges += ((Some(n), Some(n)))
    for _ <- 0 until rnd.nextInt(3) do
      // Random edges, which may join components or repeat edges
      if next > 1 then
        edge(rnd.nextInt(next), rnd.nextInt(next))
    for n <- nodes(rnd.nextInt(4)) do
      // NULL endpoints: these nodes appear in no output row
      if rnd.nextBoolean() then
        edges += ((Some(n), None))
      else
        edges += ((None, Some(n)))
    edges += ((None, None))
    rnd.shuffle(edges.result())

  end graph

end ConnectedComponentsOpTest
