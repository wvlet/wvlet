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
package wvlet.lang.runner.cdpbench

import scala.collection.mutable

/**
  * What a capped baseline loses at one pass cap: the passes it ran, the edges its last pass still
  * added, the identity edges whose ends got different canonical ids, and the persons of the
  * fixpoint (its components) split across more than one canonical id
  */
case class CdpUnifyCapResult(
    cap: Int,
    passes: Int,
    lastUpdated: Long,
    unconvergedEdges: Long,
    splitPersons: Long
)

/**
  * The shape of a unification graph at its fixpoint: identifiers, identity edges (one direction
  * each), passes to the fixpoint, and component sizes
  */
case class CdpUnifyGraphStats(
    vertices: Long,
    edges: Long,
    passesToFixpoint: Int,
    components: Long,
    maxComponent: Int,
    p99Component: Int
)

/**
  * A model of the unification Flows (`spec/cdp-bench/unify/`) over generated rows, to report what a
  * pass cap loses at scales the pipeline doesn't run in tests. It follows the same rules: each
  * source row's leader is its first identifier by key priority, and a pass makes every follower
  * adopt the smallest of its leaders and their leaders. It reads every generated row, with no
  * erasure or acceptance by cutoff, so it models the graph after the last epoch of an erasure-free
  * run; the tiny tests check the Flows' own pass counts
  */
object CdpUnifyModel:
  type Graph = Map[String, Set[String]]

  private val prefix = Map(
    "customer_id"  -> "c:",
    "anonymous_id" -> "d:",
    "email"        -> "e:",
    "phone"        -> "p:"
  )

  /**
    * The (follower → leaders) graph of all rows, plus `hubs` dirty-data hubs: a device and a
    * placeholder email, each shared by `hubs` customers
    */
  def graph(
      rows: CdpRows,
      keyPriority: Seq[String] = CdpRun.defaultKeyPriority,
      hubs: Int = 0
  ): (Graph, Seq[(String, String)]) =
    val rank                                  = keyPriority.zipWithIndex.toMap
    val g                                     = mutable.HashMap.empty[String, mutable.Set[String]]
    val edges                                 = mutable.LinkedHashSet.empty[(String, String)]
    def row(ids: Seq[(String, String)]): Unit =
      val present = ids.filter(_._2 != null).map((t, v) => (rank(t), prefix(t) + v))
      if present.nonEmpty then
        val leader = present.min._2
        present.foreach((_, n) => g.getOrElseUpdate(n, mutable.Set.empty) += leader)
    rows
      .customers
      .foreach { c =>
        row(Seq("customer_id" -> c.customerId, "email" -> c.email, "phone" -> c.phone))
        if c.email != null then
          edges += s"c:${c.customerId}" -> s"e:${c.email}"
        if c.phone != null then
          edges += s"c:${c.customerId}" -> s"p:${c.phone}"
      }
    (rows.snapshot ++ rows.stream)
      .map(e => (e.customerId, e.anonymousId))
      .distinct
      .foreach { (c, d) =>
        row(Seq("customer_id" -> c, "anonymous_id" -> d))
        if c != null && d != null then
          edges += s"d:${d}" -> s"c:${c}"
      }
    rows
      .customers
      .take(hubs)
      .foreach { c =>
        row(Seq("customer_id" -> c.customerId, "anonymous_id" -> "hub-device"))
        row(Seq("customer_id" -> c.customerId, "email" -> "none@example.com"))
        edges += "d:hub-device"       -> s"c:${c.customerId}"
        edges += s"c:${c.customerId}" -> "e:none@example.com"
      }
    (g.view.mapValues(_.toSet).toMap, edges.toSeq)

  end graph

  /** One pass, and the number of (follower, leader) edges it added */
  def pass(g: Graph): (Graph, Long) =
    val next = mutable.HashMap.empty[String, mutable.Set[String]]
    g.foreach { (f, leaders) =>
      val adopted = (leaders ++ leaders.flatMap(l => g.getOrElse(l, Set.empty))).min
      next.getOrElseUpdate(f, mutable.Set.empty) += adopted
      leaders.foreach(l => next.getOrElseUpdate(l, mutable.Set.empty) += adopted)
    }
    val result = next.view.mapValues(_.toSet).toMap
    val added  = result.iterator.map((f, ls) => (ls -- g.getOrElse(f, Set.empty)).size.toLong).sum
    (result, added)

  /** Each identifier's canonical id: the smallest of its leaders */
  def lookup(g: Graph): Map[String, String] = g.view.mapValues(_.min).toMap

  /**
    * The lookup after each pass up to `cap` and the edges the pass added, stopping after a pass
    * that added none. Only lookups are kept, so large graphs fit in memory
    */
  def passes(g: Graph, cap: Int): Seq[(Map[String, String], Long)] =
    val out     = Seq.newBuilder[(Map[String, String], Long)]
    var current = g
    var n       = 0
    var done    = false
    while !done && n < cap do
      val (next, added) = pass(current)
      out += lookup(next) -> added
      current = next
      n += 1
      done = added == 0
    out.result()

  /** What a cap of 1 to `maxCap` passes loses against the fixpoint, and the graph's shape */
  def report(
      g: Graph,
      edges: Seq[(String, String)],
      maxCap: Int
  ): (CdpUnifyGraphStats, Seq[CdpUnifyCapResult]) =
    val all   = passes(g, Int.MaxValue)
    val fix   = all.last._1
    val sizes = fix.values.groupBy(identity).values.map(_.size).toSeq.sorted
    val stats = CdpUnifyGraphStats(
      vertices = g.size,
      edges = edges.size,
      passesToFixpoint = all.size,
      components = sizes.size,
      maxComponent = sizes.last,
      // Nearest rank, as the harness's state metrics compute it
      p99Component = sizes(math.ceil(sizes.size * 0.99).toInt - 1)
    )
    val caps = (1 to maxCap).map { cap =>
      val run = all.take(cap)
      val ids = run.last._1
      CdpUnifyCapResult(
        cap,
        run.size,
        run.last._2,
        edges.count((a, b) => ids(a) != ids(b)).toLong,
        fix.groupBy(_._2).values.count(c => c.keys.map(ids).toSet.size > 1).toLong
      )
    }
    (stats, caps)

  end report

end CdpUnifyModel
