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

import wvlet.lang.engine.catalog.DataFileWriter
import wvlet.lang.engine.vector.*

import java.nio.file.Files
import java.nio.file.Path
import java.util.concurrent.Executors
import scala.collection.mutable
import scala.collection.mutable.ArrayBuffer
import scala.concurrent.Await
import scala.concurrent.ExecutionContext
import scala.concurrent.Future
import scala.concurrent.duration.Duration

/**
  * The identity graph of generated cdp-bench people, as `cdp_identity_nodes` and
  * `cdp_identity_edges` read it at the origin: typed keys (`c:`, `d:`, `e:`, `p:`) of the CRM
  * snapshot and the historical events, written as Parquet folders `nodes/` (one column `node`) and
  * `edges/` (`src`, `dst`, both directions of every link), with the components a union-find
  * computes in memory as the oracle.
  *
  * @param dir
  *   the folder holding `nodes/` and `edges/`
  * @param nodes
  *   every node, in string order
  * @param component
  *   for each node, the index in `nodes` of its component's smallest node
  * @param edgeRows
  *   rows of `edges/` (both directions)
  */
class CdpIdentityGraph(
    val dir: Path,
    val people: Long,
    val dirty: Boolean,
    val nodes: Array[String],
    val component: Array[Int],
    val edgeRows: Long
):
  private lazy val index: java.util.HashMap[String, Integer] =
    val m = java.util.HashMap[String, Integer](nodes.length * 2)
    var i = 0
    while i < nodes.length do
      m.put(nodes(i), i)
      i += 1
    m

  /** Sizes of the components, largest first */
  lazy val componentSizes: Array[Int] =
    val counts = mutable.HashMap.empty[Int, Int]
    component.foreach(c => counts(c) = counts.getOrElse(c, 0) + 1)
    counts.values.toArray.sorted(using Ordering.Int.reverse)

  /** The size of the component at quantile `q` of components ordered by size */
  def componentSizeAt(q: Double): Int =
    val s = componentSizes.reverse
    s(math.min(s.length - 1, math.floor(q * s.length).toInt))

  /** A short name for reports: people, and `dirty` with injected hubs */
  def label: String = CdpIdentityGraph.labelOf(people, dirty)

  /**
    * Check (node, component) rows against the oracle: one row per node, each with its component's
    * smallest node. Returns None when they match, else a description of the first mismatches
    */
  def mismatch(rows: Iterator[(String, String)]): Option[String] =
    val seen   = java.util.BitSet(nodes.length)
    var n      = 0L
    val errors = ArrayBuffer.empty[String]
    rows.foreach { (node, comp) =>
      n += 1
      val i = index.get(node)
      if i == null then
        if errors.size < 5 then
          errors += s"unknown node ${node}"
      else
        if seen.get(i) && errors.size < 5 then
          errors += s"node ${node} appears twice"
        seen.set(i)
        val expected = nodes(component(i))
        if expected != comp && errors.size < 5 then
          errors += s"node ${node}: component ${comp}, expected ${expected}"
    }
    if n != nodes.length && errors.size < 5 then
      errors += s"${n} rows, expected ${nodes.length}"
    Option.when(errors.nonEmpty)(errors.mkString("; "))

end CdpIdentityGraph

object CdpIdentityGraph:
  /** A device that the dirty variant links to 0.5% of customers (a shared kiosk or test device) */
  val HubDevice = "d:shared-kiosk"

  /** A placeholder email that the dirty variant gives another 0.5% of customers */
  val HubEmail = "e:noreply@placeholder.invalid"

  /** A short name for reports: people, and `dirty` with injected hubs */
  def labelOf(people: Long, dirty: Boolean): String =
    val p =
      if people >= 1_000_000 && people % 1_000_000 == 0 then
        s"${people / 1_000_000}M"
      else if people >= 1000 && people % 1000 == 0 then
        s"${people / 1000}K"
      else
        people.toString
    if dirty then
      s"${p}-dirty"
    else
      p

  private val nodeSchema = Schema(IndexedSeq(Field("node", PType.Str)))
  private val edgeSchema = Schema(IndexedSeq(Field("src", PType.Str), Field("dst", PType.Str)))

  // Undirected links of one block, and its nodes
  private case class BlockGraph(src: Array[String], dst: Array[String], nodes: Array[String])

  private def hubOf(customerId: String): Option[String] =
    (customerId.hashCode & 0x7fffffff) % 200 match
      case 0 =>
        Some(HubDevice)
      case 1 =>
        Some(HubEmail)
      case _ =>
        None

  private def blockGraph(gen: CdpGen, b: Int, dirty: Boolean): BlockGraph =
    val rows  = gen.block(b)
    val links = mutable.LinkedHashSet.empty[(String, String)]
    val nodes = mutable.HashSet.empty[String]
    rows
      .customers
      .foreach { c =>
        val cn = s"c:${c.customerId}"
        nodes += cn
        if c.email != null then
          nodes += s"e:${c.email}"
          links += cn -> s"e:${c.email}"
        if c.phone != null then
          nodes += s"p:${c.phone}"
          links += cn -> s"p:${c.phone}"
        if dirty then
          hubOf(c.customerId).foreach { h =>
            nodes += h
            links += cn -> h
          }
      }
    rows
      .snapshot
      .foreach { e =>
        if e.anonymousId != null then
          nodes += s"d:${e.anonymousId}"
        if e.customerId != null then
          nodes += s"c:${e.customerId}"
        if e.anonymousId != null && e.customerId != null then
          links += s"d:${e.anonymousId}" -> s"c:${e.customerId}"
      }
    BlockGraph(links.iterator.map(_._1).toArray, links.iterator.map(_._2).toArray, nodes.toArray)

  end blockGraph

  /**
    * Generate the graph of `people` people (seed 1) into `<root>/cdp-graph-<label>/`, replacing a
    * folder there, and compute its components
    */
  def generate(people: Long, dirty: Boolean, root: Path, log: String => Unit): CdpIdentityGraph =
    val params = CdpGenParams(people.toDouble / CdpGen.PeoplePerScaleFactor)
    val gen    = CdpGen(params)
    val dir    = root.resolve(s"cdp-graph-${labelOf(people, dirty)}").toAbsolutePath
    deleteTree(dir)
    Files.createDirectories(dir.resolve("edges"))
    Files.createDirectories(dir.resolve("nodes"))
    val t0                 = System.nanoTime()
    val pool               = Executors.newFixedThreadPool(Runtime.getRuntime.availableProcessors())
    given ExecutionContext = ExecutionContext.fromExecutor(pool)
    val blocks             =
      try
        val fs = (0 until params.blocks).map { b =>
          Future {
            val g = blockGraph(gen, b, dirty)
            // Both directions, as cdp_identity_edges concatenates them
            DataFileWriter.write(
              dir.resolve("edges").resolve(f"part-${b}%05d.parquet").toString,
              edgeSchema,
              Seq(
                Batch(
                  Array[Vec](StrVec(g.src ++ g.dst, null), StrVec(g.dst ++ g.src, null)),
                  2 * g.src.length
                )
              )
            )
            g
          }
        }
        Await.result(Future.sequence(fs), Duration.Inf)
      finally
        pool.shutdown()
    val nodeSet = java.util.HashSet[String]()
    blocks.foreach(_.nodes.foreach(nodeSet.add))
    val nodes = nodeSet.toArray(Array.empty[String])
    java.util.Arrays.sort(nodes.asInstanceOf[Array[Object]])
    val partRows = 100_000
    nodes
      .grouped(partRows)
      .zipWithIndex
      .foreach { (part, i) =>
        DataFileWriter.write(
          dir.resolve("nodes").resolve(f"part-${i}%05d.parquet").toString,
          nodeSchema,
          Seq(Batch(Array[Vec](StrVec(part, null)), part.length))
        )
      }
    val index = java.util.HashMap[String, Integer](nodes.length * 2)
    nodes.indices.foreach(i => index.put(nodes(i), i))
    // Union-find whose root is the smallest index, so the root names the component
    val parent            = Array.tabulate(nodes.length)(identity)
    def find(x: Int): Int =
      var a = x
      while parent(a) != a do
        parent(a) = parent(parent(a))
        a = parent(a)
      a
    var links = 0L
    blocks.foreach { g =>
      var i = 0
      while i < g.src.length do
        val a = find(index.get(g.src(i)))
        val b = find(index.get(g.dst(i)))
        if a < b then
          parent(b) = a
        else if b < a then
          parent(a) = b
        i += 1
      links += g.src.length
    }
    val component = Array.tabulate(nodes.length)(find)
    val g         = CdpIdentityGraph(dir, people, dirty, nodes, component, 2 * links)
    log(
      f"Generated graph ${g.label} at ${dir} in ${(System.nanoTime() - t0) / 1e9}%.1f s: ${nodes
          .length}%,d nodes, ${g.edgeRows}%,d edge rows, ${g.componentSizes.length}%,d components"
    )
    g

  end generate

  private[cdpbench] def deleteTree(p: Path): Unit =
    if Files.exists(p) then
      val files = Files.walk(p)
      try files.sorted(java.util.Comparator.reverseOrder()).forEach(Files.delete)
      finally files.close()

end CdpIdentityGraph
