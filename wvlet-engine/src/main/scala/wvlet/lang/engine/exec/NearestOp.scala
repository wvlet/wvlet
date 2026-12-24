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
import wvlet.lang.model.plan.NearestMetric

/**
  * What a nearest-neighbor search looks for
  *
  * @param query
  *   the query vector, or null, which is near nothing
  * @param k
  *   the number of rows to return
  */
case class NearestSpec(query: FlatDoubles, metric: NearestMetric, k: Long):
  /** The distances of `vectors` to the query, NULL for a NULL vector */
  def distances(vectors: Vec, n: Int): Vec =
    val queries = ObjVec(PType.ListT(PType.Float64), Array.fill[AnyRef](n)(query), null)
    metric match
      case NearestMetric.Cosine =>
        VectorDistance.CosineDistance.eval(vectors, queries, n)
      case NearestMetric.Euclidean =>
        VectorDistance.Euclidean.eval(vectors, queries, n)
      case NearestMetric.InnerProduct =>
        VectorDistance.InnerProduct.eval(vectors, queries, n) match
          case d: DoubleVec =>
            DoubleVec(d.values.map(-_), d.nulls)
          case other =>
            other

  def display: String =
    val dimensions =
      if query == null then
        "null"
      else
        s"${query.length} dimensions"
    s"k=${k}, ${metric.name}, ${dimensions}"

/**
  * The `spec.k` rows of `child` whose `vector` is nearest to the query, at the columns `keep`, with
  * their distances as the last column. Rows of equal distance are kept in input order, and the
  * result is in input order too: a stable sort by distance over it, or over the results of the
  * parts of a scan, gives the same rows as one over all of the input. It holds a few times k rows
  */
class NearestOp(
    val child: Operator,
    val spec: NearestSpec,
    val vector: VExpr,
    val keep: Array[Int],
    val parallel: Boolean,
    distance: Field
) extends Operator:
  val schema: Schema                   = Schema(keep.toIndexedSeq.map(child.schema(_)) :+ distance)
  override def children: Seq[Operator] = Seq(child)
  override protected def details       = s"(${spec.display})"

  /** The same search over another input with the same columns */
  def withChild(c: Operator): NearestOp = NearestOp(c, spec, vector, keep, parallel, distance)

  /** The same search, reading and returning other positions of its input */
  def withColumns(c: Operator, vector: VExpr, keep: Array[Int]): NearestOp = NearestOp(
    c,
    spec,
    vector,
    keep,
    parallel,
    distance
  )

  private val memory                  = MemoryContext.current.child()
  private var result: Iterator[Batch] = null

  protected def nextBatch(): Batch =
    if result == null then
      result = search()
    if result.hasNext then
      result.next()
    else
      result = Iterator.empty
      memory.release()
      null

  override def close(): Unit =
    memory.release()
    super.close()

  private def search(): Iterator[Batch] =
    // Without a query vector, no row is worth reading
    if spec.query == null then
      return Iterator.empty
    val k = math.min(spec.k, Int.MaxValue / 4).toInt
    // Candidates in input order. Once k rows are known, only rows nearer than the k-th are added
    var found = Vector.empty[Batch]
    var rows  = 0
    var bound = Double.NaN
    var full  = false

    def cut(): Unit =
      val all       = Batch.concat(schema, found)
      val distances = all.column(keep.length).asInstanceOf[DoubleVec].values
      val best      = NearestOp.smallest(distances, Array.range(0, all.size), k)
      val kept      =
        if best.length == all.size then
          all
        else
          all.gather(best, best.length)
      memory.release()
      memory.reserve(kept)
      found = Vector(kept)
      rows = kept.size
      if rows == k then
        full = true
        bound = best
          .iterator
          .map(distances(_))
          .reduce((a, b) =>
            if NearestOp.less(a, b) then
              b
            else
              a
          )

    var in = child.next()
    while in != null do
      val distances = spec.distances(vector.eval(in), in.size).asInstanceOf[DoubleVec]
      val near      = Array.newBuilder[Int]
      var i         = 0
      while i < in.size do
        if !distances.isNull(i) && (!full || NearestOp.less(distances.values(i), bound)) then
          near += i
        i += 1
      val best = NearestOp.smallest(distances.values, near.result(), k)
      if best.nonEmpty then
        val columns = keep.map(in.column(_).gather(best, best.length))
        val b       = Batch(columns :+ distances.gather(best, best.length), best.length)
        memory.reserve(b)
        found = found :+ b
        rows += b.size
        if rows >= 2L * k || (!full && rows >= k) then
          cut()
      in = child.next()
    if rows > k then
      cut()
    found.iterator

  end search

end NearestOp

object NearestOp:
  /** The order of distances: NaN, the distance to a zero vector, is after all others */
  private def less(a: Double, b: Double): Boolean = a < b || (b.isNaN && !a.isNaN)

  /** The k of `rows` (ascending) with the smallest values, the first of equal ones, ascending */
  private[exec] def smallest(values: Array[Double], rows: Array[Int], k: Int): Array[Int] =
    if rows.length <= k then
      rows
    else
      // A max-heap of the k best rows, by value and then row
      def before(a: Int, b: Int): Boolean =
        less(values(a), values(b)) || (!less(values(b), values(a)) && a < b)
      val heap                       = java.util.Arrays.copyOf(rows, k)
      def siftDown(start: Int): Unit =
        val x    = heap(start)
        var at   = start
        var c    = 2 * at + 1
        var done = false
        while !done && c < k do
          if c + 1 < k && before(heap(c), heap(c + 1)) then
            c += 1
          if before(x, heap(c)) then
            heap(at) = heap(c)
            at = c
            c = 2 * at + 1
          else
            done = true
        heap(at) = x
      var i = k / 2 - 1
      while i >= 0 do
        siftDown(i)
        i -= 1
      i = k
      while i < rows.length do
        if before(rows(i), heap(0)) then
          heap(0) = rows(i)
          siftDown(0)
        i += 1
      java.util.Arrays.sort(heap)
      heap

end NearestOp
