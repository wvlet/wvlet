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

import wvlet.lang.engine.vector.*

/**
  * The first `limit` rows of `child` by `keys`, in input order, for a [[SortOp]] with this limit
  * above. Of rows with equal keys the first ones are kept, and the sort is stable, so sorting these
  * rows, or those of the parts of a scan one after the other, gives the same rows as sorting all of
  * the input. It holds a few times `limit` rows, and gathers only rows that sort before the last
  * one it would keep
  */
class TopRowsOp(val child: Operator, val keys: Seq[SortKey], val limit: Int) extends Operator:
  def schema: Schema                   = child.schema
  override def children: Seq[Operator] = Seq(child)
  override def name: String            = "TopRows"
  override protected def details       = s"(${keys.map(_.display).mkString(", ")}, limit=${limit})"

  /** The same step over another input with the same columns */
  def withChild(c: Operator): TopRowsOp = TopRowsOp(c, keys, limit)

  private val memory                  = MemoryContext.current.child()
  private val ascending               = keys.map(_.ascending).toArray
  private val nullsFirst              = keys.map(_.nullsFirst).toArray
  private var result: Iterator[Batch] = null

  protected def nextBatch(): Batch =
    if result == null then
      result = topRows()
    if result.hasNext then
      result.next()
    else
      result = Iterator.empty
      memory.release()
      null

  override def close(): Unit =
    memory.release()
    super.close()

  private def keysOf(b: Batch): Array[Vec] = keys.map(_.expr.eval(b)).toArray

  private def topRows(): Iterator[Batch] =
    var found = Vector.empty[Batch]
    var rows  = 0
    // The keys of the last of the best `limit` rows so far, once there are that many
    var bound: Array[Vec] = null

    def cut(): Unit =
      val all  = Batch.concat(schema, found)
      val vecs = keysOf(all)
      val best = SortOp.sortRange(SortOp.comparator(vecs, keys), 0, all.size, limit)
      if best.length == limit then
        val last = Array(best(limit - 1))
        bound = vecs.map(_.gather(last, 1))
      java.util.Arrays.sort(best)
      val kept =
        if best.length == all.size then
          all
        else
          all.gather(best, best.length)
      memory.release()
      memory.reserve(kept)
      found = Vector(kept)
      rows = kept.size

    var in = child.next()
    while in != null do
      val best = TopRowsOp.candidates(keysOf(in), in.size, bound, this)
      if best.length > 0 then
        val b =
          if best.length == in.size then
            in.compact()
          else
            in.gather(best, best.length)
        memory.reserve(b)
        found = found :+ b
        rows += b.size
        if rows >= 2L * limit || (bound == null && rows >= limit) then
          cut()
      in = child.next()
    if rows > limit then
      cut()
    found.iterator

  end topRows

end TopRowsOp

object TopRowsOp:
  /** Past this limit, the parts of a scan would return most of their rows */
  val MaxLimit: Int = Batch.DefaultSize

  /**
    * The rows (ascending) of the first `n` that can be among the first `op.limit`: those that sort
    * before `bound`, if there is one, cut to `op.limit`
    */
  private def candidates(vecs: Array[Vec], n: Int, bound: Array[Vec], op: TopRowsOp): Array[Int] =
    val rows =
      if bound == null then
        Array.range(0, n)
      else
        val before = Array.newBuilder[Int]
        var i      = 0
        while i < n do
          if SortSpill.compareAcross(vecs, i, bound, 0, op.ascending, op.nullsFirst) < 0 then
            before += i
          i += 1
        before.result()
    if rows.length <= op.limit then
      rows
    else
      val all      = SortOp.comparator(vecs, op.keys)
      val selected =
        new SortOp.RowComparator:
          def compareRows(i: Int, j: Int): Int = all.compareRows(rows(i), rows(j))
      val best = SortOp.sortRange(selected, 0, rows.length, op.limit).map(rows(_))
      java.util.Arrays.sort(best)
      best

end TopRowsOp
