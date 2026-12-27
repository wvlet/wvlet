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

import scala.collection.mutable

/**
  * Buffers each group's rows (values, then ORDER BY keys) and feeds them to `inner` sorted by the
  * keys when the result is read, for order-sensitive aggregates such as `array_agg(x ORDER BY y)`.
  * The sort is stable, so ties keep their input order
  */
final class OrderedAccumulator(inner: Accumulator, valueTypes: Seq[PType], order: Seq[SortDir])
    extends Accumulator:
  private val numValues = valueTypes.size
  private var rows      = new Array[mutable.ArrayBuffer[Array[Any]]](0)
  private var held      = 0L
  def ptype: PType      = inner.ptype

  override def heldBytes: Long = held + inner.heldBytes

  protected def grow(newCap: Int): Unit =
    inner.ensureGroups(newCap)
    rows = java.util.Arrays.copyOf(rows, newCap)

  def update(groups: Array[Int], n: Int, args: Array[Vec]): Unit =
    // A row's array, the buffer's reference to it, and its values
    held += n * (32L + 8L * args.length + MemoryContext.boxedRowBytes(args, n))
    var i = 0
    while i < n do
      val g = groups(i)
      if rows(g) == null then
        rows(g) = mutable.ArrayBuffer.empty[Array[Any]]
      rows(g) += Array.tabulate(args.length)(j => args(j).get(i))
      i += 1

  private val rowOrdering: Ordering[Array[Any]] =
    (x, y) =>
      var c = 0
      var k = 0
      while c == 0 && k < order.size do
        val d = order(k)
        val a = x(numValues + k)
        val b = y(numValues + k)
        c =
          if a == null && b == null then
            0
          else if a == null then
            if d.nullsFirst then
              -1
            else
              1
          else if b == null then
            if d.nullsFirst then
              1
            else
              -1
          else
            val r = ValueOps.compare(a, b)
            if d.ascending then
              r
            else
              -r
        k += 1
      c

  // Feed one group at a time and release its rows, so the sorted copy is never the whole input
  def result(numGroups: Int): Vec =
    var g = 0
    while g < numGroups && g < rows.length do
      val r = rows(g)
      if r != null then
        r.sortInPlace()(using rowOrdering)
        val n = r.size
        inner.update(
          Array.fill(n)(g),
          n,
          Array.tabulate(numValues)(j => Vec.fromValues(valueTypes(j), r.view.map(_(j)).toSeq))
        )
        rows(g) = null
      g += 1
    inner.result(numGroups)

end OrderedAccumulator

/** Feeds each distinct (group, argument values) once into the inner accumulator */
final class DistinctAccumulator(inner: Accumulator) extends Accumulator:
  private val seen                                               = mutable.HashSet.empty[Any]
  private var held                                               = 0L
  override def heldBytes: Long                                   = held + inner.heldBytes
  def ptype: PType                                               = inner.ptype
  protected def grow(newCap: Int): Unit                          = inner.ensureGroups(newCap)
  def update(groups: Array[Int], n: Int, args: Array[Vec]): Unit =
    val keep = new Array[Int](n)
    var k    = 0
    var i    = 0
    while i < n do
      val key: Any =
        if args.length == 1 then
          (groups(i), Doubles.boxedKey(args(0).get(i)))
        else
          (groups(i), args.toSeq.map(a => Doubles.boxedKey(a.get(i))))
      if seen.add(key) then
        keep(k) = i
        k += 1
      i += 1
    if k > 0 then
      val gs = new Array[Int](k)
      var j  = 0
      while j < k do
        gs(j) = groups(keep(j))
        j += 1
      val before = inner.heldBytes
      inner.update(gs, k, args.map(_.gather(keep, k)))
      // The values that the inner aggregate keeps too. string_agg keeps a copy of their text
      val shared =
        inner match
          case _: Aggregates.StringAgg =>
            0L
          case _ =>
            inner.heldBytes - before
      val values = k * MemoryContext.boxedRowBytes(args, n)
      held += k * DistinctAccumulator.EntryBytes + math.max(0L, values - shared)

  end update

  def result(numGroups: Int): Vec = inner.result(numGroups)

end DistinctAccumulator

object DistinctAccumulator:
  // A seen key around its values: the set's node and slot, the pair, and its boxed group id
  private val EntryBytes = 80L
