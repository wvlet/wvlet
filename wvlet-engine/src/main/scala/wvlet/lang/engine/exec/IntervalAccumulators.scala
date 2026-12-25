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
  * The field sums of each group's intervals, or NULL for a group without one. Only the partial step
  * of a parallel avg uses it: DuckDB has no sum of intervals
  */
final class IntervalSum extends Accumulator:
  private var sums: Array[Interval] = new Array[Interval](0)
  def ptype: PType                  = PType.IntervalT

  protected def grow(newCap: Int): Unit = sums = java.util.Arrays.copyOf(sums, newCap)

  def update(groups: Array[Int], n: Int, args: Array[Vec]): Unit =
    val v = args(0)
    var i = 0
    while i < n do
      val x = v.get(i)
      if x != null then
        val g = groups(i)
        val s = sums(g)
        sums(g) =
          if s == null then
            x.asInstanceOf[Interval]
          else
            s.plus(x.asInstanceOf[Interval])
      i += 1

  def result(numGroups: Int): Vec = Vec.fromValues(PType.IntervalT, sums.take(numGroups).toSeq)

end IntervalSum

/** avg of intervals: field sums divided as DuckDB's avg does ([[Interval.average]]) */
final class IntervalAvg extends Accumulator:
  private val sum                 = IntervalSum()
  private var counts: Array[Long] = new Array[Long](0)
  def ptype: PType                = PType.IntervalT

  protected def grow(newCap: Int): Unit =
    sum.ensureGroups(newCap)
    counts = java.util.Arrays.copyOf(counts, newCap)

  def update(groups: Array[Int], n: Int, args: Array[Vec]): Unit =
    sum.update(groups, n, args)
    val v = args(0)
    var i = 0
    while i < n do
      if !v.isNull(i) then
        counts(groups(i)) += 1
      i += 1

  def result(numGroups: Int): Vec =
    val sums = sum.result(numGroups)
    Vec.fromValues(
      PType.IntervalT,
      (0 until numGroups).map(g =>
        if counts(g) == 0 then
          null
        else
          Interval.average(sums.get(g).asInstanceOf[Interval], counts(g))
      )
    )

end IntervalAvg
