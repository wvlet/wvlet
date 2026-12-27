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
package wvlet.lang.engine.expr

import wvlet.lang.engine.plan.TypeCasts
import wvlet.lang.engine.vector.*

/**
  * A cast to the integer type of `range`, evaluated by [[RowFn.eval]] over a whole vector
  * (`vector_integer_range`): integers held in the type of the range are the result themselves once
  * every row is known to be in the range
  */
case class IntegerRangeKernel(range: TypeCasts.IntegerRange, from: PType, tryCast: Boolean)
    extends (Array[Any] => Any):
  def apply(a: Array[Any]): Any = range.cast(a(0), from, tryCast)

  /** Whether `v` is the result: false also when a row is out of the range, or for other types */
  def holds(v: Vec): Boolean =
    v match
      case i: IntVec if i.ptype == PType.Int32 && range.ptype == PType.Int32 =>
        inRange(i.size, i.nulls, k => i.values(k).toLong)
      case l: LongVec if l.ptype == PType.Int64 && range.ptype == PType.Int64 =>
        inRange(l.size, l.nulls, k => l.values(k))
      case _ =>
        false

  private inline def inRange(n: Int, nulls: Array[Boolean], inline value: Int => Long): Boolean =
    val min = range.min.longValueExact
    val max = range.max.longValueExact
    var out = false
    var k   = 0
    while k < n do
      val x = value(k)
      out |= (x < min || x > max) && (nulls == null || !nulls(k))
      k += 1
    !out

end IntegerRangeKernel
