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
import wvlet.lang.engine.vector.*

/** The window functions whose integer arguments are read per row. A NULL argument gives NULL */
object WindowArguments:

  /** The integer at row i, or `ifNull` */
  def integerAt(v: Vec, i: Int, ifNull: Long): Long =
    if v.isNull(i) then
      ifNull
    else
      v match
        case x: IntVec =>
          x.values(i)
        case x: LongVec =>
          x.values(i)
        case _ =>
          ValueOps.toLong(v.get(i))

  /** lag and lead over the rows of one sorted partition. `args`: value, offset, and default */
  def shift(out: WindowOp.OutColumn, args: Array[Vec], rows: Array[Int], backward: Boolean): Unit =
    val size = rows.length
    var k    = 0
    while k < size do
      val row = rows(k)
      if args.length > 1 && args(1).isNull(row) then
        out.setNull(row)
      else
        val offset =
          if args.length > 1 then
            integerAt(args(1), row, 0)
          else
            1L
        val j =
          if offset > size || offset < -size then
            // Beyond the partition, and possibly beyond an Int
            -1
          else if backward then
            k - offset.toInt
          else
            k + offset.toInt
        if j >= 0 && j < size then
          out.copyFrom(row, args(0), rows(j))
        else if args.length > 2 then
          out.copyFrom(row, args(2), row)
        else
          out.setNull(row)
      k += 1
    end while

  end shift

  /** ntile over the rows of one sorted partition */
  def ntile(out: WindowOp.OutColumn, buckets: Vec, rows: Array[Int]): Unit =
    val size = rows.length
    var k    = 0
    while k < size do
      if buckets.isNull(rows(k)) then
        out.setNull(rows(k))
      else
        val n = integerAt(buckets, rows(k), 0)
        if n <= 0 then
          throw StatusCode
            .INVALID_ARGUMENT
            .newException("The argument of ntile must be greater than zero")
        val base  = size / n
        val extra = size % n
        // The first `extra` buckets have one more row
        val first  = extra * (base + 1)
        val bucket =
          if k < first then
            k / (base + 1)
          else
            extra + (k - first) / math.max(1L, base)
        out.setLong(rows(k), bucket + 1)
      k += 1

end WindowArguments
