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

import wvlet.lang.engine.vector.*

import scala.util.Random

/** Random input columns for tests that compare two evaluators of an expression */
object RandomColumns:
  /** Small values without zero, so that most divisions succeed */
  private def nonZero(rnd: Random): Int = (rnd.nextInt(20) + 1) * (rnd.nextInt(2) * 2 - 1)

  /** Which of `n` rows are NULL, or null when none is */
  def nullsOf(n: Int, rnd: Random): Array[Boolean] =
    if rnd.nextBoolean() then
      Array.fill(n)(rnd.nextInt(7) == 0)
    else
      null

  /**
    * A column of small values, with a few edge cases when `edge` is set. NULL slots hold 0, which
    * divides by zero unless the NULL is skipped
    */
  def column(t: PType, edge: Boolean, n: Int, rnd: Random): Vec =
    val nulls                 = nullsOf(n, rnd)
    def zero(i: Int): Boolean = nulls != null && nulls(i)
    t match
      case PType.Int32 =>
        val edges = Array(Int.MinValue, Int.MaxValue, 0, -1, 1, 46341)
        IntVec(
          PType.Int32,
          Array.tabulate(n)(i =>
            if zero(i) then
              0
            else if edge && rnd.nextInt(300) == 0 then
              edges(rnd.nextInt(edges.length))
            else
              nonZero(rnd)
          ),
          nulls
        )
      case PType.Int64 =>
        val edges = Array(Long.MinValue, Long.MaxValue, 0L, -1L, 3037000500L)
        LongVec(
          PType.Int64,
          Array.tabulate(n)(i =>
            if zero(i) then
              0L
            else if edge && rnd.nextInt(300) == 0 then
              edges(rnd.nextInt(edges.length))
            else
              nonZero(rnd).toLong
          ),
          nulls
        )
      case PType.Float64 =>
        val edges = Array(Double.NaN, Double.PositiveInfinity, -0.0, 0.0, 3e9, -3e19, 2.5, -2.5)
        DoubleVec(
          Array.tabulate(n)(i =>
            if zero(i) then
              0.0
            else if edge && rnd.nextInt(200) == 0 then
              edges(rnd.nextInt(edges.length))
            else
              (rnd.nextInt(401) - 200) / 8.0
          ),
          nulls
        )
      case PType.Bool =>
        BoolVec(Array.fill(n)(rnd.nextBoolean()), nulls)
      case _ =>
        StrVec(
          Array.tabulate(n)(i =>
            if zero(i) then
              null
            else if rnd.nextInt(3) == 0 then
              "x"
            else
              (rnd.nextInt(41) - 20).toString
          ),
          nulls
        )
    end match

  end column

end RandomColumns
