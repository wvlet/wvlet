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

import scala.util.control.NonFatal

/**
  * Evaluation of a part that a guard needs on some rows only: a CASE branch or a later condition, a
  * later COALESCE argument, the right side of AND / OR. The part runs over the whole batch, and
  * only when that throws, again over the rows that need it, so that an error in a row the guard
  * excludes doesn't fail the query (`case when d <> 0 then n % d end`), as in DuckDB. The retry
  * throws when the error is in a needed row.
  */
private[engine] object Guarded:

  /**
    * `f(b)`, where only the rows with `needed(i)` matter (computed only after a failure). After a
    * retry, the other rows are NULL of `ptype`
    */
  inline def apply(b: Batch, ptype: PType, inline needed: Array[Boolean])(
      inline f: Batch => Vec
  ): Vec =
    if retrying.get()(0) > 0 then
      // Inside a retry, nested parts run on their needed rows directly, so that nested guards
      // retry once each instead of doubling the work at every level
      selected(b, ptype, needed, f)
    else
      try
        f(b)
      catch
        case NonFatal(err) =>
          val idx = b.maskPositions(needed)
          if idx == null then
            throw err
          val depth = retrying.get()
          depth(0) += 1
          try onRows(b, ptype, idx, f)
          finally depth(0) -= 1

  // The nesting depth of retries on this thread
  val retrying: ThreadLocal[Array[Int]] =
    new ThreadLocal[Array[Int]]:
      override def initialValue(): Array[Int] = Array(0)

  /** `f` over the rows of `needed`, NULL elsewhere */
  def selected(b: Batch, ptype: PType, needed: Array[Boolean], f: Batch => Vec): Vec =
    val idx = b.maskPositions(needed)
    if idx == null then
      f(b)
    else
      onRows(b, ptype, idx, f)

  /**
    * `f` over the rows at `idx`, scattered back to their positions, NULL elsewhere. A null from `f`
    * (a NULL literal CASE branch) stays null, as over the whole batch
    */
  def onRows(b: Batch, ptype: PType, idx: Array[Int], f: Batch => Vec): Vec =
    val n = b.size
    val k = idx.length
    if k == 0 then
      Vec.nullVec(ptype, n)
    else
      val v = f(b.take(idx, k))
      if v == null then
        return null
      // Row i reads row inv(i) of v, or NULL (-1)
      val inv = Vec.filledInts(n, -1)
      var j   = 0
      while j < k do
        inv(idx(j)) = j
        j += 1
      Batch(Array(v), k).gather(inv, n).column(0)

  /** The rows of a condition that are not `value` (TRUE or FALSE), counting NULL as not */
  def isNot(c: BoolVec, value: Boolean): Array[Boolean] =
    val n   = c.size
    val cv  = c.values
    val cn  = c.nulls
    val out = new Array[Boolean](n)
    var i   = 0
    while i < n do
      out(i) = (cn != null && cn(i)) || cv(i) != value
      i += 1
    out

  /** The rows whose entry of `chosen` is `k` */
  def rowsOf(chosen: Array[Int], k: Int): Array[Boolean] =
    val out = new Array[Boolean](chosen.length)
    var i   = 0
    while i < chosen.length do
      out(i) = chosen(i) == k
      i += 1
    out

end Guarded
