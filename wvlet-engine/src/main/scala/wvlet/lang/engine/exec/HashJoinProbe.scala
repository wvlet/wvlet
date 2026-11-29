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

import wvlet.lang.engine.vector.Batch

/**
  * A probe batch of a [[HashJoinOp]] whose pairs are being joined, and where to continue when they
  * take several output batches (`bound_hash_joins`): a row group of 100K rows joined with 1000
  * build rows per key has 100M pairs
  *
  * @param first
  *   the first build row of each probe row, -1 for none; this probe's own array
  * @param maxPairs
  *   the pairs to join at once; at least the batch's rows
  */
private[exec] final class HashJoinProbe(val probe: Batch, val first: Array[Int], val maxPairs: Int):
  // The next probe row to join
  private var nextRow = 0
  // The probe rows that matched, for the kinds that emit the others or each row once
  private var matched: Array[Boolean] = null

  def row: Int = nextRow

  /** Continue with the probe row i, at the build row `next` of its chain */
  def stopAt(i: Int, next: Int): Unit =
    nextRow = i
    first(i) = next

  /** Every pair is joined: only the unmatched probe rows are left */
  def stopAtEnd(): Unit = nextRow = probe.size

  /** The size to grow the pair arrays to when `size` pairs filled them */
  def grownSize(size: Int): Int = math.min(math.max(16L, size * 2L), maxPairs.toLong).toInt

  /** Mark the probe rows of pairs as matched; returns the marks of every pair so far */
  def markMatched(rows: Array[Int]): Array[Boolean] =
    if matched == null then
      matched = new Array[Boolean](probe.size)
    var j = 0
    while j < rows.length do
      matched(rows(j)) = true
      j += 1
    matched

end HashJoinProbe

private[exec] object HashJoinProbe:
  /** The pairs after which a batch is emitted, unless the probe batch has more rows */
  val OutputRows: Int = 1 << 18
