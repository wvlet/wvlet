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

import java.util.concurrent.atomic.AtomicLong

/**
  * A probe batch of a [[HashJoinOp]] whose pairs are being joined, and where to continue when they
  * take several output batches (`bound_hash_joins`): a row group of 100K rows joined with 1000
  * build rows per key has 100M pairs
  *
  * @param first
  *   the first build row of each probe row, -1 for none; this probe's own array
  * @param maxPairs
  *   the pairs to join at once; at least the batch's rows, unless [[HashJoinProbe.StepPairs]] is
  *   set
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
    HashJoinProbe.stepsTaken.incrementAndGet()

  /** Every pair is joined: only the unmatched probe rows are left */
  def stopAtEnd(): Unit =
    nextRow = probe.size
    HashJoinProbe.stepsTaken.incrementAndGet()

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

  /**
    * The pairs after which a batch is emitted, however many rows the probe batch has; 0 when unset.
    * For the verification modes, whose tables are too small for a second step otherwise
    */
  def StepPairs: Int = sys
    .props
    .get("wvlet.engine.joinStepPairs")
    .flatMap(_.toIntOption)
    .filter(_ > 0)
    .getOrElse(0)

  /** How often a probe batch was left to be continued in another step */
  val stepsTaken: AtomicLong = AtomicLong()
