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

import java.util.concurrent.atomic.AtomicLong

/**
  * Merges the rows of one chunk of a spilling aggregation's input that share their keys, before the
  * chunk is written (`merge_spilled_partials`). The merged rows have the input's schema, and the
  * aggregation reads them as it would the rows they replace.
  */
final class SpilledPartials private (
    schema: Schema,
    keys: IndexedSeq[VExpr],
    aggs: IndexedSeq[AggCall],
    configure: HashAggOp => HashAggOp
):
  // The column of the groups that holds each input column
  private val positions =
    schema
      .types
      .indices
      .map { c =>
        val k = keys.indexWhere(SpilledPartials.columnOf(_) == c)
        if k >= 0 then
          k
        else
          keys.size + aggs.indexWhere(a => SpilledPartials.columnOf(a.args.head) == c)
      }
      .toArray

  private val groupSchema = Schema(
    (keys ++ aggs.map(_.args.head)).map(e => schema.fields(SpilledPartials.columnOf(e)))
  )

  /**
    * The merged rows of `batches`, which hold about `groups` keys, in the keys' first-seen order.
    * Reserves nothing: the groups take the place of the copies that the router has reserved for the
    * chunk, which hold twice as many rows or more
    */
  def merge(batches: IndexedSeq[Batch], groups: Int): IndexedSeq[Batch] =
    val merged =
      MemoryContext.withCurrent(MemoryContext.NoOp) {
        configure(
          HashAggOp(BatchesOp(schema, batches), keys, aggs, groupSchema, expectedGroups = groups)
        ).drain().map(b => Batch(positions.map(b.column), b.size)).toIndexedSeq
      }
    SpilledPartials
      .rowsMerged
      .addAndGet(batches.map(_.size.toLong).sum - merged.map(_.size.toLong).sum)
    merged

end SpilledPartials

object SpilledPartials:
  /** Rows that merging removed from spilled chunks (for tests and stats) */
  private[engine] val rowsMerged = AtomicLong(0L)

  /** Chunks of fewer rows aren't merged */
  final val MinRows = 1024

  /** The fraction of a chunk's rows with distinct keys above which it isn't merged */
  final val MaxRatio = 0.5

  private def columnOf(e: VExpr): Int =
    e match
      case c: ColRef =>
        c.index
      case _ =>
        -1

  /**
    * How to merge rows of `schema` for these keys and aggregates, or None unless each column is a
    * key or the argument of one sum, min, or max of the column's own type. Floating-point sums
    * don't qualify, since adding in another order can change them. `configure` sets the options of
    * the operator that merges
    */
  def of(
      schema: Schema,
      keys: IndexedSeq[VExpr],
      aggs: IndexedSeq[AggCall],
      configure: HashAggOp => HashAggOp = identity
  ): Option[SpilledPartials] =
    def mergeable(a: AggCall): Boolean =
      !a.distinct && a.filter.isEmpty && a.order.isEmpty && a.args.size == 1 && {
        val c = columnOf(a.args.head)
        c >= 0 && schema.types(c) == a.ptype && (
          a.name match
            case "min" | "max" =>
              true
            case "sum" =>
              a.ptype != PType.Float64
            case _ =>
              false
        )
      }
    val columns = keys.map(columnOf) ++ aggs.flatMap(_.args.headOption).map(columnOf)
    if aggs.forall(mergeable) && columns.distinct.size == columns.size &&
      columns.sorted == schema.types.indices
    then
      Some(SpilledPartials(schema, keys, aggs, configure))
    else
      None

  /**
    * About how many distinct values the key hashes in `hashes` have, from the share of a bitmap's
    * bits that they leave unset (linear counting)
    */
  def distinctHashes(hashes: IndexedSeq[Array[Int]]): Long =
    val rows = hashes.map(_.length.toLong).sum
    var bits = 64L
    while bits < rows && bits < (1L << 30) do
      bits <<= 1
    val mask  = (bits - 1).toInt
    val words = new Array[Long]((bits >>> 6).toInt)
    hashes.foreach { h =>
      var i = 0
      while i < h.length do
        val b = h(i) & mask
        words(b >>> 6) |= 1L << b
        i += 1
    }
    var set = 0L
    var w   = 0
    while w < words.length do
      set += java.lang.Long.bitCount(words(w))
      w += 1
    if set == bits then
      rows
    else
      math.min(rows, math.round(-bits * math.log((bits - set).toDouble / bits)))

end SpilledPartials
