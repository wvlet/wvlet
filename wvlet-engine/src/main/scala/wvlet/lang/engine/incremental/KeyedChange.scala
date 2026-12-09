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
package wvlet.lang.engine.incremental

import wvlet.lang.compiler.pipeline.MergeKind
import wvlet.lang.engine.vector.PType
import wvlet.lang.engine.vector.Schema
import wvlet.lang.engine.vector.ValueOps

import java.math.BigDecimal as JBigDecimal
import scala.collection.mutable

/**
  * The rows of keys an incremental model with a key-local operator (an aggregation or `distinct`)
  * changes, and the merge of an aggregation's stored rows with the aggregates of an insert-only
  * change. The Lean model is `formal/WvletFormal/Incremental/Aggregate.lean`
  */
object KeyedChange:

  /**
    * The key of a row, the values at `positions`, compared by value: integers of any width as
    * longs, and decimals without trailing zeros
    */
  def keyOf(row: ZSet.Row, positions: Seq[Int]): ZSet.Row = ZSet.keyOf(
    positions.map(i => normalize(row(i))).toIndexedSeq
  )

  private def normalize(v: Any): Any =
    v match
      case i: Int =>
        i.toLong
      case d: JBigDecimal =>
        d.stripTrailingZeros()
      case other =>
        other

  /** The rows whose key is one of `keys` */
  def ofKeys(rows: Seq[ZSet.Row], positions: Seq[Int], keys: Set[ZSet.Row]): Seq[ZSet.Row] = rows
    .filter(r => keys.contains(keyOf(r, positions)))

  /** The distinct keys of rows, in first-seen order */
  def keysOf(rows: Seq[ZSet.Row], positions: Seq[Int]): Seq[ZSet.Row] =
    rows.map(r => keyOf(r, positions)).distinct

  /**
    * Whether each column of `schema` merges as `kinds` says: sums over integers and decimals, as a
    * sum over doubles depends on the order it adds, and min and max over numbers other than doubles,
    * dates, timestamps, and booleans
    */
  def merges(schema: Schema, kinds: Seq[MergeKind]): Boolean =
    schema.size == kinds.size &&
      kinds
        .zipWithIndex
        .forall { (k, i) =>
          (k, schema(i).ptype) match
            case (MergeKind.Key, _) =>
              true
            case (MergeKind.Sum, PType.Int32 | PType.Int64 | _: PType.Decimal) =>
              true
            case (
                  MergeKind.Min | MergeKind.Max,
                  PType.Int32 | PType.Int64 | _: PType.Decimal | PType.Date | PType.Timestamp |
                  PType.TimestampTz | PType.Bool
                ) =>
              true
            case _ =>
              false
        }

  /**
    * The rows of the keys of `partials`: each key's stored row (in `stored`, if any) merged with
    * every partial row of that key, column by column as `kinds` says
    */
  def merge(kinds: Seq[MergeKind], stored: Seq[ZSet.Row], partials: Seq[ZSet.Row]): Seq[ZSet.Row] =
    val positions = kinds
      .zipWithIndex
      .collect { case (MergeKind.Key, i) =>
        i
      }
    val storedOf = stored.map(r => keyOf(r, positions) -> r).toMap
    val merged   = mutable.LinkedHashMap.empty[ZSet.Row, ZSet.Row]
    partials.foreach { p =>
      val k = keyOf(p, positions)
      merged(k) =
        merged.get(k).orElse(storedOf.get(k)) match
          case Some(acc) =>
            IndexedSeq.tabulate(kinds.size)(i => mergeValue(kinds(i), acc(i), p(i)))
          case None =>
            p
    }
    merged.values.toSeq

  private def mergeValue(kind: MergeKind, a: Any, b: Any): Any =
    if a == null then
      b
    else if b == null then
      a
    else
      kind match
        case MergeKind.Key =>
          a
        case MergeKind.Sum =>
          (a, b) match
            case (x: Int, y: Int) =>
              Math.addExact(x, y)
            case (x: Long, y: Long) =>
              Math.addExact(x, y)
            case (x: JBigDecimal, _) =>
              x.add(ValueOps.toBigDecimal(b))
            case (_, y: JBigDecimal) =>
              ValueOps.toBigDecimal(a).add(y)
            case _ =>
              Math.addExact(ValueOps.toLong(a), ValueOps.toLong(b))
        case MergeKind.Min =>
          if ValueOps.compare(b, a) < 0 then
            b
          else
            a
        case MergeKind.Max =>
          if ValueOps.compare(b, a) > 0 then
            b
          else
            a

end KeyedChange
