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

import wvlet.lang.engine.vector.Batch
import wvlet.lang.engine.vector.Schema
import wvlet.lang.engine.vector.VecBuilder

import scala.collection.mutable

/**
  * Z-sets of rows (DBSP): rows with integer weights, the changes of an incremental model. A row is
  * compared by value, column by column, with NULL equal to NULL, so that a delete matches the whole
  * row it removes. The Lean model is `formal/WvletFormal/Incremental/ZSet.lean`
  */
object ZSet:

  /** A row as a key compared by value */
  type Row = IndexedSeq[Any]

  /** The rows of `batches`, each a value per column */
  def rowsOf(batches: Seq[Batch]): Iterator[Row] = batches
    .iterator
    .flatMap { b =>
      Iterator.tabulate(b.size)(r => IndexedSeq.tabulate(b.columns.length)(b.column(_).get(r)))
    }

  /** Rows as one batch of `schema` */
  def batchOf(schema: Schema, rows: Seq[Row]): Batch =
    val cols =
      Array.tabulate(schema.size) { c =>
        val b = VecBuilder(schema(c).ptype, rows.size)
        rows.foreach(r => b.add(r(c)))
        b.result()
      }
    Batch(cols, rows.size)

  /** The row with its values made comparable: arrays and nested values by content, NaN equal NaN */
  def keyOf(row: Row): Row = row.map(valueKey)

  private case object NaNKey

  /** A value made comparable, as [[keyOf]] does for each value of a row */
  private[engine] def valueKey(v: Any): Any =
    v match
      case d: Double if d.isNaN =>
        NaNKey
      case f: Float if f.isNaN =>
        NaNKey
      case a: Array[?] =>
        a.toIndexedSeq.map(valueKey)
      case s: Seq[?] =>
        s.map(valueKey)
      case m: Map[?, ?] =>
        m.map((k, x) => valueKey(k) -> valueKey(x))
      case other =>
        other

  /**
    * The net weight of each row of `plus` (+1 per copy) and `minus` (−1 per copy) whose weight
    * isn't zero, once per row in first-seen order: the change after cancelling the copies both
    * sides share. Rows match by value ([[keyOf]]); each keeps the values of its first copy
    */
  def consolidate(plus: Iterator[Row], minus: Iterator[Row]): Seq[(Row, Long)] =
    val weights                    = mutable.LinkedHashMap.empty[Row, (Row, Long)]
    def add(r: Row, w: Long): Unit =
      val k = keyOf(r)
      weights(k) = weights.get(k).fold((r, w))((first, n) => (first, n + w))
    plus.foreach(add(_, 1))
    minus.foreach(add(_, -1))
    weights.valuesIterator.filter(_._2 != 0).toSeq

  /** Each row repeated as many times as its weight's absolute value */
  def copiesOf(rows: Seq[(Row, Long)]): Seq[Row] = rows.flatMap((r, w) =>
    Iterator.fill(w.abs.toInt)(r)
  )

  /**
    * The rows of one transaction's consolidated change labeled as `changes` returns them: its
    * deleted rows, then its inserted rows, with a key that has exactly one deleted and one inserted
    * row an update (`update_before`, `update_after`). Without `key`, nothing pairs. Keys match by
    * value, NULL equal to NULL (`pairByKey` in `ZSet.lean`)
    */
  def pairByKey(change: Seq[(Row, Long)], key: Option[Row => Row]): Seq[(Row, String)] =
    val dels = copiesOf(change.filter(_._2 < 0))
    val ins  = copiesOf(change.filter(_._2 > 0))
    key match
      case None =>
        dels.map(_ -> "delete") ++ ins.map(_ -> "insert")
      case Some(k) =>
        def counts(rows: Seq[Row]): Map[Row, Int] =
          rows.groupMapReduce(r => keyOf(k(r)))(_ => 1)(_ + _)
        val (d, i)                  = (counts(dels), counts(ins))
        def paired(r: Row): Boolean =
          val c = keyOf(k(r))
          d.getOrElse(c, 0) == 1 && i.getOrElse(c, 0) == 1
        dels.map(r =>
          r -> (
            if paired(r) then
              "update_before"
            else
              "delete"
          )
        ) ++
          ins.map(r =>
            r -> (
              if paired(r) then
                "update_after"
              else
                "insert"
            )
          )

  /**
    * The labeled rows of [[pairByKey]] with each `update_after` row moved right after the
    * `update_before` row of its key, so that a consumer pairs an update without knowing the key.
    * Only the order changes
    */
  def updatesAdjacent(labeled: Seq[(Row, String)], key: Row => Row): Seq[(Row, String)] =
    val after =
      labeled
        .collect { case (r, "update_after") =>
          keyOf(key(r)) -> r
        }
        .toMap
    labeled.flatMap {
      case (r, "update_before") =>
        Seq(r -> "update_before") ++ after.get(keyOf(key(r))).map(_ -> "update_after")
      case (_, "update_after") =>
        Nil
      case other =>
        Seq(other)
    }

end ZSet

/**
  * Deletes of a Z-set's negative rows by whole-row match: each row removes as many copies as its
  * weight from the files it is applied to, in the order they are given
  *
  * @param deletes
  *   Each row and the number of its copies to delete
  */
class RowDeletes(deletes: Seq[(ZSet.Row, Long)]):
  private val pending = mutable.LinkedHashMap.empty[ZSet.Row, Long]
  deletes.foreach { (r, n) =>
    if n > 0 then
      val k = ZSet.keyOf(r)
      pending(k) = pending.getOrElse(k, 0L) + n
  }

  /** Whether every delete found its rows */
  def isDone: Boolean = pending.isEmpty

  /** The rows and copies that no file held yet */
  def remaining: Seq[(ZSet.Row, Long)] = pending.toSeq

  /**
    * The positions of the rows of one file that stay after deleting the pending copies, or None
    * when the file holds no row to delete
    */
  def deleteFrom(rows: IndexedSeq[ZSet.Row]): Option[IndexedSeq[Int]] =
    if pending.isEmpty then
      None
    else
      val kept    = IndexedSeq.newBuilder[Int]
      var removed = false
      var i       = 0
      while i < rows.size do
        val row = ZSet.keyOf(rows(i))
        pending.get(row) match
          case Some(n) =>
            removed = true
            if n == 1 then
              pending.remove(row)
            else
              pending(row) = n - 1
          case None =>
            kept += i
        i += 1
      Option.when(removed)(kept.result())

end RowDeletes

/**
  * The file diff of a table between two versions: the files the older version had and the newer one
  * retired, and the files the newer one added. Files are told apart by id; a file never changes
  * once written, so the kept files hold the same rows at both versions
  *
  * @param retired
  *   Files of the older version that the newer one doesn't have: their rows are deletes
  * @param added
  *   Files of the newer version that the older one didn't have: their rows are inserts
  */
case class FileDiff[F](retired: Seq[F], added: Seq[F]):
  def isEmpty: Boolean = retired.isEmpty && added.isEmpty

object FileDiff:
  /** The diff of the files of two versions, each a file id and the file */
  def of[K, F](before: Seq[(K, F)], after: Seq[(K, F)]): FileDiff[F] =
    val beforeIds = before.map(_._1).toSet
    val afterIds  = after.map(_._1).toSet
    FileDiff(
      before.collect {
        case (id, f) if !afterIds.contains(id) =>
          f
      },
      after.collect {
        case (id, f) if !beforeIds.contains(id) =>
          f
      }
    )

end FileDiff
