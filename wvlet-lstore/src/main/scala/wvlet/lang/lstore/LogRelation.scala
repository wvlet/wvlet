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
package wvlet.lang.lstore

import scala.collection.immutable.TreeMap

/**
  * A version of a row: visible to a read at N when `addedSeq <= N < removedSeq`. An open version
  * has `removedSeq = Long.MaxValue`
  */
case class RowVersion[R](addedSeq: Long, removedSeq: Long, row: R):
  def visibleAt(seq: Long): Boolean = addedSeq <= seq && seq < removedSeq
  def isOpen: Boolean               = removedSeq == Long.MaxValue

/** A relation read at one seq */
trait RelationView[K, R]:
  def lookup(key: K): Option[R]

  /** Visible rows in key order */
  def scan(): Iterator[(K, R)]

  /** Visible rows with a key at or after `key`, in key order */
  def scanFrom(key: K): Iterator[(K, R)]

  /**
    * Visible rows with a key at or after `key` while `p` holds for the key, in key order. Unlike
    * `scanFrom(key).takeWhile`, it stops at the first key outside the range, visible or not
    */
  def scanWhile(key: K)(p: K => Boolean): Iterator[(K, R)]

/**
  * A relation of the log store: rows with a key, each version carrying the seq that added it and
  * the seq that removed it, so a read at any applied seq sees the rows as of that seq.
  *
  * One writer (the [[LogState]] applier) changes it; readers take no lock and see a consistent
  * snapshot.
  */
class LogRelation[K, R](val name: String)(using ord: Ordering[K]):
  @volatile
  private var rows = TreeMap.empty[K, Vector[RowVersion[R]]]

  /** Rows visible at `seq` */
  def at(seq: Long): RelationView[K, R] =
    val snapshot = rows
    new RelationView[K, R]:
      override def lookup(key: K): Option[R] = snapshot
        .get(key)
        .flatMap(versionAt(_, seq))
        .map(_.row)

      override def scan(): Iterator[(K, R)] = snapshot
        .iterator
        .flatMap((k, vs) => versionAt(vs, seq).map(v => k -> v.row))

      override def scanFrom(key: K): Iterator[(K, R)] = snapshot
        .iteratorFrom(key)
        .flatMap((k, vs) => versionAt(vs, seq).map(v => k -> v.row))

      override def scanWhile(key: K)(p: K => Boolean): Iterator[(K, R)] = snapshot
        .iteratorFrom(key)
        .takeWhile((k, _) => p(k))
        .flatMap((k, vs) => versionAt(vs, seq).map(v => k -> v.row))

  /** The last key visible at `seq`, in key order, with its row */
  def lastAt(seq: Long): Option[(K, R)] =
    val snapshot = rows
    Iterator
      .iterate(snapshot.lastOption)(_.flatMap((k, _) => snapshot.maxBefore(k)))
      .takeWhile(_.isDefined)
      .flatten
      .flatMap((k, vs) => versionAt(vs, seq).map(v => k -> v.row))
      .nextOption()

  /** Every version of `key`, oldest first */
  def versions(key: K): Seq[RowVersion[R]] = rows.getOrElse(key, Vector.empty)

  /** Every key with all its versions, in key order */
  def entries: Iterator[(K, Seq[RowVersion[R]])] = rows.iterator

  /** Keys from `key` on with all their versions, in key order */
  def entriesFrom(key: K): Iterator[(K, Seq[RowVersion[R]])] = rows.iteratorFrom(key)

  /**
    * Replaces the row of every version of the keys `f` returns a new row for, keeping the versions'
    * seqs. Only for a row that reads the same in another form; the caller excludes appliers
    */
  private[lang] def replaceRows(f: (K, R) => Option[R]): Unit =
    rows = rows.transform((k, vs) => vs.map(v => f(k, v.row).fold(v)(r => v.copy(row = r))))

  /**
    * Replaces every row with `entries`, each key's versions oldest first, as a root holds them.
    * Only before the first batch is applied
    */
  private[lang] def load(entries: Iterable[(K, Seq[RowVersion[R]])]): Unit =
    rows = TreeMap.from(entries.iterator.filter(_._2.nonEmpty).map((k, vs) => k -> vs.toVector))

  /** Replaces the row of `key` from `seq` on. Only the log's applier writes a relation */
  private[lang] def upsert(key: K, row: R, seq: Long): Unit =
    val closed = close(rows.getOrElse(key, Vector.empty), seq)
    rows = rows.updated(key, closed :+ RowVersion(seq, Long.MaxValue, row))

  /** Removes the row of `key` from `seq` on; a no-op when there is none */
  private[lang] def remove(key: K, seq: Long): Unit = rows
    .get(key)
    .foreach(vs => rows = rows.updated(key, close(vs, seq)))

  private def close(vs: Vector[RowVersion[R]], seq: Long): Vector[RowVersion[R]] =
    if vs.nonEmpty && vs.last.isOpen then
      vs.init :+ vs.last.copy(removedSeq = seq)
    else
      vs

  // Versions are sorted by addedSeq; at most one is visible at a seq
  private def versionAt(vs: Vector[RowVersion[R]], seq: Long): Option[RowVersion[R]] =
    var i = vs.size - 1
    while i >= 0 && vs(i).addedSeq > seq do
      i -= 1
    if i >= 0 && vs(i).visibleAt(seq) then
      Some(vs(i))
    else
      None

end LogRelation
