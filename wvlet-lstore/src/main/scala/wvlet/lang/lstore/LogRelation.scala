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
  * A key range of a relation left unloaded, whose rows are in file `source`: `load` adds them,
  * `peek` reads them without adding
  */
case class Unloaded[K, R](
    first: K,
    last: K,
    source: String,
    load: () => Unit,
    peek: () => Iterable[(K, Seq[RowVersion[R]])]
)

/**
  * A relation of the log store: rows with a key, each version carrying the seq that added it and
  * the seq that removed it, so a read at any applied seq sees the rows as of that seq.
  *
  * One writer (the [[LogState]] applier) changes it; readers take no lock and see a consistent
  * snapshot. Key ranges may be left unloaded ([[defer]]): a read or write that reaches one loads it
  * first, under `lock`, which relations filled by one loader share
  */
class LogRelation[K, R](val name: String, lock: Option[AnyRef] = None)(using ord: Ordering[K]):
  @volatile
  private var rows = TreeMap.empty[K, Vector[RowVersion[R]]]

  // The unloaded ranges, by first key
  @volatile
  private var unloaded = TreeMap.empty[K, Unloaded[K, R]]

  private val guard: AnyRef = lock.getOrElse(this)

  /** Rows visible at `seq` */
  def at(seq: Long): RelationView[K, R] =
    new RelationView[K, R]:
      override def lookup(key: K): Option[R] =
        preload(key)
        rows.get(key).flatMap(versionAt(_, seq)).map(_.row)

      override def scan(): Iterator[(K, R)] = visible(allRows.iterator, seq)

      override def scanFrom(key: K): Iterator[(K, R)] = visible(loading(key, _ => true), seq)

      override def scanWhile(key: K)(p: K => Boolean): Iterator[(K, R)] = visible(
        loading(key, p),
        seq
      )

  /** The last key visible at `seq`, in key order, with its row */
  def lastAt(seq: Long): Option[(K, R)] =
    val snapshot = allRows
    Iterator
      .iterate(snapshot.lastOption)(_.flatMap((k, _) => snapshot.maxBefore(k)))
      .takeWhile(_.isDefined)
      .flatten
      .flatMap((k, vs) => versionAt(vs, seq).map(v => k -> v.row))
      .nextOption()

  /** Every version of `key`, oldest first */
  def versions(key: K): Seq[RowVersion[R]] =
    preload(key)
    rows.getOrElse(key, Vector.empty)

  /** Every key with all its versions, in key order */
  def entries: Iterator[(K, Seq[RowVersion[R]])] = allRows.iterator

  /** Keys from `key` on with all their versions, in key order */
  def entriesFrom(key: K): Iterator[(K, Seq[RowVersion[R]])] = loading(key, _ => true)

  /**
    * Keys from `key` on while `p` holds, with all their versions, in key order. `p` holds on one
    * run of keys, such as a prefix's
    */
  def entriesWhile(key: K)(p: K => Boolean): Iterator[(K, Seq[RowVersion[R]])] = loading(key, p)

  /** [[entriesWhile]] over the loaded keys only */
  def loadedEntriesWhile(key: K)(p: K => Boolean): Iterator[(K, Seq[RowVersion[R]])] = rows
    .iteratorFrom(key)
    .takeWhile((k, _) => p(k))

  /** [[entriesWhile]] reading unloaded ranges without loading them */
  def peekEntriesWhile(key: K)(p: K => Boolean): Iterator[(K, Seq[RowVersion[R]])] =
    // `unloaded` before `rows`, as in `loading`: a range loaded in between is read twice
    val ranges = unloaded
    val loaded = rows
    val peeked = (
      ranges.rangeTo(key).lastOption.map(_._2).filter(r => ord.gteq(r.last, key)) ++
        ranges.iteratorFrom(key).map(_._2).takeWhile(r => p(r.first))
    ).iterator.flatMap(r => r.peek().iterator.filter((k, _) => ord.gteq(k, key)))
    mergeByKey(loaded.iteratorFrom(key), peeked).takeWhile((k, _) => p(k))

  /** The ranges not loaded yet, in key order */
  def unloadedRanges: Iterator[Unloaded[K, R]] = unloaded.valuesIterator

  /** Whether the range starting at `first` is unloaded */
  def isUnloaded(first: K): Boolean = unloaded.contains(first)

  /** Loads the range that holds `key`, if unloaded */
  def preload(key: K): Unit =
    val u = unloaded
    if u.nonEmpty then
      u.rangeTo(key).lastOption.map(_._2).filter(r => ord.gteq(r.last, key)).foreach(_.load())

  /** Loads every range a scan from `key` while `p` holds reaches */
  def preload(key: K, p: K => Boolean): Unit =
    preload(key)
    unloaded.iteratorFrom(key).map(_._2).takeWhile(r => p(r.first)).foreach(_.load())

  /**
    * Replaces the row of every version of the keys `f` returns a new row for, keeping the versions'
    * seqs. Only for a row that reads the same in another form; the caller excludes appliers
    */
  private[lang] def replaceRows(f: (K, R) => Option[R]): Unit =
    allRows
    guard.synchronized:
      rows = rows.transform((k, vs) => vs.map(v => f(k, v.row).fold(v)(r => v.copy(row = r))))

  /**
    * Keeps only the versions `p` holds for. Only for versions reads now take from elsewhere; the
    * caller excludes appliers
    */
  private[lang] def retainVersions(p: (K, RowVersion[R]) => Boolean): Unit =
    allRows
    guard.synchronized:
      if rows.exists((k, vs) => !vs.forall(p(k, _))) then
        rows = TreeMap.from(
          rows.iterator.map((k, vs) => k -> vs.filter(p(k, _))).filter(_._2.nonEmpty)
        )

  /**
    * Replaces every row with `entries`, each key's versions oldest first, as a root holds them.
    * Only before the first batch is applied
    */
  private[lang] def load(entries: Iterable[(K, Seq[RowVersion[R]])]): Unit = guard.synchronized:
    rows = TreeMap.from(entries.iterator.filter(_._2.nonEmpty).map((k, vs) => k -> vs.toVector))
    unloaded = TreeMap.empty

  /**
    * Leaves the keys of each range unloaded until a read or write reaches them; its loader then
    * calls [[fill]]. The ranges don't overlap. Only before the first batch is applied
    */
  private[lang] def defer(ranges: Iterable[Unloaded[K, R]]): Unit = guard.synchronized:
    unloaded = unloaded ++ ranges.iterator.map(r => r.first -> r)

  /**
    * Adds the rows of the unloaded range starting at `first`, each key's versions oldest first.
    * Only from its loader
    */
  private[lang] def fill(first: K, entries: Iterable[(K, Seq[RowVersion[R]])]): Unit = guard
    .synchronized:
      if unloaded.contains(first) then
        rows =
          entries
            .iterator
            .filter(_._2.nonEmpty)
            .foldLeft(rows)((m, e) => m.updated(e._1, e._2.toVector))
        unloaded = unloaded - first

  /** Replaces the row of `key` from `seq` on. Only the log's applier writes a relation */
  private[lang] def upsert(key: K, row: R, seq: Long): Unit =
    preload(key)
    guard.synchronized:
      val closed = close(rows.getOrElse(key, Vector.empty), seq)
      rows = rows.updated(key, closed :+ RowVersion(seq, Long.MaxValue, row))

  /** Removes the row of `key` from `seq` on; a no-op when there is none */
  private[lang] def remove(key: K, seq: Long): Unit =
    preload(key)
    guard.synchronized:
      rows.get(key).foreach(vs => rows = rows.updated(key, close(vs, seq)))

  // ---- Loading ----

  private def allRows: TreeMap[K, Vector[RowVersion[R]]] =
    unloaded.valuesIterator.foreach(_.load())
    rows

  // Keys from `from` on while `p` holds, loading each unloaded range as the scan reaches it: the
  // scan stops at a range whose first key fails `p`, if not before
  private def loading(from: K, p: K => Boolean): Iterator[(K, Vector[RowVersion[R]])] =
    preload(from)
    if unloaded.isEmpty then
      rows.iteratorFrom(from).takeWhile((k, _) => p(k))
    else
      new Iterator[(K, Vector[RowVersion[R]])]:
        // `unloaded` before `rows`: a load publishes its rows first, so a range loaded in
        // between is in both, never in neither
        private var upcoming: Option[K] = nextRange(from)
        private var it                  = rows.iteratorFrom(from).buffered
        private var done                = false
        private def nextRange(k: K)     = unloaded.iteratorFrom(k).nextOption().map(_._1)
        override def hasNext: Boolean   =
          while !done && upcoming.exists(n => !it.hasNext || ord.gteq(it.head._1, n)) do
            val n = upcoming.get
            if p(n) then
              unloaded.get(n).foreach(_.load())
              upcoming = nextRange(n)
              it = rows.iteratorFrom(n).buffered
            else
              upcoming = None
          if !done && !(it.hasNext && p(it.head._1)) then
            done = true
          !done
        override def next(): (K, Vector[RowVersion[R]]) =
          if !hasNext then
            throw java.util.NoSuchElementException()
          it.next()

  private def visible(it: Iterator[(K, Vector[RowVersion[R]])], seq: Long): Iterator[(K, R)] = it
    .flatMap((k, vs) => versionAt(vs, seq).map(v => k -> v.row))

  private def mergeByKey[V](a: Iterator[(K, V)], b: Iterator[(K, V)]): Iterator[(K, V)] =
    val x = a.buffered
    val y = b.buffered
    Iterator
      .continually {
        if !x.hasNext then
          y.nextOption()
        else if !y.hasNext || ord.lteq(x.head._1, y.head._1) then
          Some(x.next())
        else
          Some(y.next())
      }
      .takeWhile(_.isDefined)
      .flatten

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
