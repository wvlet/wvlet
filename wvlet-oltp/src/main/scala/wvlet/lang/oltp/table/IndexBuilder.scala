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
package wvlet.lang.oltp.table

import wvlet.lang.oltp.Bytes
import wvlet.lang.oltp.Isolation
import wvlet.lang.oltp.OltpStore
import wvlet.lang.oltp.SecondaryIndex
import wvlet.lang.oltp.Transaction
import wvlet.uni.log.LogSupport

import scala.collection.mutable

/**
  * Makes the index entries of a store match its table definitions, which may have gained or lost
  * indexes since the rows were written. It must be the only user of the store meanwhile.
  *
  * The entry of a table's first row tells whether an index is whole: it is written last and deleted
  * first, so an index that a crash left half built or half deleted lacks it.
  *
  * @param batchRows
  *   the most entries that one transaction writes or deletes
  */
private[oltp] class IndexBuilder(store: OltpStore, batchRows: Int = 10000) extends LogSupport:

  /**
    * Builds the indexes of `t` that lack the entry of its first or last row, and deletes the
    * entries of the indexes that it doesn't declare
    */
  def align(t: OltpTable): Unit =
    val rows  = t.table.prefix
    val first = reading(_.scanPrefix(rows, 1)).headOption
    deleteUndeclared(t, first.map((k, _) => primaryKey(t, k)))
    if t.indexOf.nonEmpty then
      val ends = first ++ first.flatMap(_ => lastIn(rows))
      t.indexOf
        .toSeq
        .sortBy(_._1)
        .foreach { (i, index) =>
          val column = s"${t.name}.${t.columns(i).name}"
          try
            if !isWhole(t, index, ends.toSeq) then
              if first.nonEmpty then
                info(s"Building the index on ${column} from the stored rows")
              build(t, index, first)
          catch
            case e: TableError =>
              throw TableError(e.state, s"Can't build the index on ${column}: ${e.getMessage}")
        }

  private def isWhole(t: OltpTable, index: SecondaryIndex, ends: Seq[(Bytes, Bytes)]): Boolean =
    reading { tx =>
      if ends.isEmpty then
        tx.scanPrefix(index.prefix, 1).isEmpty
      else
        ends.forall((k, row) => tx.get(entryOf(t, index, k, row)).isDefined)
    }

  private def build(t: OltpTable, index: SecondaryIndex, first: Option[(Bytes, Bytes)]): Unit =
    deleteIndex(index.prefix, first.map((k, _) => primaryKey(t, k)))
    first.foreach { (firstKey, firstRow) =>
      foreachBatch(after(firstKey), Bytes.prefixEnd(t.table.prefix)) { batch =>
        writing(tx => batch.foreach((k, row) => tx.put(entryOf(t, index, k, row), Bytes.empty)))
      }
      writing(_.put(entryOf(t, index, firstKey, firstRow), Bytes.empty))
    }

  private def deleteUndeclared(t: OltpTable, firstPk: Option[Bytes]): Unit =
    val declared                         = t.indexOf.values.map(_.prefix).toSet
    val all                              = OltpTable.indexPrefix(t.name)
    val end                              = Bytes.prefixEnd(all)
    def next(from: Bytes): Option[Bytes] = reading(_.scan(from, end, 1))
      .headOption
      .map((k, _) => k.slice(0, SecondaryIndex.unescape(k, all.length)._2))
    var index = next(all)
    while index.nonEmpty do
      val prefix = index.get
      if !declared.contains(prefix) then
        val column = SecondaryIndex.unescape(prefix, all.length)._1.utf8
        info(s"Deleting the index on ${t.name}.${column}, which the table no longer declares")
        deleteIndex(prefix, firstPk)
      index = Bytes.prefixEnd(prefix).flatMap(next)

  private def deleteIndex(prefix: Bytes, firstPk: Option[Bytes]): Unit =
    val end = Bytes.prefixEnd(prefix)
    firstPk.foreach { pk =>
      // Found by the key: the row may no longer have the column, and old entries may be stale
      val entries = mutable.ArrayBuffer.empty[Bytes]
      foreachBatch(prefix, end) { batch =>
        entries ++=
          batch
            .map(_._1)
            .filter(k => k.slice(SecondaryIndex.unescape(k, prefix.length)._2, k.length) == pk)
      }
      if entries.nonEmpty then
        writing(tx => entries.foreach(tx.delete))
    }
    foreachBatch(prefix, end)(batch => writing(tx => batch.foreach((k, _) => tx.delete(k))))

  private def primaryKey(t: OltpTable, rowKey: Bytes): Bytes = rowKey.slice(
    t.table.prefix.length,
    rowKey.length
  )

  private def entryOf(t: OltpTable, index: SecondaryIndex, rowKey: Bytes, row: Bytes): Bytes = index
    .entryKey(index.extract(row), primaryKey(t, rowKey))

  /**
    * The last entry whose key starts with `prefix`. The store scans only forwards, so this searches
    * for the key byte by byte.
    */
  private[table] def lastIn(prefix: Bytes): Option[(Bytes, Bytes)] = reading { tx =>
    val end  = Bytes.prefixEnd(prefix)
    var last = tx.scan(prefix, end, 1).headOption
    // The last key starts with `base`
    var base = prefix
    var done = last.isEmpty
    while !done do
      def nextByte: Int =
        val k = last.get._1
        if k.length > base.length then
          k(base.length) & 0xff
        else
          -1
      var low  = nextByte
      var high = 255
      while !done && low < high do
        val mid   = (low + high + 1) / 2
        val found = tx.scan(base ++ Bytes(Array(mid.toByte)), end, 2)
        if found.isEmpty then
          high = mid - 1
        else
          last = found.lastOption
          low = nextByte
          done = found.size == 1
      if low < 0 then
        done = true
      else
        base = base ++ Bytes(Array(low.toByte))
    last
  }

  /** Calls `body` with the entries in [from, until), each batch read at the latest version */
  private def foreachBatch(from: Bytes, until: Option[Bytes])(
      body: IndexedSeq[(Bytes, Bytes)] => Unit
  ): Unit =
    var next = Option(from)
    while next.nonEmpty do
      val batch = reading(_.scan(next.get, until, batchRows))
      if batch.nonEmpty then
        body(batch)
      next = Option.when(batch.size == batchRows)(after(batch.last._1))

  private def after(key: Bytes): Bytes = key ++ Bytes(Array[Byte](0))

  private def reading[A](body: Transaction => A): A =
    val tx = store.begin(Isolation.SI)
    try body(tx)
    finally tx.rollback()

  private def writing(body: Transaction => Unit): Unit =
    val tx = store.begin(Isolation.SI)
    try
      body(tx)
      tx.commit()
    finally
      tx.rollback()

end IndexBuilder
