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
package wvlet.lang.oltp.mirror

import wvlet.lang.engine.catalog.WarehouseTable
import wvlet.lang.engine.catalog.lstore.FreshTable
import wvlet.lang.engine.catalog.lstore.LogWarehouse
import wvlet.lang.engine.catalog.lstore.MirrorChanges
import wvlet.lang.engine.catalog.lstore.MirroredTable
import wvlet.lang.engine.catalog.lstore.MirrorSnapshot
import wvlet.lang.engine.catalog.lstore.OltpMirror
import wvlet.lang.oltp.Bytes
import wvlet.lang.oltp.OltpStore
import wvlet.lang.oltp.TxnRecord
import wvlet.uni.log.LogSupport

import scala.collection.mutable
import scala.util.control.NonFatal

/**
  * Reads the mirror that a [[MirrorSubscriber]] of `store` keeps, with the store's changes after it
  * ([[FreshTable]]). It sees the cuts made through the catalog of `warehouse` without a request to
  * its storage.
  *
  * @param maxBytes
  *   the most memory that the store's changes after the mirror's version may take in a read
  */
class MirrorReader(
    store: OltpStore,
    warehouse: LogWarehouse,
    config: MirrorConfig,
    maxBytes: Long = MirrorReader.DefaultMaxBytes
) extends LogSupport:
  // Commits after the mirror's version, which the next statement reads again. In version order,
  // from `tailFrom` + 1
  private var tailFrom = 0L
  private var tail     = Vector.empty[TxnRecord]

  // Versions (from, to] that are known to take more than `maxBytes`
  private var tooMany = Option.empty[(Long, Long)]

  // The last read table of each name, with the files it has open
  private val tables = mutable.HashMap.empty[String, (Long, WarehouseTable)]

  /**
    * The mirror at the latest version of its database that this process has seen, or None when it
    * can't be read
    */
  def open(): Option[MirrorSnapshot] =
    readable("the database") {
      val seq                      = warehouse.catalog.appliedSeq
      val view                     = warehouse.catalog.at(seq)
      val snapshot: MirrorSnapshot =
        name =>
          for
            t         <- config.tables.find(_.name.equalsIgnoreCase(name))
            (id, row) <- view.tableNamed(t.name)
            version   <- OltpMirror
              .mirrorOf(row.properties)
              .collect { case (config.sourceId, Some(v)) =>
                v
              }
            if store.markAt(version).contains(OltpMirror.markOf(row.properties))
            table <- readable(s"table ${t.name}")(tableAt(t.name, seq))
          yield Mirrored(t, version, table)
      snapshot
    }

  // The row store has the same rows, so a query needs no mirror that fails
  private def readable[A](what: String)(open: => A): Option[A] =
    try
      Some(open)
    catch
      case NonFatal(e) =>
        debug(s"Can't read ${what} of the mirror of ${config.sourceId}: ${e.getMessage}")
        None

  /** Forgets the store's changes up to `version`, which the mirror has now */
  def release(version: Long): Unit = synchronized {
    if version > tailFrom then
      tail = tail.drop((version - tailFrom).min(tail.size).toInt)
      tailFrom = version
  }

  private def tableAt(name: String, seq: Long): WarehouseTable = tables.synchronized {
    tables.get(name) match
      case Some((`seq`, table)) =>
        table
      case held =>
        val table = warehouse.tableAtVersion(name, seq, name)
        // A statement may still read an older version than the held one
        if held.forall(_._1 < seq) then
          tables(name) = (seq, table)
        table
  }

  private class Mirrored(t: MirrorTable, val version: Long, val mirror: WarehouseTable)
      extends MirroredTable:
    override def changes(to: Long): Option[MirrorChanges] = recordsAfter(version, to).map {
      records =>
        val net = mutable.LinkedHashMap.empty[Bytes, Option[Bytes]]
        records.foreach(
          _.writes
            .foreach { w =>
              if t.holds(w.key) then
                net(t.primaryKey(w.key)) = w.value
            }
        )
        FreshTable.changesOf(
          t.schema,
          t.keySchema,
          net.keysIterator.map(t.decodeKey).toIndexedSeq,
          net.iterator.flatMap((pk, v) => v.map(t.decodeRow(pk, _))).toIndexedSeq
        )
    }

  // The commits of versions `from` + 1 to `to`, or None when they can't be read or are too many
  private def recordsAfter(from: Long, to: Long): Option[Seq[TxnRecord]] = synchronized {
    if to < from || tooMany.exists((f, t) => from <= f && to >= t) then
      None
    else
      if from < tailFrom || from > tailFrom + tail.size then
        tailFrom = from
        tail = Vector.empty
      // Other tables of the statement may be read from the same version, but none older
      release(from)
      val last = tailFrom + tail.size
      val held = tail.iterator.map(_.sizeBytes).sum
      if last >= to then
        Some(tail.take((to - from).toInt))
      else
        try
          store.changesWithin(last, to, maxBytes - held) match
            case Some(added) =>
              tail ++= added
              Some(tail)
            case None =>
              tooMany = Some((from, to))
              tail = Vector.empty
              None
        catch
          case NonFatal(e) =>
            debug(
              s"Can't read the changes of ${config.sourceId} after ${from} up to ${to}: ${e
                  .getMessage}"
            )
            None
  }

end MirrorReader

object MirrorReader:
  val DefaultMaxBytes: Long = 128L * 1024 * 1024
