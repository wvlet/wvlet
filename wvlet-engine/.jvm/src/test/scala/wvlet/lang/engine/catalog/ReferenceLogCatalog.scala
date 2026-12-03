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
package wvlet.lang.engine.catalog

import scala.collection.mutable

/** `(seq, transaction, ordinal)`: the id of a table or file, fixed by its position in the log */
case class LogId(seq: Long, tx: Int, ord: Int):
  override def toString: String = s"${seq}.${tx}.${ord}"

object LogId:
  given Ordering[LogId] = Ordering.by(i => (i.seq, i.tx, i.ord))

/** A catalog operation of the L-Store model */
enum LogOp:
  case Create(name: String)
  case Drop(table: LogId)
  case Rename(table: LogId, name: String)
  case Append(table: LogId)

/** The tables and files a read at one seq sees */
case class CatalogRead(tables: Seq[(LogId, String)], files: Seq[(LogId, LogId)])

/**
  * A relation whose rows keep `addedSeq` and `removedSeq`, so that any seq can be read. Rows are
  * only appended or given a `removedSeq`.
  */
class VersionedRelation[K, V]:
  private class Version(val key: K, val value: V, val addedSeq: Long):
    var removedSeq: Option[Long]      = None
    def visibleAt(seq: Long): Boolean = addedSeq <= seq && removedSeq.forall(_ > seq)

  private val versions = mutable.ArrayBuffer.empty[Version]

  def put(seq: Long, key: K, value: V): Unit = versions += Version(key, value, seq)

  def remove(seq: Long, key: K): Unit = versions
    .filter(v => v.key == key && v.removedSeq.isEmpty)
    .foreach(_.removedSeq = Some(seq))

  def update(seq: Long, key: K, value: V): Unit =
    if versions.exists(v => v.key == key && v.removedSeq.isEmpty) then
      remove(seq, key)
      put(seq, key, value)

  def at(seq: Long): Seq[(K, V)] =
    versions.filter(_.visibleAt(seq)).map(v => (v.key, v.value)).toSeq

/**
  * A small in-memory L-Store catalog for the conformance test: a group committer that validates
  * each transaction against the head plus the transactions it accepted earlier in the batch, and
  * appends only the accepted ones as the batch's record. The real committer arrives with
  * `wvlet-lstore`.
  */
class ReferenceLogCatalog:
  private val tables  = VersionedRelation[LogId, String]()
  private val files   = VersionedRelation[LogId, LogId]()
  private val records = mutable.ArrayBuffer.empty[Seq[Seq[LogOp]]]

  def headSeq: Long = records.size

  /** The record of each committed batch: its accepted transactions */
  def log: Seq[Seq[Seq[LogOp]]] = records.toSeq

  def read(seq: Long): CatalogRead = CatalogRead(tables.at(seq), files.at(seq))

  /** Commits one batch at the next seq and returns whether each transaction was accepted */
  def commit(txs: Seq[Seq[LogOp]]): Seq[Boolean] =
    val seq      = headSeq + 1
    val overlay  = Overlay(read(headSeq))
    val accepted = mutable.ArrayBuffer.empty[Seq[LogOp]]
    val flags    = txs.map { tx =>
      val trial = overlay.copy()
      val ok    = tx
        .zipWithIndex
        .forall { (op, ord) =>
          val pass = trial.validate(op)
          if pass then
            trial.apply(LogId(seq, accepted.size, ord), op)
          pass
        }
      if ok then
        overlay.adopt(trial)
        accepted += tx
      ok
    }
    replay(accepted.toSeq)
    flags

  /** Applies a record at the next seq without validating it, as a follower does */
  def replay(record: Seq[Seq[LogOp]]): Unit =
    val seq = headSeq + 1
    for
      (tx, txIndex) <- record.zipWithIndex
      (op, ord)     <- tx.zipWithIndex
    do
      val id = LogId(seq, txIndex, ord)
      op match
        case LogOp.Create(name) =>
          tables.put(seq, id, name)
        case LogOp.Drop(t) =>
          tables.remove(seq, t)
        case LogOp.Rename(t, name) =>
          tables.update(seq, t, name)
        case LogOp.Append(t) =>
          files.put(seq, id, t)
    records += record

  end replay

  /** The head state with the batch's accepted operations applied: validation reads this */
  private class Overlay(initial: CatalogRead):
    private var names: Map[LogId, String] = initial.tables.toMap

    def copy(): Overlay =
      val o = Overlay(CatalogRead(Nil, Nil))
      o.names = names
      o

    def adopt(other: Overlay): Unit = names = other.names

    private def visible(t: LogId): Boolean  = names.contains(t)
    private def free(name: String): Boolean = !names.valuesIterator.contains(name)

    def validate(op: LogOp): Boolean =
      op match
        case LogOp.Create(name) =>
          free(name)
        case LogOp.Drop(t) =>
          visible(t)
        case LogOp.Rename(t, name) =>
          visible(t) && free(name)
        case LogOp.Append(t) =>
          visible(t)

    def apply(id: LogId, op: LogOp): Unit =
      op match
        case LogOp.Create(name) =>
          names += id -> name
        case LogOp.Drop(t) =>
          names -= t
        case LogOp.Rename(t, name) =>
          names += t -> name
        case LogOp.Append(_) =>
          ()

  end Overlay

end ReferenceLogCatalog
