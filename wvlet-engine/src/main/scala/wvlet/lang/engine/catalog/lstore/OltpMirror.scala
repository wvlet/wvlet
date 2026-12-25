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
package wvlet.lang.engine.catalog.lstore

import wvlet.lang.engine.catalog.lstore.CatalogOp.*
import wvlet.lang.lstore.LogTransaction

/**
  * Tables mirrored from an OLTP source (`design/lstore-format.md`). A mirrored table carries the
  * source's id in [[sourceProperty]] and the OLTP version its rows reflect in [[versionProperty]].
  * A commit that writes it records `oltp:<id>` → the version it applies in `reads`; this rule
  * rejects a commit that would move a mirror back to a version it is already at or past, and a
  * write by anyone else. With history marks, the table also carries the mark of its version in
  * [[markProperty]], and a commit records the version and mark it read from each table that it
  * writes ([[baseReads]]): the rule rejects it when they changed since, so that of two copies of a
  * store only one lands on what both read (`WvletFormal/Oltp/History.lean`). A data compaction
  * (files a `RewriteFiles` adds plus the `RewriteFiles`) and a drop are allowed, since they don't
  * change what the mirror holds at its version (`WvletFormal/Oltp/Mirror.lean`).
  */
object OltpMirror:
  val sourceProperty: String  = "wvlet.oltp.source"
  val versionProperty: String = "wvlet.oltp.version"

  /** The mark of the source's history at the table's version; absent when it has none */
  val markProperty: String = "wvlet.oltp.mark"

  private val readsPrefix = "oltp:"

  private def baseVersionKey(table: LogId): String = s"oltp-base-version:${table}"
  private def baseMarkKey(table: LogId): String    = s"oltp-base-mark:${table}"

  /** The `reads` entries of a commit that read `table` at `version` with `mark` (0 for none) */
  def baseReads(table: LogId, version: Long, mark: Long): Map[String, Long] = Map(
    baseVersionKey(table) -> version,
    baseMarkKey(table)    -> mark
  )

  /** The history mark of a mirrored table's properties, or 0 */
  def markOf(properties: Map[String, String]): Long = properties
    .get(markProperty)
    .flatMap(_.toLongOption)
    .getOrElse(0L)

  /** The `reads` key that records the version of source `id` a commit applies */
  def readsKey(id: String): String = s"${readsPrefix}${id}"

  /** The source and version of a mirrored table's properties */
  def mirrorOf(properties: Map[String, String]): Option[(String, Option[Long])] = properties
    .get(sourceProperty)
    .map(_ -> properties.get(versionProperty).flatMap(_.toLongOption))

  /**
    * Why `tx` can't commit on `store`, the state just before it. A transaction that changes a
    * mirrored table must record the table's source with a version above the table's, and set the
    * table's version to it.
    */
  def check(store: CatalogReader, tx: LogTransaction): Option[String] =
    val ops = tx.operations.map(CatalogCodec.decode)
    // Adds of a data compaction: the ordinals a RewriteFiles names
    val compactionAdds =
      ops
        .collect { case RewriteFiles(_, _, added, _) =>
          added
        }
        .toSet
    // The version and mark each table's properties are set to in this transaction
    val set =
      ops
        .collect {
          case SetProperties(t, props) if props.contains(versionProperty) =>
            t -> (props(versionProperty), markOf(props))
        }
        .toMap
    ops
      .zipWithIndex
      .iterator
      .flatMap { (op, i) =>
        writtenTable(op).filterNot(_ => compactionAdds.contains(i)).filterNot(_.isRelative)
      }
      .distinct
      .flatMap(t => lastRow(store, t).map(t -> _))
      .flatMap { (t, row) =>
        mirrorOf(row.properties).flatMap { (source, version) =>
          tx.reads.get(readsKey(source)) match
            case None =>
              Some(
                s"table ${row.name} is mirrored from OLTP source ${source}; only its subscriber " +
                  "writes it"
              )
            case Some(v) if version.exists(_ >= v) =>
              Some(
                s"table ${row.name} is at version ${version.get} of OLTP source ${source}, not " +
                  s"below ${v}"
              )
            case Some(v) if !set.get(t).exists(_._1 == v.toString) =>
              Some(s"the commit doesn't set table ${row.name} to version ${v} of ${source}")
            case Some(_) =>
              checkBase(tx, t, row, version, set(t)._2)
        }
      }
      .nextOption()

  end check

  // Why a commit that sets `mark` can't follow the version and mark the table has
  private def checkBase(
      tx: LogTransaction,
      t: LogId,
      row: TableRow,
      version: Option[Long],
      mark: Long
  ): Option[String] =
    val held = markOf(row.properties)
    (tx.reads.get(baseVersionKey(t)), tx.reads.get(baseMarkKey(t))) match
      case (Some(v), Some(m)) if !version.contains(v) || m != held =>
        Some(s"table ${row.name} is no longer at version ${v}, which the commit read")
      case (None, _) | (_, None) if held != 0 || mark != 0 =>
        Some(s"the commit doesn't record the version and mark of table ${row.name} that it read")
      case _ if held != 0 && mark == 0 =>
        Some(s"the commit doesn't set the history mark of table ${row.name}")
      case _ =>
        None

  // The table's row, or for a dropped table its last row before the drop
  private def lastRow(store: CatalogReader, t: LogId): Option[TableRow] = store
    .table(t)
    .orElse(store.change(t).flatMap(c => store.past(c.lastChangeSeq - 1).table(t)))

  // The table an operation changes, except the ones a mirror allows from anyone
  private def writtenTable(op: CatalogOp): Option[LogId] =
    op match
      case RenameTable(t, _, _) =>
        Some(t)
      case SetSchema(t, _, _) =>
        Some(t)
      case AddFiles(t, _, _) =>
        Some(t)
      case AddDeletes(t, _, _, _) =>
        Some(t)
      case AttachPartitionSet(t, _, _) =>
        Some(t)
      case RetireFiles(t, _) =>
        Some(t)
      case RetireAll(t) =>
        Some(t)
      case SetProperties(t, _) =>
        Some(t)
      case RestoreTable(t, _, _, _) =>
        Some(t)
      case _: CreateTable | _: DropTable | _: CreateSnapshot | _: CloneTable | _: RewriteFiles |
          _: SetHorizon | _: CreateSchema | _: DropSchema | _: RenameSchema | _: CreateWorkspace |
          _: PutFiles | _: DeleteFiles | _: CommitMessage | _: MergeFrom | _: TransactionMetadata =>
        None

end OltpMirror
