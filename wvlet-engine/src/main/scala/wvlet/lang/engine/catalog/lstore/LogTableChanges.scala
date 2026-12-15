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

import wvlet.lang.api.StatusCode
import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.catalog.TableSource
import wvlet.lang.engine.incremental.ZSet
import wvlet.lang.engine.vector.*

import scala.collection.mutable

/**
  * The row changes of an L-Store table between two versions (`changes(t, from: a, to: b)`): each
  * transaction's added files as inserts and its retired files as deletes, taken against the files
  * the earlier transactions left (`txChange` and `changes_compose` in `ZSet.lean`). A compaction's
  * files change no row and contribute nothing
  */
object LogTableChanges:
  import CatalogOp.*
  import LogChangesets.Changeset

  /** The columns `changes` adds after the table's own */
  val changeFields: IndexedSeq[Field] = IndexedSeq(
    Field("_change", PType.Str),
    Field("_version", PType.Int64),
    Field("_tx_ordinal", PType.Int64),
    Field("_tx_id", PType.Str),
    Field("_author", PType.Str),
    Field("_time", PType.TimestampTz)
  )

  /** The files one transaction added to and retired from the table */
  case class TxFiles(
      c: Changeset,
      added: Seq[(FileId, PartitionRow)],
      retired: Seq[(FileId, PartitionRow)]
  )

  /**
    * The files each changeset of `changesets` added to and retired from table `id`, in commit
    * order, starting from the live files `start`. Fails on a change `changes` can't follow: delete
    * files, a schema change, a drop, or a restore of the table
    */
  def txFiles(
      catalog: LogCatalog,
      id: LogId,
      start: Seq[(FileId, PartitionRow)],
      changesets: Seq[Changeset],
      name: String
  ): Seq[TxFiles] =
    val live                                    = mutable.LinkedHashMap.from(start)
    def unsupported(c: Changeset, what: String) = StatusCode
      .NOT_IMPLEMENTED
      .newException(s"changes() can't follow ${name} past version ${c.seq}: it ${what}")
    val result = changesets.flatMap { c =>
      val ops     = c.operations
      val rewrite =
        ops
          .collect { case RewriteFiles(`id`, _, added, _) =>
            added
          }
          .toSet
      val added   = Seq.newBuilder[(FileId, PartitionRow)]
      val retired = Seq.newBuilder[(FileId, PartitionRow)]
      def add(ord: Int, fs: Seq[(FileId, PartitionRow)]): Unit =
        live ++= fs
        if !rewrite(ord) then
          added ++= fs
      ops
        .zipWithIndex
        .foreach { (op, ord) =>
          op match
            case AddFiles(`id`, schemaVersion, files) =>
              add(
                ord,
                files
                  .zipWithIndex
                  .map((f, n) => FileId(c.seq, c.ordinal, ord, n) -> PartitionRow(f, schemaVersion))
              )
            case AttachPartitionSet(`id`, schemaVersion, set) =>
              add(
                ord,
                catalog
                  .relations
                  .setSource
                  .rows(PartitionSetRow(set, schemaVersion), Nil)
                  .map((n, p) => FileId(c.seq, c.ordinal, ord, n) -> p)
              )
            // A clone made after `from` starts with the rows it inherits
            case _: CloneTable if LogId(c.seq, c.ordinal, ord) == id =>
              add(
                ord,
                catalog.at(c.seq).files(id).filterNot((f, _) => f.seq == c.seq && f.tx == c.ordinal)
              )
            case RetireFiles(`id`, fs) =>
              retired ++= fs.flatMap(f => live.remove(f).map(f -> _))
            case RetireAll(`id`) =>
              retired ++= live
              live.clear()
            case RewriteFiles(`id`, fs, _, _) =>
              fs.foreach(live.remove)
            case AddDeletes(`id`, _, _, _) =>
              throw unsupported(c, "adds delete files")
            case SetSchema(`id`, _, _) =>
              throw unsupported(c, "changes its schema")
            case DropTable(`id`) =>
              throw unsupported(c, "is dropped")
            case RestoreTable(`id`, _, _, _) =>
              throw unsupported(c, "is restored")
            case _ =>
        }
      val (a, r) = (added.result(), retired.result())
      Option.when(a.nonEmpty || r.nonEmpty)(TxFiles(c, a, r))
    }
    result

  end txFiles

  /** The change columns of a row of transaction `c`, after `_change` */
  def txValues(c: Changeset): Seq[Any] = Seq(
    c.seq,
    c.ordinal.toLong,
    c.tx.txId,
    c.tx.author,
    c.batch.timeMillis * 1000L
  )

  /** The change columns of a net row, which may come from several transactions */
  val netValues: Seq[Any] = Seq(null, null, null, null, null)

  /**
    * One part of a change: the rows a transaction (or the whole range, for the net form) inserted
    * and deleted, read from `inserts` and `deletes`, with the change columns `values` after
    * `_change`
    */
  case class ChangePart(
      values: Seq[Any],
      inserts: Option[TableSource],
      deletes: Option[TableSource]
  )

end LogTableChanges

/**
  * The result of `changes`: the table's columns (`base`), then [[LogTableChanges.changeFields]],
  * one part after another. A part with only inserts or only deletes streams its files; one with
  * both holds their rows to cancel the rows both sides share and pair updates by `key` (the
  * positions of the key columns), as [[ZSet.pairByKey]] does
  */
class LogChangesTable(
    val name: String,
    base: Schema,
    parts: Seq[LogTableChanges.ChangePart],
    key: Seq[Int]
) extends TableSource:
  import LogTableChanges.*

  val schema: Schema = Schema(base.fields ++ changeFields)

  override def estimatedRows: Option[Long] = None

  def scan(spec: ScanSpec): Iterator[Batch] =
    val names = spec.columns.getOrElse(schema.names)
    parts.iterator.flatMap(scanPart(_, names))

  // The part's rows with columns `names`; streamed files read only the table columns among them
  private def scanPart(p: ChangePart, names: Seq[String]): Iterator[Batch] =
    val read = names.filter(base.names.contains).distinct
    // A batch keeps its row count only with a column, so read one when none is asked for
    val readCols =
      if read.isEmpty then
        base.names.take(1)
      else
        read
    val values = changeFields.map(_.name).zip(null +: p.values).toMap
    def withChange(t: TableSource, change: String): Iterator[Batch] = t
      .scan(ScanSpec(columns = Some(readCols)))
      .filter(_.size > 0)
      .map { b =>
        val cols = names.map { n =>
          readCols.indexOf(n) match
            case -1 =>
              val v =
                if n == "_change" then
                  change
                else
                  values(n)
              Vec.fromValues(schema(schema.names.indexOf(n)).ptype, Seq.fill(b.size)(v))
            case i =>
              b.column(i)
        }
        Batch(cols.toArray, b.size)
      }
    (p.inserts, p.deletes) match
      case (Some(i), None) =>
        withChange(i, "insert")
      case (None, Some(d)) =>
        withChange(d, "delete")
      case (Some(i), Some(d)) =>
        val change = ZSet.consolidate(
          ZSet.rowsOf(i.scan(ScanSpec()).toSeq),
          ZSet.rowsOf(d.scan(ScanSpec()).toSeq)
        )
        val keyOf = Option.when(key.nonEmpty)((r: ZSet.Row) => key.map(r).toIndexedSeq)
        val rows  = ZSet
          .pairByKey(change, keyOf)
          .map((r, label) => (r ++ (label +: p.values)).toIndexedSeq)
        if rows.isEmpty then
          Iterator.empty
        else
          val idx = names.map(schema.names.indexOf).toArray
          Iterator.single(ZSet.batchOf(schema, rows).select(idx))
      case (None, None) =>
        Iterator.empty

  end scanPart

end LogChangesTable
