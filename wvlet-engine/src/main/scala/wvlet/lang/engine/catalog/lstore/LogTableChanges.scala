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
import wvlet.lang.engine.incremental.FileDiff
import wvlet.lang.engine.incremental.ZSet
import wvlet.lang.engine.vector.*

import scala.collection.mutable

/**
  * The row changes of an L-Store table between two versions (`changes(t, from: a, to: b)`): each
  * transaction's added files as inserts and its retired files as deletes, taken against the files
  * the earlier transactions left (`txChange` and `changes_compose` in `ZSet.lean`), and the rows
  * its delete files newly hide or un-hide in the files it kept (`layerChange` in
  * `DeleteFiles.lean`). A compaction's files change no row and contribute nothing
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

  /**
    * The files of one change (a transaction, or for the net form the whole range): the data files
    * it added, read under the delete files `afterDels`; those it retired, read under `beforeDels`;
    * and those live on both sides whose applying delete files changed (`toggled`), whose rows
    * `afterDels` newly hides are deletes and whose rows it un-hides are inserts (`layerChange` in
    * `DeleteFiles.lean`). `deleteKeys` holds the key column ids of the delete files it added
    */
  case class TxFiles(
      c: Option[Changeset],
      added: Seq[(FileId, PartitionRow)],
      retired: Seq[(FileId, PartitionRow)],
      toggled: Seq[(FileId, PartitionRow)] = Nil,
      beforeDels: Seq[(FileId, PartitionRow)] = Nil,
      afterDels: Seq[(FileId, PartitionRow)] = Nil,
      deleteKeys: Seq[Seq[Int]] = Nil
  ):
    def isEmpty: Boolean = added.isEmpty && retired.isEmpty && toggled.isEmpty

  /**
    * The data files of `candidates` whose applying delete files differ between `before` and
    * `after`, pruned by key statistics with `pruning` as reads prune them
    */
  def toggledFiles(
      candidates: Seq[(FileId, PartitionRow)],
      before: Seq[(FileId, PartitionRow)],
      after: Seq[(FileId, PartitionRow)],
      pruning: Boolean
  ): Seq[(FileId, PartitionRow)] =
    if before.map(_._1) == after.map(_._1) then
      Nil
    else
      candidates.filter((f, p) =>
        LogDeletes.applying(f, p, before, pruning).map(_._1).toSet !=
          LogDeletes.applying(f, p, after, pruning).map(_._1).toSet
      )

  /** The net change between the files and delete files of two versions */
  def netFiles(
      start: Seq[(FileId, PartitionRow)],
      startDels: Seq[(FileId, PartitionRow)],
      end: Seq[(FileId, PartitionRow)],
      endDels: Seq[(FileId, PartitionRow)],
      pruning: Boolean
  ): TxFiles =
    val diff  = FileDiff.of(start.map(f => f._1 -> f), end.map(f => f._1 -> f))
    val gone  = diff.retired.map(_._1).toSet
    val kept  = start.filterNot(f => gone(f._1))
    val known = startDels.map(_._1).toSet
    TxFiles(
      None,
      diff.added,
      diff.retired,
      toggledFiles(kept, startDels, endDels, pruning),
      startDels,
      endDels,
      endDels.filterNot(d => known(d._1)).map(_._2.keys).distinct
    )

  /**
    * The files each changeset of `changesets` added to, retired from, and toggled in table `id`, in
    * commit order, starting from the live data files `start` and delete files `startDels` (`exists`
    * tells whether the table existed then). Each is taken against the files the earlier ones left,
    * those of its own batch included. A compaction (`RewriteFiles` and the add it names)
    * contributes nothing of its own: its output stays live, dated as the committer dates it, so a
    * delete file of the same transaction still hides its rows. A schema change contributes no
    * files, since every file is read in the columns at the range's end by column id
    * (`changes_compose_read` in `ZSet.lean`). A restore is the files it retires and adds; one that
    * brings back a dropped table starts with the files the table has then. Fails on a drop
    */
  def txFiles(
      catalog: LogCatalog,
      id: LogId,
      start: Seq[(FileId, PartitionRow)],
      startDels: Seq[(FileId, PartitionRow)],
      changesets: Seq[Changeset],
      name: String,
      pruning: Boolean,
      exists: Boolean
  ): Seq[TxFiles] =
    val live                                    = mutable.LinkedHashMap.from(start)
    val dels                                    = mutable.LinkedHashMap.from(startDels)
    var present                                 = exists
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
      val before    = dels.toSeq
      val liveFirst = live.keySet.toSet
      val added     = Seq.newBuilder[(FileId, PartitionRow)]
      val retired   = Seq.newBuilder[(FileId, PartitionRow)]
      val outputs   = mutable.Map.empty[Int, Seq[FileId]]
      val keys      = Seq.newBuilder[Seq[Int]]
      def add(ord: Int, fs: Seq[(FileId, PartitionRow)]): Unit =
        live ++= fs
        if rewrite(ord) then
          outputs(ord) = fs.map(_._1)
        else
          added ++= fs
      // The files of the table at the end of `c`'s batch that were there before `c`
      def inherit(c: Changeset, ord: Int): Unit =
        val view                 = catalog.at(c.seq)
        def inherited(f: FileId) = f.seq < c.seq || f.tx < c.ordinal
        dels ++= view.deleteFiles(id).filter((f, _) => inherited(f))
        add(ord, view.files(id).filter((f, _) => inherited(f)))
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
            case _: CreateTable if LogId(c.seq, c.ordinal, ord) == id =>
              present = true
            // A clone made after `from` starts with the rows and delete files it inherits, and so
            // does a restore of a dropped table, whose files stay through the drop
            case _: CloneTable if LogId(c.seq, c.ordinal, ord) == id =>
              present = true
              inherit(c, ord)
            case RestoreTable(`id`, _, _, _) if !present =>
              present = true
              inherit(c, ord)
            case RetireFiles(`id`, fs) =>
              fs.foreach { f =>
                live.remove(f) match
                  case Some(p) =>
                    retired += f -> p
                  case None =>
                    dels.remove(f)
              }
            case RetireAll(`id`) =>
              retired ++= live
              live.clear()
              dels.clear()
            case RewriteFiles(`id`, fs, out, applied) =>
              // The output dates its rows as the committer dates them (`compactSince`)
              val since = (fs.flatMap(f => live.get(f).map(_.sinceOf(f))) ++ applied).maxOption
              fs.foreach(f => live.remove(f).orElse(dels.remove(f)))
              outputs
                .getOrElse(out, Nil)
                .foreach(f => live.updateWith(f)(_.map(_.copy(since = Some(since.getOrElse(0L))))))
            case AddDeletes(`id`, schemaVersion, columns, file) =>
              dels += FileId(c.seq, c.ordinal, ord, 0) ->
                PartitionRow(file, schemaVersion, keys = columns)
              keys += columns
            case DropTable(`id`) =>
              throw unsupported(c, "is dropped")
            case _ =>
        }
      val after = dels.toSeq
      val kept  =
        live.toSeq.filter((f, _) => liveFirst(f)) ++
          outputs.values.flatten.flatMap(f => live.get(f).map(f -> _))
      val tx = TxFiles(
        Some(c),
        added.result(),
        retired.result(),
        toggledFiles(kept, before, after, pruning),
        before,
        after,
        keys.result().distinct
      )
      Option.when(!tx.isEmpty)(tx)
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
      deletes: Option[TableSource],
      key: Option[Seq[Int]] = None
  )

end LogTableChanges

/**
  * The result of `changes`: the table's columns (`base`), then [[LogTableChanges.changeFields]],
  * one part after another. A part with only inserts or only deletes streams its files; one with
  * both holds their rows to cancel the rows both sides share and pair updates by the part's key, or
  * else `key` (the positions of the key columns), as [[ZSet.pairByKey]] does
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
        val k       = p.key.getOrElse(key)
        val keyOf   = Option.when(k.nonEmpty)((r: ZSet.Row) => k.map(r).toIndexedSeq)
        val labeled = ZSet.pairByKey(change, keyOf)
        val rows    = keyOf
          .fold(labeled)(ZSet.updatesAdjacent(labeled, _))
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
