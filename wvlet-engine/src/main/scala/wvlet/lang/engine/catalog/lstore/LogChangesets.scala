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

import wvlet.lang.engine.catalog.MemTable
import wvlet.lang.engine.vector.*
import wvlet.lang.lstore.LogBatch
import wvlet.lang.lstore.LogTransaction

/**
  * Changesets: the committed transactions of a branch, one per `(version, tx_ordinal)`, read from
  * the log's batches. Group commit puts several transactions in one version, and `tx_ordinal` is
  * their order in it, which replay applies them in.
  */
object LogChangesets:
  import CatalogOp.*

  /** The columns of `system.changesets` */
  val schema: Schema = Schema(
    IndexedSeq(
      Field("version", PType.Int64),
      Field("tx_ordinal", PType.Int64),
      Field("tx_id", PType.Str),
      Field("author", PType.Str),
      Field("time", PType.TimestampTz),
      Field("message", PType.Str),
      Field("merge_from", PType.Str),
      Field("relations", PType.ListT(PType.ListT(PType.Str))),
      Field("metadata", PType.ListT(PType.ListT(PType.Str)))
    )
  )

  /** One transaction of a version, with the batch it was committed in */
  case class Changeset(seq: Long, ordinal: Int, batch: LogBatch, tx: LogTransaction):
    /** The transaction's operations, with relative ids resolved to this transaction's */
    lazy val operations: Seq[CatalogOp] = tx.operations.map(CatalogCodec.decode).map(resolve)

    /** The absolute id of `id` as this transaction names it */
    def idOf(id: LogId): LogId =
      if id.isRelative then
        LogId(seq, ordinal, id.ord)
      else
        id

    /** The absolute id of file `f`: one of this transaction's own files has seq 0 */
    def fileOf(f: FileId): FileId =
      if f.seq == 0 then
        FileId(seq, ordinal, f.op, f.n)
      else
        f

    private def resolve(op: CatalogOp): CatalogOp =
      op match
        case o: DropTable =>
          o.copy(table = idOf(o.table))
        case o: RenameTable =>
          o.copy(table = idOf(o.table))
        case o: SetSchema =>
          o.copy(table = idOf(o.table))
        case o: AddFiles =>
          o.copy(table = idOf(o.table))
        case o: AttachPartitionSet =>
          o.copy(table = idOf(o.table))
        case o: RetireFiles =>
          o.copy(table = idOf(o.table), files = o.files.map(fileOf))
        case o: RetireAll =>
          o.copy(table = idOf(o.table))
        case o: SetProperties =>
          o.copy(table = idOf(o.table))
        case o: RestoreTable =>
          o.copy(table = idOf(o.table))
        case o: RewriteFiles =>
          o.copy(table = idOf(o.table), files = o.files.map(fileOf))
        case o: AddDeletes =>
          o.copy(table = idOf(o.table))
        case o: DropSchema =>
          o.copy(schema = idOf(o.schema))
        case o: RenameSchema =>
          o.copy(schema = idOf(o.schema))
        case o: PutFiles =>
          o.copy(workspace = idOf(o.workspace))
        case o: DeleteFiles =>
          o.copy(workspace = idOf(o.workspace))
        case o: MergeFrom =>
          o.copy(relations = o.relations.map(r => r.copy(id = idOf(r.id))))
        case other =>
          other

    /** The transaction's `CommitMessage`, if any */
    def message: Option[String] = operations.collectFirst { case CommitMessage(m) =>
      m
    }

    /** The transaction's `TransactionMetadata` as `[key, value]` pairs sorted by key, if any */
    def metadata: Option[Seq[Seq[String]]] = operations.collectFirst {
      case TransactionMetadata(m) =>
        m.toSeq.sorted.map((k, v) => Seq(k, v))
    }

    /** The merge the transaction records, if any */
    def merge: Option[MergeFrom] = operations.collectFirst { case m: MergeFrom =>
      m
    }

  end Changeset

  /**
    * The changesets of versions `from + 1` to `to` of `catalog`, in commit order. The versions must
    * be at or above the horizon, where every batch is kept
    */
  def read(catalog: LogCatalog, from: Long, to: Long): Seq[Changeset] = catalog
    .batches(from + 1, to)
    .flatMap { (seq, batch) =>
      batch.transactions.zipWithIndex.map((tx, i) => Changeset(seq, i, batch, tx))
    }

  /**
    * The first version whose batch `catalog` still keeps, as of `view`. Truncation deletes batches
    * below the latest horizon, which a pinned view may not know yet. A branch reads its parent's
    * batches up to its fork, which the parent keeps only from the branch's floor
    */
  def firstKept(catalog: LogCatalog, view: CatalogView): Long =
    val parentKept = catalog.branchInfo.fold(1L)(b => catalog.floor.floor min (b.forkSeq + 1))
    Seq(view.horizon, catalog.latest.horizon, parentKept, 1L).max

  /**
    * `system.changesets` of `view`, newest first. Versions at or above the latest horizon come from
    * the batches, with each transaction's relations; below it, from the commit rows the catalog
    * keeps, whose `tx_ordinal`, `relations`, and `metadata` are null
    */
  def table(catalog: LogCatalog, view: CatalogView, as: String, defaultSchema: String): MemTable =
    val first = firstKept(catalog, view)
    val kept  = read(catalog, first - 1, view.seq).map { c =>
      Seq(
        c.seq,
        c.ordinal.toLong,
        c.tx.txId,
        c.tx.author,
        c.batch.timeMillis * 1000L,
        c.message.orNull,
        c.merge.map(m => s"${m.name}@${m.seq}").orNull,
        relations(view, c, defaultSchema),
        c.metadata.orNull
      )
    }
    val older =
      view
        .commits
        .collect {
          case (tx, c) if c.seq < first =>
            Seq(c.seq, null, tx, c.author, c.timeMillis * 1000L, null, null, null, null)
        }
        .toSeq
    val rows = (kept ++ older).sortBy(r =>
      (-r(0).asInstanceOf[Long], -Option(r(1)).map(_.asInstanceOf[Long]).getOrElse(0L))
    )
    MemTable(as, schema, Seq(LogSystemTables.batchOf(schema, rows)), Nil)

  end table

  /**
    * The relations a changeset changed: `[relation id, name, kind, change]` per relation, in the
    * order the transaction first names them. `kind` is `table`, `workspace`, `schema`, or
    * `snapshot`; a table's changes are joined by commas, with an append and a delete in one
    * transaction shown as `update`, and one that retires every file as `replace`, as
    * `show versions` names them
    */
  def relations(view: CatalogView, c: Changeset, defaultSchema: String): Seq[Seq[String]] =
    val after     = view.past(c.seq)
    val before    = view.past(c.seq - 1)
    val ops       = c.operations
    val rewritten =
      ops
        .collect {
          case RewriteFiles(_, _, added, _) if added >= 0 =>
            added
        }
        .toSet
    val entries = ops
      .zipWithIndex
      .flatMap { (op, ord) =>
        // A relation operation names a workspace or a table
        def table(id: LogId, change: String) =
          if after.workspace(id).orElse(before.workspace(id)).isDefined then
            Some(("workspace", id, change))
          else
            Some(("table", id, change))
        op match
          case _: CreateTable =>
            table(LogId(c.seq, c.ordinal, ord), "create")
          case _: CloneTable =>
            table(LogId(c.seq, c.ordinal, ord), "create")
          case DropTable(t) =>
            table(t, "drop")
          case RenameTable(t, _, _) =>
            table(t, "rename")
          case SetSchema(t, _, _) =>
            table(t, "alter")
          case AddFiles(t, _, _) if !rewritten(ord) =>
            table(t, "append")
          case AttachPartitionSet(t, _, _) if !rewritten(ord) =>
            table(t, "append")
          case _: AddFiles | _: AttachPartitionSet =>
            None
          case RetireFiles(t, _) =>
            table(t, "delete")
          case RetireAll(t) =>
            table(t, "replace")
          case AddDeletes(t, _, _, _) =>
            table(t, "delete")
          case RewriteFiles(t, _, _, _) =>
            table(t, "rewrite")
          case SetProperties(t, _) =>
            table(t, "properties")
          case RestoreTable(t, _, _, _) =>
            table(t, "restore")
          case _: CreateSnapshot =>
            Some(("snapshot", LogId(c.seq, c.ordinal, ord), "create"))
          case _: CreateSchema =>
            Some(("schema", LogId(c.seq, c.ordinal, ord), "create"))
          case DropSchema(s) =>
            Some(("schema", s, "drop"))
          case RenameSchema(s, _) =>
            Some(("schema", s, "rename"))
          case _: CreateWorkspace =>
            Some(("workspace", LogId(c.seq, c.ordinal, ord), "create"))
          case PutFiles(w, _) =>
            Some(("workspace", w, "put"))
          case DeleteFiles(w, _) =>
            Some(("workspace", w, "delete"))
          case _ =>
            None
        end match
      }
    val snapshotNames =
      ops
        .zipWithIndex
        .collect { case (CreateSnapshot(name, _, _), ord) =>
          LogId(c.seq, c.ordinal, ord) -> name
        }
        .toMap
    def qualified(schema: Option[LogId], name: String): String =
      schema.flatMap(s => after.schemaName(s).orElse(before.schemaName(s))) match
        case Some(s) if s != defaultSchema =>
          s"${s}.${name}"
        case _ =>
          name
    def tableName(id: LogId): String =
      after.table(id).orElse(before.table(id)).map(t => qualified(t.schema, t.name)).orNull
    def schemaName(id: LogId): String    = after.schemaName(id).orElse(before.schemaName(id)).orNull
    def workspaceName(id: LogId): String =
      after.workspace(id).orElse(before.workspace(id)).map(w => qualified(w.schema, w.name)).orNull
    val groups = entries.groupBy(e => (e._1, e._2))
    entries
      .map(e => (e._1, e._2))
      .distinct
      .map { case k @ (kind, id) =>
        val es      = groups(k)
        val changes = es.map(_._3).distinct
        val merged  =
          if changes.contains("replace") then
            changes.filterNot(c => c == "append" || c == "delete")
          else if changes.contains("append") && changes.contains("delete") then
            changes.filterNot(c => c == "append" || c == "delete") :+ "update"
          else
            changes
        val name =
          kind match
            case "table" =>
              tableName(id)
            case "schema" =>
              schemaName(id)
            case "workspace" =>
              workspaceName(id)
            case _ =>
              snapshotNames.get(id).orNull
        Seq(id.toString, name, kind, merged.mkString(","))
      }

  end relations

end LogChangesets
