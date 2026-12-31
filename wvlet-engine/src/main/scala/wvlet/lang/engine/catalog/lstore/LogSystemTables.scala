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
import wvlet.lang.lstore.LogValue
import wvlet.lang.lstore.LogValue.*

import java.math.BigDecimal as JBigDecimal
import java.time.Instant
import java.time.LocalDate

/**
  * The catalog's own relations, queryable as `system.<name>` (`prod.system.<name>` for an attached
  * database): `tables`, `schemas`, `columns`, `partitions`, `partition_sets`, `snapshots`, and
  * `commits`, read at one catalog version, `changesets` (one row per transaction, see
  * [[LogChangesets]]), and the views `partition_stats` and `partition_set_stats` of the column
  * statistics of each data file and each partition set. `partitions` lists every data file, inline
  * or in a partition set. `roots` lists the partition sets of the catalog's latest root, which
  * holds the statistics of compacted files and changes no other relation. `dropped_tables` lists
  * the dropped tables `restore table` can still restore, and `subscriptions` the subscriptions of
  * the branch that aren't dropped, with how far each consumer lags now
  */
object LogSystemTables:
  private def schemaOf(columns: (String, PType)*): Schema = Schema(
    columns.map((n, t) => Field(n, t)).toIndexedSeq
  )

  /** The columns of each relation */
  val schemas: Map[String, Schema] = Map(
    "tables" ->
      schemaOf(
        "table_id"       -> PType.Str,
        "name"           -> PType.Str,
        "schema"         -> PType.Str,
        "schema_version" -> PType.Int64,
        "parent_id"      -> PType.Str,
        "fork_version"   -> PType.Int64,
        "version"        -> PType.Int64,
        "row_count"      -> PType.Int64
      ),
    "schemas" -> schemaOf("schema_id" -> PType.Str, "name" -> PType.Str),
    "columns" ->
      schemaOf(
        "table_id"       -> PType.Str,
        "schema_version" -> PType.Int64,
        "column_id"      -> PType.Int64,
        "name"           -> PType.Str,
        "data_type"      -> PType.Str
      ),
    "partitions" ->
      schemaOf(
        "table_id"       -> PType.Str,
        "file_id"        -> PType.Str,
        "path"           -> PType.Str,
        "rows"           -> PType.Int64,
        "bytes"          -> PType.Int64,
        "schema_version" -> PType.Int64,
        "checksum"       -> PType.Int64
      ),
    "partition_stats" ->
      schemaOf(
        "table_id"    -> PType.Str,
        "file_id"     -> PType.Str,
        "column_id"   -> PType.Int64,
        "column_name" -> PType.Str,
        "min"         -> PType.Str,
        "max"         -> PType.Str,
        "nulls"       -> PType.Int64
      ),
    "partition_sets" ->
      schemaOf(
        "table_id"       -> PType.Str,
        "set_id"         -> PType.Str,
        "path"           -> PType.Str,
        "files"          -> PType.Int64,
        "rows"           -> PType.Int64,
        "schema_version" -> PType.Int64,
        "checksum"       -> PType.Int64
      ),
    "partition_set_stats" ->
      schemaOf(
        "table_id"    -> PType.Str,
        "set_id"      -> PType.Str,
        "column_id"   -> PType.Int64,
        "column_name" -> PType.Str,
        "min"         -> PType.Str,
        "max"         -> PType.Str,
        "nulls"       -> PType.Int64
      ),
    "roots" ->
      schemaOf(
        "root_version" -> PType.Int64,
        "table_id"     -> PType.Str,
        "name"         -> PType.Str,
        "path"         -> PType.Str,
        "state"        -> PType.Str,
        "files"        -> PType.Int64,
        "rows"         -> PType.Int64
      ),
    "snapshots" -> schemaOf("name" -> PType.Str, "table_id" -> PType.Str, "version" -> PType.Int64),
    "dropped_tables" ->
      schemaOf(
        "name"             -> PType.Str,
        "schema"           -> PType.Str,
        "table_id"         -> PType.Str,
        "dropped_version"  -> PType.Int64,
        "dropped_at"       -> PType.TimestampTz,
        "row_count"        -> PType.Int64,
        "restorable_until" -> PType.TimestampTz
      ),
    "changesets"    -> LogChangesets.schema,
    "subscriptions" ->
      schemaOf(
        "name"           -> PType.Str,
        "tables"         -> PType.Str,
        "version"        -> PType.Int64,
        "state"          -> PType.Str,
        "max_lag_millis" -> PType.Int64,
        "lag_millis"     -> PType.Int64,
        "updated_millis" -> PType.Int64
      ),
    "commits" ->
      schemaOf(
        "tx_id"       -> PType.Str,
        "version"     -> PType.Int64,
        "author"      -> PType.Str,
        "kind"        -> PType.Str,
        "time_millis" -> PType.Int64
      )
  )

  /**
    * Relation `name` of `view`, named `as`; None for an unknown relation. `roots` lists `root`, the
    * latest root of the catalog `view` reads, and `dropped_tables` the rows of `dropped`. The
    * implicit schema `main` shows as `defaultSchema`, with no id
    */
  def table(
      name: String,
      view: CatalogView,
      as: String,
      root: Option[CatalogRoot] = None,
      dropped: => Seq[Seq[Any]] = Nil,
      defaultSchema: String = "main",
      subscriptions: => Seq[Seq[Any]] = Nil
  ): Option[MemTable] = schemas
    .get(name.toLowerCase)
    .map { schema =>
      val rows: Seq[Seq[Any]] =
        name.toLowerCase match
          case "tables" =>
            val tables  = view.tables.toSeq
            val changes = view.changes(tables.map(_._1))
            tables.map { (id, t) =>
              Seq(
                id.toString,
                t.name,
                t.schema.flatMap(view.schemaName).getOrElse(defaultSchema),
                t.schemaVersion.toLong,
                t.parent.map(_.toString).orNull,
                t.forkSeq.getOrElse(null),
                changes.get(id).map(_.lastChangeSeq).getOrElse(null),
                rowsOf(view, id)
              )
            }
          case "schemas" =>
            Seq(null, defaultSchema) +:
              view.schemaRows.sortBy((id, _) => id).map((id, n) => Seq(id.toString, n))
          case "columns" =>
            view
              .allColumns
              .map { case ((id, version, columnId), c) =>
                Seq(id.toString, version.toLong, columnId.toLong, c.name, c.dataType)
              }
              .toSeq
          case "partitions" =>
            view
              .partitions
              .map { case ((id, file), p) =>
                Seq(
                  id.toString,
                  file.toString,
                  p.file.path,
                  p.file.rows,
                  p.file.bytes,
                  p.schemaVersion.toLong,
                  p.file.checksum.getOrElse(null)
                )
              }
              .toSeq
          case "partition_stats" =>
            statsRows(
              view,
              view
                .partitions
                .map { case ((t, f), p) =>
                  (t, f.toString, p.file.stats)
                }
            )
          case "partition_sets" =>
            view
              .sets
              .map { case ((t, ptr), e) =>
                Seq(
                  t.toString,
                  ptr.toString,
                  e.set.path,
                  e.set.count.toLong,
                  e.set.rows,
                  e.schemaVersion.toLong,
                  e.set.checksum
                )
              }
              .toSeq
          case "partition_set_stats" =>
            statsRows(
              view,
              view
                .sets
                .map { case ((t, ptr), e) =>
                  (t, ptr.toString, e.set.stats)
                }
            )
          case "roots" =>
            rootRows(root, view)
          case "snapshots" =>
            view.snapshots.map((n, s) => Seq(n, s.table.map(_.toString).orNull, s.seq)).toSeq
          case "dropped_tables" =>
            dropped
          case "subscriptions" =>
            subscriptions
          case _ =>
            view.commits.map((tx, c) => Seq(tx, c.seq, c.author, c.kind, c.timeMillis)).toSeq
      MemTable(as, schema, Seq(batchOf(schema, rows)), Nil)
    }

  /** The rows of `system.roots`: one per set of `root`; a table dropped since keeps no name */
  def rootRows(root: Option[CatalogRoot], view: CatalogView): Seq[Seq[Any]] =
    val names = view.tables.map((id, t) => id -> t.name).toMap
    for
      r        <- root.toSeq
      (id, tr) <- r.tables.toSeq.sortBy(_._1)
      s        <- tr.sets
    yield
      val state =
        if s.live then
          "live"
        else
          "history"
      Seq(
        r.seq,
        id.toString,
        names.get(id).orNull,
        s.set.path,
        state,
        s.set.count.toLong,
        s.set.rows
      )

  /**
    * The rows of `system.dropped_tables`: the tables of branch `c` dropped at or before `head` that
    * `restore table` can still restore, newest drop first. `restorable_until` is when expiry may
    * delete the table's files: its drop's `dropped_days` when it is the latest drop of its name, or
    * the regular window of the version before the drop, whichever is later; null when kept forever
    */
  def droppedRows(c: LogCatalog, head: Long, defaultSchema: String = "main"): Seq[Seq[Any]] =
    val record = c.retention
    val policy = record.policy
    val floor  = record.floorOf(c.branchId)
    val drops  = CatalogExpiry.dropped(c, head)
    val latest = drops.groupBy(_.nameKey).values.map(_.maxBy(d => (d.seq, d.id)).id).toSet
    val times  = CatalogExpiry.timesOf(c, head).toMap
    drops
      .filter(d => !d.workspace && floor.of(d.id) < d.seq)
      .reverse
      .map { d =>
        val own     = RetentionPolicy.ofTable(d.properties, policy)
        val p       = own.getOrElse(policy)
        val regular = RetentionPolicy.plus(times.getOrElse(d.seq - 1, d.timeMillis), p.windowMillis)
        val until   =
          // Its own policy counts its own changes, and a dropped table has no more of them
          if own.exists(_.versions >= 2) then
            Long.MaxValue
          else if latest.contains(d.id) then
            regular.max(RetentionPolicy.plus(d.timeMillis, policy.droppedWindowMillis))
          else
            regular
        val before = c.at(d.seq - 1)
        Seq(
          d.name,
          d.schema.flatMap(before.schemaName).getOrElse(defaultSchema),
          d.id.toString,
          d.seq,
          d.timeMillis * 1000L,
          rowsOf(before, d.id),
          if until < Long.MaxValue then
            until * 1000L
          else
            null
        )
      }

  end droppedRows

  /**
    * The rows of `system.subscriptions`: the subscriptions of branch `c` that aren't dropped, by
    * name, with the names of the tables each follows (`*` for every table) and its lag at `now`
    */
  def subscriptionRows(
      c: LogCatalog,
      now: Long = System.currentTimeMillis(),
      defaultSchema: String = "main"
  ): Seq[Seq[Any]] =
    val subs = LogSubscriptions.of(c)
    if subs.isEmpty then
      Nil
    else
      val head  = c.head
      val view  = c.at(head)
      val times = CatalogExpiry.timesOf(c, head)
      // As `create subscription` takes it; the id of a dropped one
      def nameOf(id: LogId): String =
        view
          .table(id)
          .map(t => (t.schema, t.name))
          .orElse(view.workspace(id).map(w => (w.schema, w.name)))
          .fold(id.toString)((schema, name) =>
            schema
              .flatMap(view.schemaName)
              .filter(_ != defaultSchema)
              .fold(name)(s => s"${s}.${name}")
          )
      subs.map { s =>
        val tables =
          if s.tables.isEmpty then
            "*"
          else
            s.tables.map(nameOf).mkString(", ")
        val lag =
          if s.isLive then
            LogSubscriptions.lagMillis(c, s, head, times, now)
          else
            null
        Seq(s.name, tables, s.version, s.state.toString, s.maxLagMillis, lag, s.timeMillis)
      }
    end if

  end subscriptionRows

  // The rows of table `id`, null when delete files may hide some of those its files hold
  private def rowsOf(view: CatalogView, id: LogId): Any = rowsOf(view.files(id).toSeq, view, id)

  private def rowsOf(files: Seq[(FileId, PartitionRow)], view: CatalogView, id: LogId): Any =
    val deletes = view.deleteFiles(id)
    if deletes.nonEmpty &&
      files.exists((f, p) => LogDeletes.applying(f, p, deletes, pruning = true).nonEmpty)
    then
      null
    else
      files.map(_._2.file.rows).sum

  /** The columns of `show versions in <table>` */
  val versionsSchema: Schema = schemaOf(
    "version"   -> PType.Int64,
    "time"      -> PType.TimestampTz,
    "change"    -> PType.Str,
    "row_count" -> PType.Int64,
    "author"    -> PType.Str,
    "expired"   -> PType.Bool
  )

  /**
    * The versions of `view` that changed table `id`, newest first. A version can hold several
    * commits, so its change is read from the table before and after it, not from the commits'
    * kinds. A version below `floor` that no snapshot in `pinned` names has expired: its files may
    * be gone, so its row count is null and its change is read from the commits' kinds. `changesOf`
    * gives what each of some versions did to this table ([[LogChangesets.relations]]), without
    * those whose batch is truncated. It is asked only for restores and rewrites, which the files
    * don't tell
    */
  def versions(
      view: CatalogView,
      id: LogId,
      as: String,
      floor: Long = 0L,
      pinned: Set[Long] = Set.empty,
      changesOf: Seq[Long] => Map[Long, Set[String]] = _ => Map.empty
  ): MemTable =
    def readable(seq: Long): Boolean = seq >= floor || pinned.contains(seq)
    val bySeq                        = view.commits.map(_._2).toSeq.groupBy(_.seq)
    val changedAt                    = view.changeSeqs(id)
    val seqs                         = bySeq.keys.filter(changedAt).toSeq
    val opsAt = seqs.map(seq => seq -> bySeq(seq).flatMap(_.kind.split(",")).toSet).toMap
    val asked = seqs.filter(seq => opsAt(seq)("restore_table") || opsAt(seq)("rewrite_files"))
    val told  =
      if asked.isEmpty then
        Map.empty
      else
        changesOf(asked.sorted)
    val rows = seqs
      .sorted(using Ordering[Long].reverse)
      .flatMap { seq =>
        val after = view.past(seq)
        after
          .table(id)
          .map { row =>
            val commits = bySeq(seq)
            val all     = opsAt(seq)
            // The commits may have done these to other tables
            val ops =
              told
                .get(seq)
                .fold(all)(own =>
                  all -- Seq("restore_table", "rewrite_files", "retire_files", "retire_all") ++
                    Seq(
                      "restore" -> "restore_table",
                      "rewrite" -> "rewrite_files",
                      "delete"  -> "retire_files",
                      "update"  -> "retire_files",
                      "replace" -> "retire_all"
                    ).collect {
                      case (change, op) if own(change) =>
                        op
                    }
                )
            val before = view.past(seq - 1)
            val files  = Option.when(readable(seq))(after.files(id).toSeq)
            val change =
              files match
                case Some(fs) if seq == 0 || readable(seq - 1) =>
                  changeOf(before, after, id, row, fs.map(_._1).toSet, ops)
                case _ =>
                  changeByOps(before, row, id, ops)
            Seq(
              seq,
              commits.map(_.timeMillis).max * 1000L,
              change,
              files.map(rowsOf(_, after, id)).orNull,
              commits.map(_.author).distinct.mkString(","),
              !readable(seq)
            )
          }
      }
    MemTable(as, versionsSchema, Seq(batchOf(versionsSchema, rows)), Nil)

  end versions

  // A data compaction (`rewrite_files`) with no other retire at the version: the rows stay
  private def rewriteOnly(ops: Set[String]): Boolean =
    ops("rewrite_files") && !ops("retire_files") && !ops("retire_all")

  private def isRenamed(old: TableRow, row: TableRow): Boolean =
    (old.schema, old.name) != (row.schema, row.name)

  // The change of a version whose files, or those before it, may have expired
  private def changeByOps(before: CatalogView, row: TableRow, id: LogId, ops: Set[String]): String =
    before.table(id) match
      case _ if ops("restore_table") =>
        "restore"
      case None =>
        "create"
      case Some(old) if old.schemaVersion != row.schemaVersion =>
        "alter"
      case Some(old) if isRenamed(old, row) =>
        "rename"
      case _ if rewriteOnly(ops) =>
        "rewrite"
      case _ if ops("add_deletes") =>
        "update"
      case _ if ops("retire_all") =>
        "replace"
      case _ if ops("retire_files") =>
        "update"
      case _ if ops("add_files") || ops("attach_partition_set") =>
        "append"
      case _ =>
        "properties"

  // `ops` are the op names of every commit at the version, which may touch other tables too
  private def changeOf(
      before: CatalogView,
      after: CatalogView,
      id: LogId,
      row: TableRow,
      next: Set[FileId],
      ops: Set[String]
  ): String =
    before.table(id) match
      case _ if ops("restore_table") =>
        "restore"
      case None =>
        "create"
      case Some(old) if old.schemaVersion != row.schemaVersion =>
        "alter"
      case Some(old) =>
        val prev    = before.files(id).map(_._1).toSet
        val deletes = after.deleteFiles(id).map(_._1).toSet -- before.deleteFiles(id).map(_._1)
        if deletes.nonEmpty && !(ops("retire_all") && prev.intersect(next).isEmpty) then
          "update"
        else if prev == next then
          if isRenamed(old, row) then
            "rename"
          else
            "properties"
        else if prev.subsetOf(next) then
          "append"
        else if rewriteOnly(ops) then
          "rewrite"
        else if prev.intersect(next).isEmpty && !ops("retire_files") then
          "replace"
        else
          "update"

  // One row per file and column with statistics; a column's name and type are those of the latest
  // schema version holding it
  private def statsRows(
      view: CatalogView,
      files: Iterator[(LogId, String, Seq[ColumnStats])]
  ): Seq[Seq[Any]] =
    val columns =
      view
        .allColumns
        .toSeq
        .sortBy { case ((_, version, _), _) =>
          version
        }
        .map { case ((t, _, id), c) =>
          (t, id) -> c
        }
        .toMap
    files
      .flatMap { (t, file, stats) =>
        stats.map { s =>
          val c = columns.get((t, s.columnId))
          Seq(
            t.toString,
            file,
            s.columnId.toLong,
            c.map(_.name).orNull,
            display(s.min, c.map(_.dataType)),
            display(s.max, c.map(_.dataType)),
            s.nulls
          )
        }
      }
      .toSeq

  end statsRows

  // A statistic as text in the column's type: dates and timestamps as such, decimals scaled
  private def display(v: LogValue, dataType: Option[String]): String =
    (v, dataType.map(LogWarehouse.ptypeOf)) match
      case (NullValue, _) =>
        null
      case (LongValue(x), Some(PType.Date)) =>
        LocalDate.ofEpochDay(x).toString
      case (LongValue(x), Some(PType.Timestamp | PType.TimestampTz)) =>
        Instant
          .ofEpochSecond(Math.floorDiv(x, 1000000L), Math.floorMod(x, 1000000L) * 1000L)
          .toString
      case (LongValue(x), Some(PType.Decimal(_, scale))) =>
        JBigDecimal.valueOf(x, scale).toPlainString
      case (LongValue(x), _) =>
        x.toString
      case (DoubleValue(x), _) =>
        x.toString
      case (StringValue(x), _) =>
        x
      case (BoolValue(x), _) =>
        x.toString
      case (other, _) =>
        other.toString

  /** One batch of `rows`, each with a value (or null) per column of `schema` */
  def batchOf(schema: Schema, rows: Seq[Seq[Any]]): Batch = Batch(
    schema.fields.indices.map(i => Vec.fromValues(schema.fields(i).ptype, rows.map(_(i)))).toArray,
    rows.size
  )

end LogSystemTables
