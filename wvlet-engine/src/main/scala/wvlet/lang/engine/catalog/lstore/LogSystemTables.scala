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

/**
  * The catalog's own relations, queryable as `system.<name>` (`prod.system.<name>` for an attached
  * database): `tables`, `columns`, `partitions`, `snapshots`, and `commits`, read at one catalog
  * version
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
        "schema_version" -> PType.Int64,
        "parent_id"      -> PType.Str,
        "fork_version"   -> PType.Int64,
        "version"        -> PType.Int64,
        "row_count"      -> PType.Int64
      ),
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
        "schema_version" -> PType.Int64
      ),
    "snapshots" -> schemaOf("name" -> PType.Str, "table_id" -> PType.Str, "version" -> PType.Int64),
    "commits"   ->
      schemaOf(
        "tx_id"       -> PType.Str,
        "version"     -> PType.Int64,
        "author"      -> PType.Str,
        "kind"        -> PType.Str,
        "time_millis" -> PType.Int64
      )
  )

  /** Relation `name` of `view`, named `as`; None for an unknown relation */
  def table(name: String, view: CatalogView, as: String): Option[MemTable] = schemas
    .get(name.toLowerCase)
    .map { schema =>
      val rows: Seq[Seq[Any]] =
        name.toLowerCase match
          case "tables" =>
            view
              .tables
              .map { (id, t) =>
                Seq(
                  id.toString,
                  t.name,
                  t.schemaVersion.toLong,
                  t.parent.map(_.toString).orNull,
                  t.forkSeq.getOrElse(null),
                  view.change(id).map(_.lastChangeSeq).getOrElse(null),
                  rowsOf(view, id)
                )
              }
              .toSeq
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
                  p.schemaVersion.toLong
                )
              }
              .toSeq
          case "snapshots" =>
            view.snapshots.map((n, s) => Seq(n, s.table.map(_.toString).orNull, s.seq)).toSeq
          case _ =>
            view.commits.map((tx, c) => Seq(tx, c.seq, c.author, c.kind, c.timeMillis)).toSeq
      MemTable(as, schema, Seq(batchOf(schema, rows)), Nil)
    }

  private def rowsOf(view: CatalogReader, id: LogId): Long = view.files(id).map(_._2.file.rows).sum

  /** The columns of `show versions in <table>` */
  val versionsSchema: Schema = schemaOf(
    "version"   -> PType.Int64,
    "time"      -> PType.TimestampTz,
    "change"    -> PType.Str,
    "row_count" -> PType.Int64,
    "author"    -> PType.Str
  )

  /**
    * The versions of `view` that changed table `id`, newest first. A version can hold several
    * commits, so its change is read from the table before and after it, not from the commits' kinds
    */
  def versions(view: CatalogView, id: LogId, as: String): MemTable =
    val bySeq = view.commits.map(_._2).toSeq.groupBy(_.seq)
    val rows  = bySeq
      .keys
      .toSeq
      .sorted(using Ordering[Long].reverse)
      .flatMap { seq =>
        val after = view.past(seq)
        after
          .table(id)
          .filter(_ => after.change(id).exists(_.lastChangeSeq == seq))
          .map { row =>
            val commits = bySeq(seq)
            val files   = after.files(id)
            val ops     = commits.flatMap(_.kind.split(",")).toSet
            Seq(
              seq,
              commits.map(_.timeMillis).max * 1000L,
              changeOf(view.past(seq - 1), id, row, files.map(_._1).toSet, ops),
              files.map(_._2.file.rows).sum,
              commits.map(_.author).distinct.mkString(",")
            )
          }
      }
    MemTable(as, versionsSchema, Seq(batchOf(versionsSchema, rows)), Nil)

  // `ops` are the op names of every commit at the version, which may touch other tables too
  private def changeOf(
      before: CatalogView,
      id: LogId,
      row: TableRow,
      next: Set[FileId],
      ops: Set[String]
  ): String =
    before.table(id) match
      case None =>
        "create"
      case Some(old) if old.schemaVersion != row.schemaVersion =>
        "alter"
      case Some(old) =>
        val prev = before.files(id).map(_._1).toSet
        if prev == next then
          if old.name != row.name then
            "rename"
          else
            "properties"
        else if prev.subsetOf(next) then
          "append"
        else if prev.intersect(next).isEmpty && !ops("retire_files") then
          "replace"
        else
          "update"

  /** One batch of `rows`, each with a value (or null) per column of `schema` */
  def batchOf(schema: Schema, rows: Seq[Seq[Any]]): Batch = Batch(
    schema.fields.indices.map(i => Vec.fromValues(schema.fields(i).ptype, rows.map(_(i)))).toArray,
    rows.size
  )

end LogSystemTables
