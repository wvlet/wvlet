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
import wvlet.lang.engine.vector.Batch
import wvlet.lang.engine.vector.Schema
import wvlet.lang.engine.vector.ValueOps
import wvlet.uni.json.JSON

/**
  * Options of a data compaction (`call rewrite_files()`): files under `smallBytes` are merged, in
  * file id order, into files of up to `targetBytes` (by the merged files' sizes), sorted by
  * `sortBy` when given, else by the table property `rewrite.sort_by`. `tiered` (the automatic
  * rewrite) merges only the newest run of small files, taking an older file only into newer files
  * at least half as large, so a byte is rewritten a logarithmic number of times. With
  * `deleteCoverage`, a rewrite picks instead, whatever their size, the data files whose delete
  * files may hide at least that fraction of their rows, by the delete files' row counts and key
  * statistics; with 0, every data file dated before a live delete file, so the rewrite retires
  * every delete file
  */
case class RewriteOptions(
    smallBytes: Long = RewriteOptions.DefaultSmallBytes,
    targetBytes: Long = RewriteOptions.DefaultTargetBytes,
    sortBy: Option[Seq[String]] = None,
    tiered: Boolean = false,
    deleteCoverage: Option[Double] = None
):
  def withDeleteCoverage(fraction: Double): RewriteOptions = copy(deleteCoverage = Some(fraction))
  def noDeleteCoverage(): RewriteOptions                   = copy(deleteCoverage = None)
  def withTiered(enabled: Boolean): RewriteOptions         = copy(tiered = enabled)
  def withSmallBytes(bytes: Long): RewriteOptions          = copy(smallBytes = bytes)
  def withTargetBytes(bytes: Long): RewriteOptions         = copy(targetBytes = bytes)
  def withSortBy(columns: Seq[String]): RewriteOptions     = copy(sortBy = Some(columns))
  def noSortBy(): RewriteOptions                           = copy(sortBy = None)

object RewriteOptions:
  /** Files under this many bytes are small */
  val DefaultSmallBytes: Long = 32L * 1024 * 1024

  /** A merged file takes small files up to this many bytes */
  val DefaultTargetBytes: Long = 128L * 1024 * 1024

  /** A write rewrites its table once the table has more small inline files than this */
  val DefaultTriggerFiles: Int = 32

  /** The table property naming the columns merged files are sorted by, comma-separated */
  val SortByProperty: String = "rewrite.sort_by"

/**
  * What a rewrite did to one table: its live files and bytes before and after, and the version it
  * committed (None when nothing was merged)
  */
case class TableRewrite(
    table: String,
    version: Option[Long],
    filesBefore: Int,
    bytesBefore: Long,
    filesAfter: Int,
    bytesAfter: Long,
    filesMerged: Int
):
  def toJSONValue: JSON.JSONValue = JSON.JSONObject(
    Seq(
      "table"        -> JSON.JSONString(table),
      "version"      -> version.map(JSON.JSONLong(_)).getOrElse(JSON.JSONNull()),
      "files_before" -> JSON.JSONLong(filesBefore),
      "files_after"  -> JSON.JSONLong(filesAfter),
      "bytes_before" -> JSON.JSONLong(bytesBefore),
      "bytes_after"  -> JSON.JSONLong(bytesAfter),
      "files_merged" -> JSON.JSONLong(filesMerged)
    )
  )

/** The result of `call add_files(...)`; `skipped` files were in the table already */
case class AddedFiles(
    table: String,
    version: Option[Long],
    files: Int,
    rows: Long,
    bytes: Long,
    skipped: Int
):
  def toJSON: String =
    JSON
      .JSONObject(
        Seq(
          "table"         -> JSON.JSONString(table),
          "version"       -> version.map(JSON.JSONLong(_)).getOrElse(JSON.JSONNull()),
          "files_added"   -> JSON.JSONLong(files),
          "rows_added"    -> JSON.JSONLong(rows),
          "bytes_added"   -> JSON.JSONLong(bytes),
          "files_skipped" -> JSON.JSONLong(skipped)
        )
      )
      .toJSON

/** The result of `call remove_files(...)` */
case class RemovedFiles(table: String, version: Option[Long], files: Int, rows: Long):
  def toJSON: String =
    JSON
      .JSONObject(
        Seq(
          "table"         -> JSON.JSONString(table),
          "version"       -> version.map(JSON.JSONLong(_)).getOrElse(JSON.JSONNull()),
          "files_removed" -> JSON.JSONLong(files),
          "rows_removed"  -> JSON.JSONLong(rows)
        )
      )
      .toJSON

/** The result of `call rewrite_files()` */
case class FileRewriteResult(tables: Seq[TableRewrite]):
  /**
    * `{"tables": [{"table": "events", "version": 12, "files_before": 40, "files_after": 2, ...}]}`
    */
  def toJSON: String =
    JSON.JSONObject(Seq("tables" -> JSON.JSONArray(tables.map(_.toJSONValue).toIndexedSeq))).toJSON

/**
  * Data compaction of L-Store tables: which files a rewrite merges and how it orders their rows.
  * [[LogWarehouse.rewriteFiles]] commits each group as `AddFiles` (or a partition set) of one
  * merged file plus `RewriteFiles` of the group, with no condition (design/engine.md, L-Store)
  */
object FileRewrite:
  /**
    * The groups of small live files a rewrite merges, in file id order: consecutive small files up
    * to `targetBytes` each, and only groups of two or more or with a file outside the database,
    * which becomes Parquet. A tiered rewrite walks from the newest file and starts a new group at
    * an older file more than twice the group so far; when that leaves nothing to merge, it groups
    * as an untiered one does
    */
  def groups(
      files: Seq[(FileId, PartitionRow)],
      options: RewriteOptions,
      deletes: Seq[(FileId, PartitionRow)] = Nil
  ): Seq[Seq[(FileId, PartitionRow)]] =
    options.deleteCoverage match
      case Some(fraction) =>
        covered(files, deletes, fraction, options.targetBytes)
      case None =>
        bySize(files, options)

  /**
    * The groups of files that delete files may hide at least `fraction` of the rows of (estimated
    * by the rows of the delete files that apply to each), in file id order up to `targetBytes`
    * each; with 0, every file a delete file is dated after, whatever the key statistics. A group
    * may hold a single file: rewriting it drops the rows its delete files hide
    */
  def covered(
      files: Seq[(FileId, PartitionRow)],
      deletes: Seq[(FileId, PartitionRow)],
      fraction: Double,
      targetBytes: Long
  ): Seq[Seq[(FileId, PartitionRow)]] =
    val picked = files
      .filter { (f, p) =>
        if fraction <= 0 then
          LogDeletes.applying(f, p, deletes, pruning = false).nonEmpty
        else
          val hidden = LogDeletes.applying(f, p, deletes, pruning = true).map(_._2.file.rows).sum
          hidden > 0 && hidden >= fraction * p.file.rows
      }
      .sortBy(_._1)
    val out   = Seq.newBuilder[Seq[(FileId, PartitionRow)]]
    var group = Vector.empty[(FileId, PartitionRow)]
    var bytes = 0L
    picked.foreach { f =>
      val b = f._2.file.bytes
      if group.nonEmpty && bytes + b > targetBytes then
        out += group
        group = Vector.empty
        bytes = 0L
      group :+= f
      bytes += b
    }
    if group.nonEmpty then
      out += group
    out.result()

  end covered

  private def bySize(
      files: Seq[(FileId, PartitionRow)],
      options: RewriteOptions
  ): Seq[Seq[(FileId, PartitionRow)]] =
    // An asked-for rewrite turns every file outside the database into Parquet, whatever its size;
    // the automatic one leaves them where they are
    val small = files
      .filter((_, p) =>
        if p.file.isExternal then
          !options.tiered
        else
          p.file.bytes < options.smallBytes
      )
      .sortBy(_._1)
    val tiers =
      if options.tiered then
        tiered(small, options.targetBytes)
      else
        Nil
    if tiers.nonEmpty then
      tiers
    else
      plain(small, options.targetBytes)

  // The newest run of small files: the newest two, then each older file at most twice the run so
  // far. Only the newest run, so no unmerged file sits between merged ones and moves before them
  private def tiered(
      small: Seq[(FileId, PartitionRow)],
      targetBytes: Long
  ): Seq[Seq[(FileId, PartitionRow)]] =
    var group = List.empty[(FileId, PartitionRow)]
    var bytes = 0L
    small
      .reverseIterator
      .takeWhile { f =>
        val b    = f._2.file.bytes
        val take = (group.size < 2 || b <= 2 * bytes) && bytes + b <= targetBytes
        if take then
          group = f :: group
          bytes += b
        take
      }
      .foreach(_ => ())
    if group.size >= 2 then
      Seq(group)
    else
      Nil

  private def plain(
      small: Seq[(FileId, PartitionRow)],
      targetBytes: Long
  ): Seq[Seq[(FileId, PartitionRow)]] =
    val out   = Seq.newBuilder[Seq[(FileId, PartitionRow)]]
    var group = Vector.empty[(FileId, PartitionRow)]
    var bytes = 0L
    small.foreach { f =>
      val b = f._2.file.bytes
      if group.nonEmpty && bytes + b > targetBytes then
        out += group
        group = Vector.empty
        bytes = 0L
      group :+= f
      bytes += b
    }
    if group.nonEmpty then
      out += group
    out.result().filter(g => g.size >= 2 || g.exists(_._2.file.isExternal))

  /**
    * The delete files that, after a rewrite of `rewritten` into files dated from `dated`, hide no
    * row of a live data file: every data file left is dated from them or later
    */
  def appliedDeletes(
      files: Seq[(FileId, PartitionRow)],
      deletes: Seq[(FileId, PartitionRow)],
      rewritten: Set[FileId],
      dated: Seq[Long]
  ): Seq[(FileId, PartitionRow)] =
    val since =
      files.filterNot((f, _) => rewritten.contains(f)).map((f, p) => p.sinceOf(f)) ++ dated
    val first = since.minOption.getOrElse(Long.MaxValue)
    deletes.filter((d, _) => first >= d.seq)

  /** The sort columns of `sortBy`, checked against the schema */
  def sortColumns(schema: Schema, sortBy: Seq[String]): Seq[Int] = sortBy.map { c =>
    val i = schema.names.indexWhere(_.equalsIgnoreCase(c))
    if i < 0 then
      throw StatusCode
        .COLUMN_NOT_FOUND
        .newException(s"Column ${c} to sort merged files by is not found")
    i
  }

  /** Parses the `rewrite.sort_by` property: comma-separated column names */
  def parseSortBy(value: String): Seq[String] =
    value.split(",").map(_.trim).filter(_.nonEmpty).toSeq

  private val chunkRows = 64 * 1024

  /**
    * The rows of `batches` in batches of at most 64K rows, sorted by columns `sortBy` (ascending,
    * nulls last) when given; the sort is stable, so ties keep their order
    */
  def ordered(schema: Schema, batches: Seq[Batch], sortBy: Seq[Int]): Seq[Batch] =
    ordered(Batch.concat(schema, batches.filter(_.size > 0)), sortBy).toSeq

  /**
    * The rows of `all` in batches of at most 64K rows, sorted by columns `sortBy` as [[ordered]]
    * does, each gathered only when the iterator reaches it
    */
  def ordered(all: Batch, sortBy: Seq[Int]): Iterator[Batch] =
    val n      = all.size
    val idx    = Array.range(0, n)
    val sorted =
      if sortBy.isEmpty then
        idx
      else
        val cols                  = sortBy.map(all.column)
        val boxed: Array[Integer] = idx.map(Integer.valueOf)
        java
          .util
          .Arrays
          .sort(
            boxed,
            (a: Integer, b: Integer) =>
              var c = 0
              var k = 0
              while c == 0 && k < cols.size do
                val v = cols(k)
                c =
                  (v.isNull(a), v.isNull(b)) match
                    case (true, true) =>
                      0
                    case (true, false) =>
                      1
                    case (false, true) =>
                      -1
                    case _ =>
                      ValueOps.compare(v.get(a), v.get(b))
                k += 1
              c
          )
        boxed.map(_.intValue)
    (0 until n by chunkRows)
      .iterator
      .map { from =>
        val m = math.min(chunkRows, n - from)
        all.gather(sorted.slice(from, from + m), m)
      }

  end ordered

end FileRewrite
