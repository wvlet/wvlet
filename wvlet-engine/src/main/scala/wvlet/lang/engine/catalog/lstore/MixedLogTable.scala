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

import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.catalog.ScanSplits
import wvlet.lang.engine.vector.*

import scala.collection.mutable

/**
  * A table with files outside its database ([[ExternalFiles]]): its Parquet files are read as
  * [[ParquetLogTable]] reads them, each other file as one part, and the parts are in the order of
  * the files' paths, as in a table of Parquet files. It takes no row filter, which the other files
  * can't apply
  */
private class MixedLogTable(val version: LogTableVersion) extends LogTable:
  override def name: String                 = version.name
  override def path: String                 = version.location
  override def uniqueKeys: Seq[Seq[String]] = version.keys
  override val schema: Schema               = Schema(
    columns.map(c => Field(c.name, c.ptype, List(name))).toIndexedSeq
  )

  private val files: IndexedSeq[DataFile] = logFiles.sortBy(_.path)
  private val paths: IndexedSeq[String]   = files.map(_.path)

  private val parquet: Option[LogTable] =
    val own = files.filterNot(_.isExternal)
    Option.when(own.nonEmpty)(
      LogTable(version.copy(logFiles = own, all = None, query = None, sizes = Some(sizeCheck)))
    )

  // By the file's place in `files`
  private val others: Map[String, Mpc1LogPart] =
    files
      .filter(_.isExternal)
      .map(f =>
        f.path ->
          Mpc1LogPart(name, version.location, f, columns, version.written.getOrElse(f.path, Nil))
      )
      .toMap

  override private[catalog] def sharePlanning(): Unit = parquet.foreach(_.sharePlanning())

  override def countsRows: Boolean                  = true
  override def supportsFilter: Boolean              = parquet.exists(_.supportsFilter)
  override def canFilterOn(column: String): Boolean = parquet.exists(_.canFilterOn(column))
  override def canSplit: Boolean                    = true

  override private[catalog] def fileScanSplits(
      spec: ScanSpec,
      paths: IndexedSeq[String],
      keep: Int => Boolean,
      record: (() => Unit) => Unit
  ): Option[ScanSplits] =
    val own = parquet.map(_.fileScanSplits(spec, paths, keep, record))
    if own.exists(_.isEmpty) then
      None
    else
      val splits = own.flatten
      val read   = splits
        .toIndexedSeq
        .flatMap(s => s.parts.indices.map(k => (s.buckets(k), s.parts(k), s.rows(k), s.bytes(k))))
      val outside = paths
        .indices
        .filter(keep)
        .flatMap(i =>
          others.get(paths(i)).map(p => (i, () => p.scan(spec), p.file.rows, p.decodedBytes(spec)))
        )
      // Stable, so that each file's row groups stay in order
      val ordered = (read ++ outside).sortBy(_._1)
      Some(
        ScanSplits(
          ordered.map(_._2),
          () => splits.foreach(_.close()),
          ordered.map(_._3),
          ordered.map(_._4),
          buckets = ordered.map(_._1),
          remote = splits.exists(_.remote) || paths.exists(p => others.contains(p) && isRemote(p))
        )
      )

  end fileScanSplits

  private def isRemote(path: String): Boolean = path.contains("://")

  private def allSplits(spec: ScanSpec, record: (() => Unit) => Unit): Option[ScanSplits] =
    checkSizes()
    fileScanSplits(spec, paths, _ => true, record).map(_.copy(buckets = IndexedSeq.empty))

  override def scanSplits(spec: ScanSpec): Option[ScanSplits] =
    val records = mutable.ListBuffer.empty[() => Unit]
    allSplits(spec, records += _) match
      case Some(s) if s.parts.size > 1 =>
        records.foreach(_())
        Some(s)
      case Some(s) =>
        s.close()
        None
      case None =>
        None

  override def scan(spec: ScanSpec): Iterator[Batch] =
    checkSizes()
    files.iterator.flatMap(partOf(_).scan(spec))

end MixedLogTable
