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
import wvlet.lang.engine.catalog.WarehousePart
import wvlet.lang.engine.vector.*

import java.io.OutputStream

/**
  * A format of L-Store data files: how one is written, and the sources that read them. L-Store
  * itself knows only what its catalog records of a file, so everything about a format is here. A
  * table's files are read as one source rather than file by file, since a reader plans, splits, and
  * filters a scan over all of them
  */
trait LogFileFormat:
  /** What the names of its files end with */
  def suffix: String

  /**
    * Writes one file of `rows`, encoding each batch as the iterator yields it, and closes `out`.
    * `columnIds` are the ids of the columns of `schema`, by which readers find them. The parts of
    * the file that scans read in parallel hold about `rowGroupRows` rows, or as many as the format
    * chooses
    */
  def write(
      out: OutputStream,
      schema: Schema,
      columnIds: Seq[Int],
      rows: Iterator[Batch],
      rowGroupRows: Option[Int] = None
  ): Unit

  /** The source that reads the files of `version` */
  def table(version: LogTableVersion): LogTable

  /**
    * The source of one file that holds the table's columns, `columns`, which it lists in that order
    */
  def part(name: String, file: DataFile, columns: => Seq[LogColumn]): LogPart

  /** The source of one file written at a schema version with other columns than `columns` */
  def olderPart(name: String, location: String, file: DataFile, columns: Seq[LogColumn]): LogPart

end LogFileFormat

object LogFileFormat:
  /** The format of the files that L-Store writes, for which the catalog records none */
  val default: LogFileFormat = ParquetLogFiles

/** One data file of a [[LogWarehouse]] table, with its rows in the order of the file */
trait LogPart extends WarehousePart:
  def file: DataFile

  /** Whether it was written at a schema version with other columns, so it is read by column id */
  def isOlder: Boolean

  /** The columns it was written with, when they are found by their names then */
  def written: Seq[LogColumn] = Nil

  override def filePath: String = file.path

  /**
    * The file cut into parts in the order of its rows, to read chosen rows of the columns of
    * `spec`. None to read the file with [[scan]]
    */
  def fileParts(spec: ScanSpec): Option[IndexedSeq[LogFilePart]]

object LogPart:
  /** The rows `at` of `b` */
  private[lstore] def select(b: Batch, at: Array[Int]): Batch = Batch(
    Array.tabulate(b.numColumns)(b.column(_).gather(at, at.length)),
    at.length
  )

/** Rows of a file next to each other, which can be read on their own, also in parallel */
trait LogFilePart:
  def rows: Long

  /** The rows `at`, positions in this part in ascending order */
  def read(at: Array[Int]): Batch
