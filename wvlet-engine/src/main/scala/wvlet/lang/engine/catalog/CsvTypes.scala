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

import wvlet.lang.compiler.SourceIO
import wvlet.lang.engine.exec.QueryToken
import wvlet.lang.engine.vector.PType
import wvlet.uni.io.FileSystem
import wvlet.uni.io.FileType
import wvlet.uni.io.IOPath

import scala.collection.mutable

/**
  * The column names and types of a CSV file, from the records and the typing that [[CsvSource]]
  * uses when a query reads the file, without building its rows
  */
object CsvTypes:
  private val MaxLinks = 16

  /**
    * The columns of the local file at `path`, kept while the file doesn't change. None for a pipe
    * or a link to it, which can be read only once, by the query
    */
  def ofFile(path: String): Seq[(String, PType)] =
    if isRegularFile(IOPath.parse(path), MaxLinks) then
      CsvTypesCache.getOrElseUpdate(path)(CsvSource.withRecords(path, None, path)(typesOf))
    else
      Nil

  // FileSystem.info describes a link itself, not its target
  private def isRegularFile(path: IOPath, maxLinks: Int): Boolean =
    FileSystem.info(path).fileType match
      case FileType.File =>
        true
      case FileType.SymbolicLink if maxLinks > 0 =>
        val target   = FileSystem.readSymlink(path)
        val resolved =
          if target.isAbsolute then
            target
          else
            path.parent.map(_.resolve(target)).getOrElse(target)
        isRegularFile(resolved, maxLinks - 1)
      case _ =>
        false

  /** The columns of a header record followed by rows. A column of only nulls is a string */
  def typesOf(records: Iterator[IndexedSeq[String]]): Seq[(String, PType)] =
    if !records.hasNext then
      Nil
    else
      val header = records.next()
      val types  = Array.fill[PType](header.size)(PType.Null)
      var rows   = 0
      records.foreach { r =>
        rows += 1
        if rows % 4096 == 0 then
          QueryToken.check()
        var i = 0
        while i < types.length && i < r.size do
          if types(i) != PType.Str && r(i).nonEmpty then
            types(i) = TypeInference.merge(types(i), TypeInference.typeOf(CsvSource.typed(r(i))))
          i += 1
      }
      // A row keeps one value per name, that of the last such column
      header.map { name =>
        val t = types(header.lastIndexOf(name))
        name -> (
          if t == PType.Null then
            PType.Str
          else
            t
        )
      }

end CsvTypes

/**
  * Inferred columns by path, valid for the version of the file they were read from. The rules are
  * those of [[ParquetFooterCache]]
  */
private[catalog] object CsvTypesCache:
  private val MaxEntries = 256

  private case class Entry(version: (Long, Long), columns: Seq[(String, PType)])

  private val entries = mutable.LinkedHashMap.empty[String, Entry]

  def getOrElseUpdate(path: String)(infer: => Seq[(String, PType)]): Seq[(String, PType)] =
    // Taken before the file is read, so that it describes the bytes read or an older version
    val version = ParquetFooterCache.fileVersion(path)
    val cached  = entries.synchronized {
      entries.remove(path).filter(e => version.contains(e.version))
    }
    // Decided before the scan, which may take long enough to age a recent write
    val keptVersion = version.filterNot(v => ParquetFooterCache.isRecentWrite(v._2))
    val columns     = cached.map(_.columns).getOrElse(infer)
    keptVersion.foreach { v =>
      entries.synchronized {
        entries(path) = Entry(v, columns)
        if entries.size > MaxEntries then
          entries.remove(entries.head._1)
      }
    }
    columns

  /** Whether `path` has cached columns (for tests) */
  def contains(path: String): Boolean = entries.synchronized(entries.contains(path))

end CsvTypesCache
