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
import wvlet.lang.engine.vector.PType

import scala.collection.mutable

/**
  * The column names and types of a CSV file, from the same [[CsvLayout]] that [[CsvSource]] reads
  * its rows by
  */
object CsvTypes:
  /**
    * The columns of the local file at `path`, kept while the file doesn't change. None for a pipe
    * or a link to it, which can be read only once, by the query
    */
  def ofFile(path: String, parallel: Boolean = true): Seq[(String, PType)] =
    FileVersion.of(path) match
      case Some(v) =>
        CsvLayoutCache.getOrElseUpdate(path, v, parallel).columns
      case None =>
        Nil

end CsvTypes

/**
  * What `read` finds in text files, by path, valid for the version of the file it was read from.
  * The rules are those of [[ParquetFooterCache]]
  */
private[catalog] sealed abstract class TextLayoutCache[A](read: (String, TextInput, Boolean) => A):
  private val MaxEntries = 64

  private case class Entry(version: FileVersion, layout: A)

  private val entries = mutable.LinkedHashMap.empty[String, Entry]

  /** The layout of `version` of the file at `path` */
  def getOrElseUpdate(path: String, version: FileVersion, parallel: Boolean = true): A =
    val cached = entries.synchronized {
      entries.remove(path).filter(_.version == version)
    }
    // Decided before the scan, which may take long enough to age a recent write
    val keeps  = !ParquetFooterCache.isRecentWrite(version.lastModified)
    val layout = cached
      .map(_.layout)
      .getOrElse {
        val input =
          if TextInput.isGzip(path) &&
            TextInput.versionInParts(path, Some(version), CsvLayout.PartBytes).isEmpty
          then
            TextInput.ofBytes(
              LocalSnapshot.checked(path, Some(version))(SourceIO.readGzipAsBytes(path))
            )
          else
            TextInput.ofFile(path, version)
        read(path, input, parallel)
      }
    if keeps then
      entries.synchronized {
        entries(path) = Entry(version, layout)
        if entries.size > MaxEntries then
          entries.remove(entries.head._1)
      }
    layout

  /** Whether the file at `path` has a cached layout (for tests) */
  def contains(path: String): Boolean = entries.synchronized(entries.contains(path))

end TextLayoutCache

private[catalog] object CsvLayoutCache
    extends TextLayoutCache[CsvLayout]((path, input, parallel) =>
      CsvLayout.of(input, CsvLayout.delimiterOf(path), parallel)
    )

private[catalog] object JsonLayoutCache
    extends TextLayoutCache[Option[JsonLayout]]((_, input, parallel) =>
      JsonLayout.of(input, parallel)
    )
