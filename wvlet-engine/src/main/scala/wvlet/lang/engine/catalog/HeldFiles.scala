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

import wvlet.lang.api.StatusCode
import wvlet.lang.compiler.analyzer.DataFilePath
import wvlet.lang.compiler.analyzer.DataFilePath.Format
import wvlet.lang.compiler.remote.RemoteAccess
import wvlet.lang.compiler.remote.RemoteLocation

import scala.collection.mutable

/**
  * Remote files and Iceberg tables whose bytes the host of the engine downloaded before a query
  * reads them. A browser has no synchronous HTTP, so the playground downloads the files of a query
  * first. Nothing else holds files: other processes read remote files through [[RemoteFiles]].
  */
object HeldFiles:
  private class Held(val bytes: Array[Byte], val version: Long, val source: Option[TableSource])

  private val files       = mutable.Map.empty[String, Held]
  private val tables      = mutable.Map.empty[String, HeldTable]
  private val failures    = mutable.Map.empty[String, String]
  private var versionSeed = 0L

  /** Whether the engine reads a file at this remote path once it is held */
  def isReadable(path: String): Boolean =
    isTable(path) || !RemoteFiles.withoutQuery(path).endsWith(TableSuffix) && isReadableFile(path)

  // The metadata file of an Iceberg table, never JSON data
  private val TableSuffix = ".metadata.json"

  /** Whether the remote path names an Iceberg table, which is held as a whole ([[HeldTable]]) */
  def isTable(path: String): Boolean = HeldTable.isTableUrl(path)

  private def isReadableFile(path: String): Boolean =
    (path.startsWith("https://") || path.startsWith("http://")) &&
      DataFilePath
        .parse(path)
        .exists { f =>
          f.format match
            case Format.PARQUET =>
              RemoteFiles.isSingleFile(path)
            case _ =>
              // The engine chooses a text format by how the path ends
              f.compression.isEmpty &&
              RemoteFiles.withoutQuery(path).toLowerCase.endsWith(s".${f.format.extension}")
        }

  /** Keep the bytes of the file at `path`, for queries that read it */
  def hold(path: String, bytes: Array[Byte]): Unit = synchronized {
    val name   = RemoteFiles.withoutQuery(path).split('/').last.takeWhile(_ != '.')
    val source =
      DataFilePath.parse(path).map(_.format) match
        case Some(Format.JSON | Format.JSONL | Format.NDJSON) =>
          Some(JsonSource(name, path, Some(bytes)))
        case Some(Format.CSV | Format.TSV) =>
          Some(CsvSource(name, path, Some(bytes)))
        case _ =>
          None
    versionSeed += 1
    failures.remove(path)
    files(path) = Held(bytes, versionSeed, source)
  }

  /** Keep a table, for queries that read its URL */
  def hold(table: HeldTable): Unit = synchronized {
    failures.remove(table.url)
    tables(table.url) = table
  }

  /** Queries that read `path` fail with this message, until it is released or held */
  def fail(path: String, message: String): Unit = synchronized {
    files.remove(path)
    tables.remove(path)
    failures(path) = message
  }

  /** Forget what is known of the file at `path` */
  def release(path: String): Unit = synchronized {
    files.remove(path)
    tables.remove(path)
    failures.remove(path)
  }

  /** Whether the file is held, or failed to download */
  def isKnown(path: String): Boolean = synchronized {
    files.contains(path) || tables.contains(path) || failures.contains(path)
  }

  /** Whether `path` names a table that is held */
  private[engine] def isHeldTable(path: String): Boolean = synchronized(tables.contains(path))

  /** Whether the download of the file failed */
  def isFailed(path: String): Boolean = synchronized(failures.contains(path))

  private def checkFailure(path: String): Unit = failures
    .get(path)
    .foreach(m => throw StatusCode.QUERY_EXECUTION_FAILURE.newException(m))

  private def find(path: String): Option[Held] = synchronized {
    checkFailure(path)
    files.get(path)
  }

  /** The held table that `path` names. Each open is checked against the policy */
  private[catalog] def table(path: String): Option[HeldTable] = synchronized {
    checkFailure(path)
    tables.get(path)
  }.map { t =>
    RemoteAccess.check(path)
    t
  }

  private[catalog] def contains(path: String): Boolean =
    find(path).isDefined || table(path).isDefined

  /** The source of a held text file. Parquet files are read through [[RemoteFiles]] */
  private[engine] def textSource(path: String): Option[TableSource] = find(path).flatMap(_.source)

  /** A held Parquet file */
  private[catalog] def open(path: String, key: RemoteFile.Key): Option[RemoteFile] = find(path)
    .map { h =>
      RemoteFile(
        RemoteAccess.check(RemoteLocation.parse(path, allowQuery = true)),
        ObjectVersion(h.bytes.length, Some(s"\"held-${h.version}\""), None),
        key,
        (offset, length) =>
          java.util.Arrays.copyOfRange(h.bytes, offset.toInt, offset.toInt + length)
      )
    }

end HeldFiles
