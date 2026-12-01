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

import scala.collection.mutable

/**
  * Remote files whose bytes the host of the engine downloaded before a query reads them. A browser
  * has no synchronous HTTP, so the playground downloads the files of a query first. Nothing else
  * holds files: other processes read remote files through [[RemoteFiles]].
  */
object HeldFiles:
  private class Held(val bytes: Array[Byte], val version: Long, val source: Option[TableSource])

  private val files       = mutable.Map.empty[String, Held]
  private val failures    = mutable.Map.empty[String, String]
  private var versionSeed = 0L

  /** Whether the engine reads a file at this remote path once it is held */
  def isReadable(path: String): Boolean =
    (path.startsWith("https://") || path.startsWith("http://")) &&
      DataFilePath
        .parse(path)
        .exists { f =>
          f.format match
            case Format.PARQUET =>
              RemoteFiles.isSingleFile(path)
            case _ =>
              // The engine chooses a text format by how the path ends
              f.compression.isEmpty && path.toLowerCase.endsWith(s".${f.format.extension}")
        }

  /** Keep the bytes of the file at `path`, for queries that read it */
  def hold(path: String, bytes: Array[Byte]): Unit = synchronized {
    val name   = path.split('/').last.takeWhile(_ != '.')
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

  /** Queries that read `path` fail with this message, until it is released or held */
  def fail(path: String, message: String): Unit = synchronized {
    files.remove(path)
    failures(path) = message
  }

  /** Forget what is known of the file at `path` */
  def release(path: String): Unit = synchronized {
    files.remove(path)
    failures.remove(path)
  }

  /** Whether the file is held, or failed to download */
  def isKnown(path: String): Boolean = synchronized {
    files.contains(path) || failures.contains(path)
  }

  /** Whether the download of the file failed */
  def isFailed(path: String): Boolean = synchronized(failures.contains(path))

  private def find(path: String): Option[Held] = synchronized {
    failures.get(path).foreach(m => throw StatusCode.QUERY_EXECUTION_FAILURE.newException(m))
    files.get(path)
  }

  private[catalog] def contains(path: String): Boolean = find(path).isDefined

  /** The source of a held text file. Parquet files are read through [[RemoteFiles]] */
  private[engine] def textSource(path: String): Option[TableSource] = find(path).flatMap(_.source)

  /** A held Parquet file */
  private[catalog] def open(path: String, key: RemoteFile.Key): Option[RemoteFile] = find(path)
    .map { h =>
      RemoteFile(
        RemoteAccess.check(path),
        ObjectVersion(h.bytes.length, Some(s"\"held-${h.version}\""), None),
        key,
        (offset, length) =>
          java.util.Arrays.copyOfRange(h.bytes, offset.toInt, offset.toInt + length)
      )
    }

end HeldFiles
