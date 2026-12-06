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
import wvlet.lang.engine.catalog.ObjectDatabases
import wvlet.uni.io.CRC32
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath

/** Checks of L-Store data files against their catalog entries */
object LogFiles:
  /** The CRC32 of a data file's bytes, as its entry records it */
  def checksum(bytes: Array[Byte]): Long = Integer.toUnsignedLong(
    CRC32.compute(bytes, 0, bytes.length)
  )

  /**
    * Why the file at absolute path `path` doesn't match its entry `f` by existence and size, or
    * None when it does. An entry without a size (0) only needs the file to exist
    */
  def sizeMismatch(path: String, f: DataFile): Option[String] =
    val size: Option[Long] =
      ObjectDatabases.storeOf(path) match
        case Some((store, uri)) =>
          store.head(uri).map(_.size)
        case None =>
          val p = IOPath.parse(path)
          Option.when(FileSystem.exists(p))(FileSystem.info(p).size)
    size match
      case None =>
        Some(s"data file ${f.path} is missing")
      case Some(size) =>
        Option.when(f.bytes > 0 && size != f.bytes)(
          s"data file ${f.path} is ${size} bytes, but its catalog entry records ${f.bytes}: " +
            "it was truncated or replaced"
        )

  /**
    * Fails with CORRUPTED_DATA_FILE when a file of `files` (absolute paths) of table `table` is
    * missing or its size differs from its entry; one stat per file (a HEAD on an object store, sent
    * in parallel), before any footer is read
    */
  def checkSizes(table: String, files: Seq[DataFile]): Unit =
    val fs         = files.toIndexedSeq
    val mismatches =
      if fs.exists(f => ObjectDatabases.contains(f.path)) then
        LogCatalog.parallelCalls(fs.size)(i => sizeMismatch(fs(i).path, fs(i))).iterator.flatten
      else
        fs.iterator.flatMap(f => sizeMismatch(f.path, f))
    mismatches
      .nextOption()
      .foreach { why =>
        throw StatusCode.CORRUPTED_DATA_FILE.newException(s"Table ${table}: ${why}")
      }

end LogFiles
