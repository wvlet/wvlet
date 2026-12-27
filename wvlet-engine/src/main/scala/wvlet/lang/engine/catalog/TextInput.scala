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

import wvlet.lang.engine.exec.SpillCompat
import wvlet.uni.io.FileHandle
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.io.OpenOptions

/** The bytes of a text file, which several threads read, each through a [[TextInput.Reader]] */
private[catalog] trait TextInput:
  def size: Long

  /** `body` with a reader for one thread */
  def reading[A](body: TextInput.Reader => A): A

private[catalog] object TextInput:
  trait Reader:
    /**
      * Read up to `length` bytes at `position` into `buffer` at `offset`: fewer only at the end of
      * the input, and none past it
      */
    def read(position: Long, buffer: Array[Byte], offset: Int, length: Int): Int

    /** The error of an input that isn't what it was when it was first read */
    def changed: Exception

  def ofBytes(bytes: Array[Byte]): TextInput =
    new TextInput with Reader:
      def size: Long                                                               = bytes.length
      def reading[A](body: Reader => A): A                                         = body(this)
      def read(position: Long, buffer: Array[Byte], offset: Int, length: Int): Int =
        val n = math.max(0L, math.min(length.toLong, bytes.length - position)).toInt
        if n > 0 then
          System.arraycopy(bytes, position.toInt, buffer, offset, n)
        n

      def changed: Exception = IllegalStateException("The bytes of a text changed")

  /**
    * The local file at `path` while it has `version`: what `reading` returns was read of that
    * version, or it fails
    */
  def ofFile(path: String, version: FileVersion): TextInput =
    if isGzip(path) then
      ofGzipFile(path, version)
    else
      ofPlainFile(path, version)

  def isGzip(path: String): Boolean = path.endsWith(".gz")

  /**
    * The version of the local file at `path`, `version` when it is known, if the file has more than
    * `partBytes` and can be read in parts: a pipe can't, nor a gzipped file without a disk to
    * inflate it to
    */
  def versionInParts(
      path: String,
      version: Option[FileVersion],
      partBytes: Int
  ): Option[FileVersion] =
    if isGzip(path) && !SpillCompat.isSupported then
      None
    else
      version.orElse(FileVersion.of(path)).filter(_.size > partBytes)

  // Read from one inflated copy, as positions in a gzipped file can't be found
  private def ofGzipFile(path: String, version: FileVersion): TextInput =
    new TextInput:
      // The version may not tell a file from one written just after it
      private val key: Any =
        if ParquetFooterCache.isRecentWrite(version.lastModified) then
          (path, version, Object())
        else
          (path, version)

      private def readingFile[A](body: FileHandle => A): A =
        SpillCompat
          .inflatedFiles
          .reading(path, key, LocalSnapshot.checked(path, Some(version))(_)) { text =>
            val f = FileSystem.openFile(IOPath.parse(text), OpenOptions.readOnly)
            try body(f)
            finally f.close()
          }

      lazy val size: Long                  = readingFile(_.size)
      def reading[A](body: Reader => A): A = readingFile(f => body(FileReader(path, f)))

  private def ofPlainFile(path: String, version: FileVersion): TextInput =
    new TextInput:
      def size: Long                       = version.size
      def reading[A](body: Reader => A): A =
        LocalSnapshot.checked(path, Some(version)) {
          val f = FileSystem.openFile(IOPath.parse(path), OpenOptions.readOnly)
          try body(FileReader(path, f))
          finally f.close()
        }

  private final class FileReader(path: String, f: FileHandle) extends Reader:
    def changed: Exception = LocalSnapshot.changed(path)

    def read(position: Long, buffer: Array[Byte], offset: Int, length: Int): Int =
      var total = 0
      var eof   = false
      while total < length && !eof do
        val n = f.read(position + total, buffer, offset + total, length - total)
        if n <= 0 then
          eof = true
        else
          total += n
      total

end TextInput
