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
package wvlet.lang.server

import java.nio.ByteBuffer
import java.nio.channels.FileChannel
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.StandardCopyOption.ATOMIC_MOVE
import java.nio.file.StandardCopyOption.REPLACE_EXISTING
import java.nio.file.StandardOpenOption.CREATE
import java.nio.file.StandardOpenOption.READ
import java.nio.file.StandardOpenOption.TRUNCATE_EXISTING
import java.nio.file.StandardOpenOption.WRITE
import java.nio.file.attribute.PosixFilePermissions

/** Files of the server's state that only its user can read */
private[server] object PrivateFile:
  /** Gives `file` the contents `text`. After a crash it has either the old or the new contents */
  def replace(file: Path, text: String): Unit =
    val dir = file.toAbsolutePath.getParent
    Files.createDirectories(dir)
    val tmp = dir.resolve(s"${file.getFileName}.tmp")
    Files.deleteIfExists(tmp)
    if dir.getFileSystem.supportedFileAttributeViews.contains("posix") then
      Files.createFile(
        tmp,
        PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rw-------"))
      )
    val out = FileChannel.open(tmp, CREATE, TRUNCATE_EXISTING, WRITE)
    try
      val bytes = ByteBuffer.wrap(text.getBytes(UTF_8))
      while bytes.hasRemaining do
        out.write(bytes)
      out.force(true)
    finally
      out.close()
    Files.move(tmp, file, ATOMIC_MOVE, REPLACE_EXISTING)
    syncFolder(dir)

  // Without this, a crash can bring the old file back. Windows can't open a folder
  private def syncFolder(dir: Path): Unit =
    if !sys.props("os.name").startsWith("Windows") then
      val d = FileChannel.open(dir, READ)
      try d.force(true)
      finally d.close()

end PrivateFile
