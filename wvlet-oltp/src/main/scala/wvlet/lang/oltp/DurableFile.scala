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
package wvlet.lang.oltp

import wvlet.uni.io.FileSystem
import wvlet.uni.io.FileSystemBase
import wvlet.uni.io.IOPath
import wvlet.uni.io.WriteMode
import wvlet.uni.io.WriteOptions

import java.nio.charset.StandardCharsets

/** Small files that a crash leaves either as they were or whole */
private[oltp] object DurableFile:
  /** Replaces the content of `file`, making its folder when needed; durable once it returns */
  def replace(file: IOPath, text: String): Unit =
    FileSystem.createDirectoryIfNotExists(folderOf(file))
    replace(FileSystem, file, text.getBytes(StandardCharsets.UTF_8))

  /** Replaces the content of `file`, whose folder exists; durable once it returns */
  def replace(fs: FileSystemBase, file: IOPath, content: Array[Byte]): Unit =
    val dir = folderOf(file)
    val tmp = dir / s"${file.fileName}.tmp"
    fs.writeBytes(tmp, content, WriteOptions().withMode(WriteMode.Create).withSync(true))
    fs.atomicReplace(tmp, file)
    fs.syncDirectory(dir)

  private def folderOf(file: IOPath): IOPath = file.parent.getOrElse(IOPath.currentDir)
