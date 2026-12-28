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

import wvlet.lang.api.StatusCode
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.io.NoSuchFileException
import wvlet.uni.io.WriteMode
import wvlet.uni.io.WriteOptions

import java.nio.charset.StandardCharsets

/**
  * Named versions after which the log keeps every record, such as a subscriber's last applied
  * version, so it can read the changes after it. A store with a folder keeps them in a file, so a
  * restart truncates no record a pin still needs.
  */
class LogPins private (file: Option[IOPath], initial: Map[String, Long]):
  private var pins = initial

  /** Every pin and its version */
  def all: Map[String, Long] = synchronized(pins)

  /** The version of pin `name` */
  def get(name: String): Option[Long] = synchronized(pins.get(name))

  /** The lowest pinned version: the log keeps every record after it */
  def lowest: Option[Long] = synchronized(pins.values.minOption)

  /** Sets pin `name` to `version` and makes it durable before returning */
  def set(name: String, version: Long): Unit = synchronized {
    if !LogPins.isValidName(name) then
      throw StatusCode.INVALID_ARGUMENT.newException(s"Invalid pin name: ${name}")
    if version < 0 then
      throw StatusCode.INVALID_ARGUMENT.newException(s"Invalid pin version: ${version}")
    pins += name -> version
    save()
  }

  /** Removes pin `name`, so the log may drop the records it kept */
  def drop(name: String): Unit = synchronized {
    if pins.contains(name) then
      pins -= name
      save()
  }

  private def save(): Unit = file.foreach { f =>
    val dir = f.parent.getOrElse(IOPath.currentDir)
    FileSystem.createDirectoryIfNotExists(dir)
    val tmp = dir / s"${f.fileName}.tmp"
    FileSystem.writeString(
      tmp,
      pins.toSeq.sorted.map((n, v) => s"${n} ${v}\n").mkString,
      WriteOptions().withMode(WriteMode.Create).withSync(true)
    )
    FileSystem.atomicReplace(tmp, f)
    FileSystem.syncDirectory(dir)
  }

end LogPins

object LogPins:
  /** Pins that last as long as the process */
  def inMemory(): LogPins = LogPins(None, Map.empty)

  /** The pins kept in `file`, one `<name> <version>` per line */
  def open(file: IOPath): LogPins =
    // Not by `exists`, which is also false when the disk fails: the log would drop pinned records
    val bytes =
      try
        FileSystem.readBytes(file)
      catch
        case _: NoSuchFileException =>
          Array.emptyByteArray
    // Bytes that aren't UTF-8 are an invalid line, not an I/O error as in readString
    val pins =
      String(bytes, StandardCharsets.UTF_8)
        .linesIterator
        .filter(_.nonEmpty)
        .map { line =>
          line.split(" ") match
            case Array(n, v) if isValidName(n) && v.toLongOption.exists(_ >= 0) =>
              n -> v.toLong
            case _ =>
              throw StatusCode
                .CORRUPTED_LOG_RECORD
                .newException(s"Invalid line in ${file}: ${line}")
        }
        .toMap
    LogPins(Some(file), pins)

  /** Pin names: letters, digits, and `_ : . -` */
  def isValidName(name: String): Boolean =
    name.nonEmpty && name.forall(c => c.isLetterOrDigit && c < 128 || "_:.-".contains(c))

end LogPins
