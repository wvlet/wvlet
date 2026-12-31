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
  * version, so it can read the changes after it. A store with a folder keeps them in a file, and a
  * store on shared storage in its writer's claims, so no restart truncates a record a pin still
  * needs.
  *
  * @param save
  *   makes all pins durable before it returns
  */
class LogPins private (save: Map[String, Long] => Unit, initial: Map[String, Long]):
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
    save(pins)
  }

  /** Removes pin `name`, so the log may drop the records it kept */
  def drop(name: String): Unit = synchronized {
    if pins.contains(name) then
      pins -= name
      save(pins)
  }

end LogPins

object LogPins:
  /** Pins that last as long as the process */
  def inMemory(): LogPins = LogPins(_ => (), Map.empty)

  /** The pins named in the writer's claims. Setting one fails once another writer took over */
  def shared(claims: OwnClaims): LogPins = LogPins(
    pins =>
      if !claims.take(_.withPins(pins)) then
        throw StatusCode
          .LOG_FENCED
          .newException(s"Another writer took over from epoch ${claims.epoch}, with its pins"),
    claims.last.pins
  )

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
          parse(line).getOrElse(
            throw StatusCode.CORRUPTED_LOG_RECORD.newException(s"Invalid line in ${file}: ${line}")
          )
        }
        .toMap
    LogPins(write(file, _), pins)

  end open

  private def write(file: IOPath, pins: Map[String, Long]): Unit =
    val dir = file.parent.getOrElse(IOPath.currentDir)
    FileSystem.createDirectoryIfNotExists(dir)
    val tmp = dir / s"${file.fileName}.tmp"
    FileSystem.writeString(
      tmp,
      pins.toSeq.sorted.map((n, v) => s"${n} ${v}\n").mkString,
      WriteOptions().withMode(WriteMode.Create).withSync(true)
    )
    FileSystem.atomicReplace(tmp, file)
    FileSystem.syncDirectory(dir)

  /** A pin written as `<name> <version>` */
  private[oltp] def parse(s: String): Option[(String, Long)] =
    s.split(" ") match
      case Array(n, v) if isValidName(n) && v.toLongOption.exists(_ >= 0) =>
        Some(n -> v.toLong)
      case _ =>
        None

  /** Pin names: letters, digits, and `_ : . -` */
  def isValidName(name: String): Boolean =
    name.nonEmpty && name.forall(c => c.isLetterOrDigit && c < 128 || "_:.-".contains(c))

end LogPins
