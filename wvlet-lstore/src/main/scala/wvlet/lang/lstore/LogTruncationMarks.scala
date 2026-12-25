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
package wvlet.lang.lstore

import wvlet.lang.api.StatusCode

/**
  * The marks a truncation leaves (`design/lstore-format.md`, Log truncation): `truncations/<n>`,
  * numbered from 1 without gaps and put-if-absent, each holding the horizon one truncation deleted
  * batches below. A truncation puts its mark before deleting any batch, so a reader tells a
  * truncated log from its head by reading the marks by name, in the folder of its own branch
  */
object LogTruncationMarks:
  /** The folder of the marks, one per branch */
  val Folder = "truncations/"

  /** What the marks read so far tell: how many there are, and the highest horizon among them */
  case class Seen(count: Long, horizon: Long):
    /** Whether a marked truncation may have deleted batch `seq` */
    def deleted(seq: Long): Boolean = seq < horizon

  val Empty: Seen = Seen(0, 0)

  /** Mark names are fixed width, like log names */
  def path(n: Long): String =
    require(n > 0, s"A mark number starts at 1: ${n}")
    f"${Folder}${n}%020d"

  /**
    * Reads the marks after the ones `seen` covers, by name in windows read together (4 doubling
    * while each window is full), and returns what all of them tell
    */
  def readAfter(
      storage: LogStorage,
      seen: Seen,
      readAll: Option[Seq[String] => Seq[Option[Array[Byte]]]] = None
  ): Seen =
    val read   = readAll.getOrElse((ps: Seq[String]) => ps.map(storage.read))
    var result = seen
    var window = 4
    var done   = false
    while !done do
      val from  = result.count
      val found = read((1 to window).map(i => path(from + i))).takeWhile(_.isDefined).map(_.get)
      found
        .zipWithIndex
        .foreach((b, i) => result = Seen(from + i + 1, result.horizon.max(decode(b, from + i + 1))))
      if found.size < window then
        done = true
      else
        window = (window * 2).min(256)
    result

  /**
    * Puts the next mark, for horizon `horizon`, after the marks `seen` covers; returns its number.
    * A put that reports no create is read back, as an object store may report a conflict for a put
    * that landed or for none at all: the next number is taken only once this one holds another mark
    */
  def put(storage: LogStorage, horizon: Long, seen: Seen = Empty): Long =
    val bytes = horizon.toString.getBytes("US-ASCII")
    var n     = readAfter(storage, seen).count + 1
    var done  = false
    while !done do
      if storage.putIfAbsent(path(n), bytes) then
        done = true
      else
        storage.read(path(n)) match
          case Some(b) if java.util.Arrays.equals(b, bytes) =>
            done = true
          case Some(_) =>
            n += 1
          case None =>
            ()
    n

  private def decode(bytes: Array[Byte], n: Long): Long =
    val s = String(bytes, "US-ASCII").trim
    Option
      .when(s.nonEmpty && s.forall(_.isDigit))(s)
      .flatMap(_.toLongOption)
      .getOrElse(
        throw StatusCode
          .CORRUPTED_LOG_RECORD
          .newException(s"Truncation mark ${n} is invalid: '${s}'")
      )

end LogTruncationMarks
