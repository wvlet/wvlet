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
import wvlet.lang.engine.vector.Batch

import wvlet.lang.engine.expr.Encoding

import java.nio.charset.StandardCharsets
import scala.collection.mutable

/** The rows of one row group that delete files hide, as a bit per row; no bits when none is */
class HiddenRows private (rows: Int, hidden: Int, bits: Array[Long]):
  /** About how many bytes it holds */
  def bytes: Long =
    HiddenRows.EntryBytes + (
      if bits == null then
        0L
      else
        bits.length * 8L
    )

  /** The rows of `b`, a batch of the whole row group, that aren't hidden */
  def visible(b: Batch): Batch =
    if b.size != rows then
      throw StatusCode
        .UNEXPECTED_STATE
        .newException(s"Read ${b.size} rows of a row group of ${rows} rows")
    if bits == null then
      b
    else
      val idx = new Array[Int](rows - hidden)
      var n   = 0
      var i   = 0
      while i < rows do
        if (bits(i >>> 6) & (1L << i)) == 0 then
          idx(n) = i
          n += 1
        i += 1
      b.take(idx, n)

end HiddenRows

object HiddenRows:
  private val EntryBytes = 64L

  /** The rows that `kept` doesn't keep */
  def of(kept: Array[Boolean]): HiddenRows =
    val bits   = new Array[Long]((kept.length + 63) >>> 6)
    var hidden = 0
    var i      = 0
    while i < kept.length do
      if !kept(i) then
        bits(i >>> 6) |= 1L << i
        hidden += 1
      i += 1
    HiddenRows(
      kept.length,
      hidden,
      if hidden == 0 then
        null
      else
        bits
    )

end HiddenRows

/**
  * The hidden rows of the row groups that scans have read, by data file and the delete files that
  * apply to it. None of these files ever changes, and a new delete file makes another key. Holds
  * about `maxBytes` at most, and drops the files that were read least recently
  */
class HiddenRowCache(maxBytes: Long = HiddenRowCache.MaxBytes):
  import HiddenRowCache.Key

  private val files = mutable.LinkedHashMap.empty[Key, mutable.HashMap[Int, HiddenRows]]
  private var held  = 0L

  /** About how many bytes it holds */
  def bytes: Long = synchronized(held)

  def isEmpty: Boolean = synchronized(files.isEmpty)

  /** Whether it holds some row group of the file */
  def contains(key: Key): Boolean = synchronized(files.contains(key))

  /** The hidden rows of row groups `groups` of the file, or None when it lacks one of them */
  def get(key: Key, groups: Seq[Int]): Option[Map[Int, HiddenRows]] = synchronized {
    files
      .remove(key)
      .flatMap { found =>
        files(key) = found
        Option.when(groups.forall(found.contains))(groups.map(g => g -> found(g)).toMap)
      }
  }

  def put(key: Key, group: Int, rows: HiddenRows): Unit = synchronized {
    val file = files
      .remove(key)
      .getOrElse {
        held += key.bytes
        mutable.HashMap.empty
      }
    files(key) = file
    held += rows.bytes - file.put(group, rows).fold(0L)(_.bytes)
    while held > maxBytes do
      val (oldest, groups) = files.head
      files.remove(oldest)
      held -= oldest.bytes + groups.valuesIterator.map(_.bytes).sum
  }

end HiddenRowCache

object HiddenRowCache:
  /** Room for the hidden rows of about 500 million rows */
  val MaxBytes: Long = 64L * 1024 * 1024

  /** A data file, and a digest of the names of the delete files that apply to it */
  case class Key(path: String, deletes: String):
    /** About how many bytes it takes */
    def bytes: Long = 128L + path.length + deletes.length

  object Key:
    def of(path: String, deletes: Seq[String]): Key = Key(
      path,
      Encoding.sha256(
        deletes.sorted.map(d => s"${d.length}:${d}").mkString.getBytes(StandardCharsets.UTF_8)
      )
    )
