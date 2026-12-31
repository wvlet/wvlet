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
import wvlet.uni.util.SecureRandom

import scala.collection.immutable.TreeMap

/**
  * The marks of a store's history (`WvletFormal/Oltp/History.lean`). Each time a store is opened,
  * its first commit also writes a row "from this version on, mark h", where h is random. So two
  * stores that have the same mark at a version have the same commits up to it, and a store that was
  * replaced by an older copy of itself has another mark as soon as it commits.
  *
  * The rows are under a key prefix of the store's own, which transactions can neither read nor
  * write.
  */
private[oltp] class HistoryMarks private (starts: TreeMap[Long, Long]):
  import HistoryMarks.*

  /** The mark in force at `version`, or [[none]] before the first */
  def at(version: Long): Long = starts.maxBefore(version + 1).fold(none)(_._2)

  /** The last version before another mark follows `mark`, when that is in this history */
  def lastVersionOf(mark: Long): Option[Long] = starts
    .find(_._2 == mark)
    .flatMap((start, _) => starts.minAfter(start + 1))
    .map(_._1 - 1)

  /** The newest mark and the version it starts at */
  def newest: Option[(Long, Long)] = starts.lastOption

  def added(start: Long, mark: Long): HistoryMarks = HistoryMarks(starts.updated(start, mark))

end HistoryMarks

private[oltp] object HistoryMarks:
  /** The mark of versions written before stores had marks */
  val none: Long = 0L

  val empty: HistoryMarks = HistoryMarks(TreeMap.empty[Long, Long])

  private val prefix: Bytes = Bytes.wrap(Array[Byte](0)) ++ Bytes("wvlet.history/")

  /** The keys that hold marks */
  val keys: KeyRange = KeyRange(prefix, Bytes.prefixEnd(prefix))

  def random(): Long =
    val r = SecureRandom.getInstance
    Iterator.continually(r.nextLong() & Long.MaxValue).find(_ != none).get

  /** The row that starts `mark` at version `start` */
  def write(start: Long, mark: Long): Write = Write(
    prefix ++ Bytes.ofLong(start),
    Some(Bytes.ofLong(mark))
  )

  /** The marks in the rows of [[keys]] */
  def read(rows: Iterator[(Bytes, Bytes)]): HistoryMarks = HistoryMarks(
    TreeMap.from(rows.map((k, v) => Bytes.readLong(k, prefix.length) -> Bytes.readLong(v, 0)))
  )

  def isMark(key: Bytes): Boolean = key.startsWith(prefix)

  /** The mark that `record` starts */
  def startedBy(record: TxnRecord): Option[Long] = record
    .writes
    .find(w => isMark(w.key))
    .flatMap(_.value)
    .map(Bytes.readLong(_, 0))

  /** Rejects a commit that writes marks itself */
  def checkWrites(writes: IndexedSeq[Write]): Unit = check(writes.exists(w => isMark(w.key)))

  def checkFiles(run: FileRun): Unit = check(run.hasKeyIn(keys))

  private def check(hasMarks: Boolean): Unit =
    if hasMarks then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException("Keys that start with 0x00 and 'wvlet.history/' are reserved for the store")

  /** `scan`, which reads `range`, without the marks */
  def hide(range: KeyRange, scan: => SnapshotScan): SnapshotScan =
    if range.until.exists(_ <= prefix) || keys.until.exists(_ <= range.from) then
      scan
    else
      val all = scan
      SnapshotScan(all.filterNot((k, _) => isMark(k)), () => all.close())

  /** `record` without the marks */
  def hide(record: TxnRecord): TxnRecord =
    if record.writes.exists(w => isMark(w.key)) then
      record.copy(writes = record.writes.filterNot(w => isMark(w.key)))
    else
      record

end HistoryMarks

/** Marks the first commit of an open store. One thread, the one that orders commits, uses it */
private[oltp] class HistoryMarker(draw: () => Long):
  // Also read by the threads of large commits
  @volatile
  private var marked = false

  def isMarked: Boolean = marked

  /** The writes of the commit at `version`, with the row of a new mark in the first one */
  def apply(version: Long, writes: IndexedSeq[Write])(
      onMark: Long => Unit = _ => ()
  ): IndexedSeq[Write] =
    if marked then
      writes
    else
      val mark = draw()
      onMark(mark)
      marked = true
      HistoryMarks.write(version, mark) +: writes

end HistoryMarker
