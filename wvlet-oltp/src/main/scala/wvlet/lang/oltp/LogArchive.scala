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
import wvlet.uni.cloud.storage.ObjectStore
import wvlet.uni.cloud.storage.ObjectUri

import java.nio.charset.StandardCharsets

/**
  * The object-store side of the replicated log under `root`: the epoch claims (`epochs/<e>`) and
  * the archived log segments (`segments/<first version>`). Every object is created once with
  * put-if-absent and never changed.
  *
  * Epoch 0 is the initial state and has no object; a writer takes epoch e by creating `epochs/<e>`
  * after `epochs/<e-1>` exists, so epochs are taken in order and each by one writer.
  *
  * Only acknowledged prefixes are archived, so segments written by different epochs agree, and each
  * segment starts right after the previous one ends.
  */
class LogArchive(val store: ObjectStore, val root: ObjectUri):
  import LogArchive.*

  private def epochUri(e: Long): ObjectUri   = root.resolve(f"epochs/${e}%020d")
  private def segmentUri(v: Long): ObjectUri = root.resolve(f"segments/${v}%020d")

  /** Takes epoch `e` when it is the next one; false when it is taken or an earlier one is not */
  def claim(e: Long, writer: String): Boolean =
    e >= 1 &&
      (e == 1 || store.head(epochUri(e - 1)).isDefined) &&
      store.putIfAbsent(epochUri(e), writer.getBytes(StandardCharsets.UTF_8)).isDefined

  /** The latest epoch taken, or 0 when none is */
  def latestEpoch: Long = store
    .list(root.resolve("epochs/"))
    .flatMap(i => numberOf(i.uri))
    .maxOption
    .getOrElse(0L)

  /** Takes the next epoch and returns it, retrying when another writer takes it first */
  def claimNext(writer: String, maxTries: Int = 100): Long =
    var tries   = 0
    var e: Long = -1
    while e < 0 do
      if tries >= maxTries then
        throw StatusCode
          .LOG_FENCED
          .newException(s"Could not take an epoch at ${root} after ${tries} tries")
      val next = latestEpoch + 1
      if claim(next, writer) then
        e = next
      tries += 1
    e

  /**
    * Archives `records`, which follow version `after`, as one segment. Returns the last version the
    * archive holds from `after + 1` on: the records' last one, the end of a segment another writer
    * archived there first, which may be shorter or longer, or the archive's end when it already
    * holds versions past `after`.
    */
  def write(after: Long, records: IndexedSeq[TxnRecord]): Long =
    require(records.nonEmpty && records.head.version == after + 1)
    // A writer that recovered from a node that missed a truncate starts behind the archive; a
    // segment from there would overlap the archived ones
    val end = lastVersion
    if end > after then
      end
    else
      val uri = segmentUri(after + 1)
      if store.putIfAbsent(uri, TxnRecordCodec.encode(records)).isDefined then
        records.last.version
      else
        decodeAll(store.get(uri), uri).last.version

  /** The last archived version, or 0 when the archive is empty */
  def lastVersion: Long = segmentFirsts
    .lastOption
    .map(v => decodeAll(store.get(segmentUri(v)), segmentUri(v)).last.version)
    .getOrElse(0L)

  private def segmentFirsts: Seq[Long] =
    store.list(root.resolve("segments/")).flatMap(i => numberOf(i.uri)).sorted

  /**
    * The archived records from `from` through `until`, in order, decoding one segment at a time as
    * the iterator advances. Fails with `VERSION_EXPIRED` when the archive is empty or starts after
    * `from`, and the iterator fails with `CORRUPTED_LOG_RECORD` at a missing segment or when the
    * archive ends before `until`.
    */
  def read(from: Long, until: Long): Iterator[TxnRecord] =
    if from > until then
      Iterator.empty
    else
      val firsts = segmentFirsts.toIndexedSeq
      if firsts.headOption.forall(_ > from) then
        throw StatusCode
          .VERSION_EXPIRED
          .newException(s"The archive at ${root} no longer holds version ${from}")
      // The segment holding `from` starts at or before it
      val start = firsts.lastIndexWhere(_ <= from)
      var next  = firsts(start)
      Iterator
        .from(start)
        .takeWhile(i => i < firsts.size && firsts(i) <= until)
        .flatMap { i =>
          if firsts(i) != next then
            throw StatusCode
              .CORRUPTED_LOG_RECORD
              .newException(s"The archive at ${root} has no segment at version ${next}")
          val uri = segmentUri(firsts(i))
          val rs  = TxnRecordCodec.decodeIterator(store.get(uri))
          if !rs.hasNext then
            throw StatusCode.CORRUPTED_LOG_RECORD.newException(s"${uri} is empty")
          rs.map { r =>
              next = r.version + 1
              r
            }
            .dropWhile(_.version < from)
            .takeWhile(_.version <= until)
        }
        .++ {
          // Evaluated once the segments are read
          if next <= until then
            throw StatusCode
              .CORRUPTED_LOG_RECORD
              .newException(s"The archive at ${root} ends at version ${next - 1}, before ${until}")
          Iterator.empty
        }

end LogArchive

object LogArchive:
  private def numberOf(uri: ObjectUri): Option[Long] = uri.key.split('/').last.toLongOption

  private def decodeAll(bytes: Array[Byte], uri: ObjectUri): IndexedSeq[TxnRecord] =
    val rs = TxnRecordCodec.decodeAll(bytes)
    if rs.isEmpty then
      throw StatusCode.CORRUPTED_LOG_RECORD.newException(s"${uri} is empty")
    rs

end LogArchive
