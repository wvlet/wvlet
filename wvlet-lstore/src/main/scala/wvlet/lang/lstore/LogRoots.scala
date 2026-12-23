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
import wvlet.lang.api.WvletLangException
import wvlet.uni.log.LogSupport

/**
  * The roots of a log whose every root holds its whole state, and the truncation of the log behind
  * them. An L-Store database, whose roots name other files and serve older versions, has its own
  * (`CatalogTruncation`).
  *
  * Opening gives the whole state or fails, wherever a truncation stopped
  * (`formal/WvletFormal/LogRoots/Truncation.lean`).
  *
  * @param decode
  *   the batch time and the state of a root; throws for a root it doesn't know
  */
class LogRoots[A](
    storage: LogStorage,
    decode: LogRoot => (Long, A),
    readAll: Option[Seq[String] => Seq[Option[Array[Byte]]]] = None,
    clock: () => Long = () => System.currentTimeMillis()
) extends LogSupport:
  import LogRoots.*

  /** The time and state of the root at `seq`, or None when it is missing or unreadable */
  private def read(seq: Long): Option[(Long, A)] =
    try
      storage.read(LogStorage.rootPath(seq)).map(b => decode(LogRootCodec.decode(b)))
    catch
      case e: WvletLangException =>
        warn(s"Root ${seq} of the log is unreadable: ${e.getMessage}")
        None

  /**
    * The latest root that the log still follows, or None when the log is to be read from its start.
    * Lists the roots only when the hinted one can't be used. Fails when batches were deleted and no
    * root covers them
    */
  def latest(): Option[Opened[A]] =
    lazy val marks = LogTruncationMarks.readAfter(storage, LogTruncationMarks.Empty, readAll)
    def usable(seq: Long): Option[Opened[A]] = read(seq).collect {
      case (time, state)
          if clock() - time < Follower.DefaultGapCheckMillis || !marks.deleted(seq + 1) =>
        Opened(seq, time, state)
    }
    val hint  = LogRootCodec.hint(storage)
    val found = hint
      .flatMap(usable)
      .orElse {
        if hint.isEmpty && marks.count == 0 then
          None
        else
          LogRootCodec.seqs(storage).iterator.flatMap(usable).nextOption()
      }
    if found.isEmpty && marks.count > 0 then
      throw StatusCode
        .CORRUPTED_LOG_RECORD
        .newException(
          s"The log has no readable root, and its batches below ${marks.horizon} are deleted"
        )
    found

  end latest

  /** Writes `root`, whose batch must be in the log; false when another root is at its seq */
  def put(root: LogRoot): Boolean =
    val written = storage.putOwnIfAbsent(LogStorage.rootPath(root.seq), LogRootCodec.encode(root))
    if written then
      LogRootCodec.putHint(storage, root.seq)
    written

  /**
    * Deletes the roots before the two latest, and the batches before those two that are older than
    * the grace period. Does nothing unless both can be read, as they are all that is left then.
    * Returns the number of batches deleted. It lists the log, so keep it off the commit path
    */
  def cleanUp(): Int =
    val (kept, old) = LogRootCodec.seqs(storage).splitAt(Kept)
    if kept.size < Kept || !kept.forall(read(_).isDefined) then
      0
    else
      storage.deleteAll(old.map(LogStorage.rootPath))
      val now     = clock()
      val batches =
        storage
          .listInfo("log/")
          .iterator
          .collect {
            case (p, Some(i)) if LogStorage.isLogPath(p) =>
              (p, now - i.modifiedMillis - LogStorage.GraceMillis)
          }
          .takeWhile((p, pastGrace) => LogStorage.seqOf(p) < kept.last && pastGrace > 0)
          .toSeq
      // Openers may read every mark, so leave at most about one a day
      if batches.headOption.exists((_, pastGrace) => pastGrace > MarkIntervalMillis) then
        // Before any batch goes: the mark tells a truncated log from its head
        LogTruncationMarks.put(storage, kept.last)
        storage.deleteAll(batches.map(_._1))
        batches.size
      else
        0

  end cleanUp

end LogRoots

object LogRoots:
  /** The state at `seq`, whose batch had time `timeMillis` */
  case class Opened[A](seq: Long, timeMillis: Long, state: A)

  // The older one opens the log when the latest can't be read
  private val Kept               = 2
  private val MarkIntervalMillis = 24L * 3600 * 1000

end LogRoots
