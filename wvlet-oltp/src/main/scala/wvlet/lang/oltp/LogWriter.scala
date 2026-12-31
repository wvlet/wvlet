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

import scala.collection.mutable

/**
  * Appends checked records to a [[CommitLog]] on its own thread, so that the sequencer checks and
  * applies other commits during a sync. One append runs at a time: the records added meanwhile are
  * the next group. After an append fails, nothing more is written. While commits come one at a
  * time, the sequencer appends them itself with [[appendHere]], which saves two thread switches.
  *
  * @param onAppend
  *   called on the log thread with each finished append, in order
  * @param maxGroupBytes
  *   the encoded size above which a group takes no further record. One record may be larger
  */
private[oltp] class LogWriter(
    log: CommitLog,
    maxGroupSize: Int,
    onAppend: LogWriter.Appended => Unit,
    maxGroupBytes: Long = LogWriter.MaxGroupBytes
):
  import LogWriter.*

  private val waiting  = mutable.ArrayDeque.empty[TxnRecord]
  private var released = false
  private var stopped  = false
  // Whether the last group was a single record and no other commit came during its append
  private var alone = false

  private val thread = Thread(() => run(), "oltp-log")
  thread.setDaemon(true)

  def start(): Unit = thread.start()

  /**
    * Adds a record to the next group. An idle log waits for [[release]] before it takes the group
    */
  def add(record: TxnRecord): Unit = synchronized {
    waiting += record
    if waiting.size >= maxGroupSize then
      release()
  }

  /** Lets an idle log start on the records added so far */
  def release(): Unit = synchronized {
    if waiting.nonEmpty && !released then
      released = true
      notifyAll()
  }

  /**
    * Appends the only waiting record on the caller's thread if the log is idle and commits come one
    * at a time. The caller must have published every earlier append.
    *
    * @param arrived
    *   whether other commits came during the append
    */
  def appendHere(arrived: => Boolean): Option[TxnRecord] =
    val record = synchronized {
      if alone && !released && !stopped && waiting.size == 1 then
        Some(waiting.removeHead())
      else
        None
    }
    record.foreach { r =>
      log.append(IndexedSeq(r))
      if arrived then
        synchronized {
          alone = false
        }
    }
    record

  /** Drops the records not yet handed to the log; an append in progress still ends */
  def abandon(): Unit = synchronized {
    waiting.clear()
    stopped = true
    notifyAll()
  }

  /** Lets the thread end once the records added so far are appended */
  def stop(): Unit = synchronized {
    stopped = true
    notifyAll()
  }

  def join(): Unit = thread.join()

  def hasStopped: Boolean = !thread.isAlive

  private def take(lastSize: Int): IndexedSeq[TxnRecord] = synchronized {
    alone = waiting.isEmpty && lastSize == 1
    if waiting.isEmpty then
      released = false
      while !released && !stopped do
        wait()
    var bytes = 0L
    val size  =
      waiting
        .iterator
        .take(maxGroupSize)
        .takeWhile { r =>
          bytes += TxnRecordCodec.encodedSize(r)
          bytes <= maxGroupBytes
        }
        .size
    val group = waiting.take(size.max(1)).toIndexedSeq
    waiting.dropInPlace(group.size)
    group
  }

  private def run(): Unit =
    var group = take(0)
    while group.nonEmpty do
      val failure =
        try
          log.append(group)
          None
        catch
          case e: Throwable =>
            Some(e)
      onAppend(Appended(group, failure))
      // The sequencer may add records before it hears of the failure
      group =
        if failure.isEmpty then
          take(group.size)
        else
          IndexedSeq.empty

end LogWriter

private[oltp] object LogWriter:
  /**
    * With [[CommitLog.maxTransactionBytes]], keeps an append, and a log segment that ends with it,
    * well below the 2 GB that one array holds
    */
  val MaxGroupBytes: Long = 64L << 20

  /** A finished append. After a failed one, the log may or may not hold the records */
  case class Appended(records: IndexedSeq[TxnRecord], failure: Option[Throwable])
