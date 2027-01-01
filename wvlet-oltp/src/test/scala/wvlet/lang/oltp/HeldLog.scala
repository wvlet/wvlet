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

import wvlet.uni.test.AssertionFailure
import wvlet.uni.test.TestSource

import java.util.concurrent.Semaphore

/** A log whose appends end only when the test lets them, in success or in failure */
class HeldLog(log: CommitLog = MemoryCommitLog()) extends CommitLog:
  private val permits = Semaphore(0)

  @volatile
  var failing = false

  /** The last version handed to the log */
  @volatile
  var written = 0L

  /** The thread of the last append */
  @volatile
  var appender = ""

  def finishAppend(): Unit = permits.release()

  override def append(records: IndexedSeq[TxnRecord]): Unit =
    appender = Thread.currentThread().getName
    written = records.last.version
    permits.acquire()
    log.append(records)
    if failing then
      throw java.io.IOException("injected sync failure")

  override def readFrom(version: Long): Iterator[TxnRecord] = log.readFrom(version)
  override def lastVersion: Long                            = log.lastVersion
  override def truncateBefore(version: Long): Unit          = log.truncateBefore(version)
  override def close(): Unit                                = log.close()

end HeldLog

/** Writes a group to the log and then fails, as a failed sync does, while `failing` */
class FailingLog(log: CommitLog, failing: () => Boolean) extends CommitLog:
  override def append(records: IndexedSeq[TxnRecord]): Unit =
    log.append(records)
    if failing() then
      throw java.io.IOException("injected sync failure")

  override def readFrom(version: Long): Iterator[TxnRecord] = log.readFrom(version)
  override def lastVersion: Long                            = log.lastVersion
  override def truncateBefore(version: Long): Unit          = log.truncateBefore(version)
  override def close(): Unit                                = log.close()

end FailingLog

/** A log whose truncations, which follow a flush, wait until the test lets them end */
class HeldTruncations(log: CommitLog) extends CommitLog:
  private val open = java.util.concurrent.CountDownLatch(1)

  /** Whether a flush got to its truncation */
  @volatile
  var reached = false

  def release(): Unit = open.countDown()

  override def truncateBefore(version: Long): Unit =
    reached = true
    open.await()
    log.truncateBefore(version)

  override def append(records: IndexedSeq[TxnRecord]): Unit = log.append(records)
  override def readFrom(version: Long): Iterator[TxnRecord] = log.readFrom(version)
  override def lastVersion: Long                            = log.lastVersion
  override def close(): Unit                                = log.close()

end HeldTruncations

object HeldLog:
  /** Waits for a condition that other threads bring about */
  def eventually(what: => String, seconds: Int = 20)(cond: => Boolean)(using
      source: TestSource
  ): Unit =
    val deadline = System.nanoTime() + seconds * 1000000000L
    // Once per pass: a condition that held may not hold a moment later
    while !cond do
      if System.nanoTime() > deadline then
        throw AssertionFailure(s"Timed out after ${seconds} s: ${what}", source)
      Thread.sleep(1)
