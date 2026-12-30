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
package wvlet.lang.server

import wvlet.lang.api.StatusCode
import wvlet.lang.engine.distributed.Crc32c
import wvlet.lang.engine.exec.MemoryPool
import wvlet.lang.engine.vector.Batch
import wvlet.lang.engine.vector.Schema
import wvlet.lang.runner.ResultArrow
import wvlet.lang.runner.ResultSink
import wvlet.lang.runner.TableRows
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath

import java.security.SecureRandom
import java.util.Base64
import scala.collection.mutable.ArrayBuffer

/**
  * The result batches of a query submitted over the native protocol, as Arrow IPC streams: the
  * query's worker appends them while the query runs, and fetches read them by index, waiting for
  * one not appended yet. Up to `memoryBudget` bytes stay in memory, counted in `pool`; the rest go
  * to files under `folder`, deleted with [[drop]].
  *
  * @param isDetached
  *   whether the query may run without a reader until it has rows, as one of the HTTP query API
  */
final class NativeResult(
    val slug: String,
    folder: IOPath,
    memoryBudget: Long,
    pool: MemoryPool,
    val isDetached: Boolean = false
):
  import NativeResult.*

  // Guarded by `this`
  private val batches      = ArrayBuffer.empty[Stored]
  private var memoryBytes  = 0L
  private var state: State = State.Open
  private var totalRows    = 0L
  private var truncated    = false
  // Files being written. The last writer of a dropped result deletes the folder, not drop()
  private var writing = 0
  // Why the result was dropped, when fetches should answer that instead of "expired"
  private var dropCause: Option[(StatusCode, String)] = None

  @volatile
  private var lastAccessMillis = System.currentTimeMillis()

  private val readers = java.util.concurrent.atomic.AtomicInteger(0)

  /** The rows stored so far */
  def rowCount: Long = synchronized(totalRows)

  /** Whether the result lacks rows, since another engine returned more than the server takes */
  def isTruncated: Boolean = synchronized(truncated)

  /** Whether the result is dropped: closed, cancelled, or expired */
  def isDropped: Boolean = synchronized(state == State.Dropped)

  /** Whether no fetch is waiting and none has come for `timeoutMillis` */
  def isIdle(nowMillis: Long, timeoutMillis: Long): Boolean =
    readers.get() == 0 && nowMillis - lastAccessMillis > timeoutMillis

  /** Whether the query should go on although no one reads: it has nothing yet that takes room */
  def runsUnread: Boolean = isDetached && synchronized(batches.isEmpty)

  /** Count a request about the query as a sign that someone will read the result */
  def touch(): Unit = lastAccessMillis = System.currentTimeMillis()

  /** A sink writing the query's engine batches into this result, in batches of `batchBytes` */
  def sink(batchBytes: Long): ResultSink =
    (schema: Schema, next: () => Batch | Null) =>
      val encoder = ResultArrow.StreamEncoder(schema.names, schema.types, batchBytes, append)
      var b       = next()
      while b != null do
        encoder.add(b.nn)
        b = next()
      encoder.finish()

  /** Store the rows of a query that ran on another engine */
  def storeRows(t: TableRows, batchBytes: Long, isTruncated: Boolean): Unit =
    ResultArrow.encodeRows(t, batchBytes, append)
    synchronized {
      truncated = isTruncated
    }

  /** Add the next batch. Fails once the result is dropped, which stops the query */
  def append(bytes: Array[Byte], rows: Long): Unit =
    val crc               = Integer.toUnsignedLong(Crc32c.of(bytes))
    val (index, inMemory) = synchronized {
      if state != State.Open then
        throw StatusCode.QUERY_CANCELLED.newException("The query's result was closed")
      val keep = memoryBytes + bytes.length <= memoryBudget && !pool.isOverCapacity
      if keep then
        memoryBytes += bytes.length
        pool.holdOutsideQueries(bytes.length)
      else
        writing += 1
      (batches.size, keep)
    }
    val stored =
      if inMemory then
        Stored.InMemory(bytes, rows, crc)
      else
        val path = folder / s"${index}.arrow"
        try
          FileSystem.createDirectoryIfNotExists(folder)
          FileSystem.writeBytes(path, bytes)
        finally
          endWrite()
        Stored.Spilled(path, rows, crc)
    synchronized {
      if state == State.Dropped then
        throw StatusCode.QUERY_CANCELLED.newException("The query's result was closed")
      if batches.isEmpty then
        touch()
      batches += stored
      totalRows += rows
      notifyAll()
    }

  end append

  private def endWrite(): Unit =
    val deletes = synchronized {
      writing -= 1
      state == State.Dropped && writing == 0
    }
    if deletes then
      FileSystem.deleteRecursively(folder)

  /** Mark the result complete. A result with no batches is a statement without a table result */
  def finish(): Unit = synchronized {
    if state == State.Open then
      touch()
      state = State.Finished
      notifyAll()
  }

  /** Mark the query failed: fetches past the stored batches answer the error */
  def fail(code: StatusCode, message: String): Unit = synchronized {
    if state == State.Open then
      touch()
      state = State.Failed(code, message)
      notifyAll()
  }

  /** Drop the batches, their memory, and their files; later fetches answer "expired" */
  def drop(cause: Option[(StatusCode, String)] = None): Unit =
    val deletes = synchronized {
      val was = state == State.Dropped
      if !was then
        dropCause = cause
      state = State.Dropped
      batches.clear()
      release(memoryBytes)
      notifyAll()
      !was && writing == 0
    }
    if deletes then
      FileSystem.deleteRecursively(folder)

  // The caller holds `this`
  private def release(bytes: Long): Unit =
    if bytes > 0 then
      memoryBytes -= bytes
      pool.holdOutsideQueries(-bytes)

  /**
    * The answer for batch `index`, waiting up to `waitMillis` while the query may still add it.
    * With `settle`, it also waits, within the same time, until the query adds another batch or
    * ends, so a result of one batch is answered with its totals: the reader then needs no other
    * request
    */
  def await(index: Int, waitMillis: Long, settle: Boolean = false): Answer =
    readers.incrementAndGet()
    try
      awaitAnswer(index, waitMillis, settle)
    finally
      lastAccessMillis = System.currentTimeMillis()
      readers.decrementAndGet()

  private def awaitAnswer(index: Int, waitMillis: Long, settle: Boolean): Answer =
    val deadline         = System.nanoTime() + waitMillis * 1000000L
    val (stored, answer) = synchronized {
      var remaining = deadline - System.nanoTime()
      def unsettled = settle && batches.size == index + 1
      while (index >= batches.size || unsettled) && state == State.Open && remaining > 0 do
        wait(math.max(1L, remaining / 1000000L))
        remaining = deadline - System.nanoTime()
      if index < batches.size && state != State.Dropped then
        (Some(batches(index)), Answer.NotYet)
      else
        val a =
          state match
            case State.Open =>
              Answer.NotYet
            case State.Finished =>
              Answer.End(batches.size, totalRows, truncated)
            case State.Failed(code, message) =>
              Answer.Failed(code, message)
            case State.Dropped =>
              dropCause.fold(Answer.Expired)(Answer.Failed(_, _))
        (None, a)
    }
    stored match
      case Some(s) =>
        val bytes =
          s match
            case Stored.InMemory(b, _, _) =>
              b
            case Stored.Spilled(path, _, _) =>
              try
                FileSystem.readBytes(path)
              catch
                case e: Exception if isDropped =>
                  return Answer.Expired
        // Totals go out with every batch once known, so a reader learns them early
        val (count, rows, trunc) = synchronized {
          if state == State.Finished then
            (Some(batches.size), Some(totalRows), truncated)
          else
            (None, None, false)
        }
        Answer.Batch(index, bytes, s.rows, s.crc, count, rows, trunc)
      case None =>
        answer

  end awaitAnswer

end NativeResult

object NativeResult:
  private val random = SecureRandom()

  /** A new slug: 128 random bits, URL-safe */
  def newSlug(): String =
    val b = new Array[Byte](16)
    random.nextBytes(b)
    Base64.getUrlEncoder.withoutPadding().encodeToString(b)

  private enum State:
    case Open
    case Finished
    case Failed(code: StatusCode, message: String)
    case Dropped

  private enum Stored(val rows: Long, val crc: Long):
    case InMemory(bytes: Array[Byte], r: Long, c: Long) extends Stored(r, c)
    case Spilled(path: IOPath, r: Long, c: Long)        extends Stored(r, c)

  /** The answer to a batch fetch */
  enum Answer:
    /** The batch, with the result's totals once the query finished */
    case Batch(
        index: Int,
        bytes: Array[Byte],
        rows: Long,
        crc: Long,
        batchCount: Option[Int],
        totalRows: Option[Long],
        truncated: Boolean
    )

    /** The query hasn't produced the batch within the wait */
    case NotYet

    /** Past the last batch of a finished query */
    case End(batchCount: Int, totalRows: Long, truncated: Boolean)

    /** Past the stored batches of a failed query */
    case Failed(code: StatusCode, message: String)

    /** The result was dropped */
    case Expired

end NativeResult
