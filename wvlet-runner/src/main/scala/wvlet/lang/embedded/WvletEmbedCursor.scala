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
package wvlet.lang.embedded

import wvlet.lang.api.StatusCode

/**
  * Rows of a query run by [[WvletEmbed.openQuery]], read forward once, with the values described in
  * [[WvletEmbedResult]]. Rows past the engine's result memory budget are read back from a temporary
  * file, which [[close]] deletes: close every cursor, e.g. with try-with-resources. Reading a
  * closed cursor fails. A cursor holds no lock of its engine, so the engine runs other queries
  * meanwhile.
  *
  * A streaming cursor (`stream = true`) pulls its rows from the running query as it is read, each
  * pull taking the engine as a call does; a call of the engine for another query first moves the
  * remaining rows to memory and disk, as above. Closing a streaming cursor waits for a call running
  * on the engine.
  */
class WvletEmbedCursor private[lang] (
    /** The result columns */
    val columns: IndexedSeq[WvletEmbedColumn],
    source: Iterator[IndexedSeq[Any]],
    onClose: () => Unit,
    onCancel: () => Unit = () => (),
    arrowWriter: ((Array[Byte], Long) => Unit) => Unit = _ => throw WvletEmbedCursor.noArrow,
    private[embedded] val rowCount: Option[Long] = None,
    private[embedded] val isStreaming: Boolean = false
) extends Iterator[WvletEmbedRow]
    with AutoCloseable:
  @volatile
  private var closed = false

  @volatile
  private var cancelled = false

  // Runs each pull of a streaming cursor, e.g. as a call of its JDBC statement so that a cancel
  // of the statement reaches it
  @volatile
  private var pullGuard: WvletEmbedCursor.PullGuard = WvletEmbedCursor.PullGuard.direct

  private[lang] def setPullGuard(g: WvletEmbedCursor.PullGuard): Unit = pullGuard = g

  private[embedded] def guardPull[A](body: (() => Boolean) => A): A = pullGuard(body)

  /** The number of columns */
  def columnCount: Int = columns.size

  /** Whether [[close]] was called, directly or by closing the engine */
  def isClosed: Boolean = closed

  private def read[A](body: => A): A =
    if closed then
      throw WvletEmbedCursor.closedError
    try
      body
    catch
      // A close on another thread deletes the file being read
      case e: Throwable if closed =>
        throw WvletEmbedCursor.closedError

  // Called once with the number of rows read, when the query of a streaming cursor ends
  private var ended: (Option[Long], Option[Throwable]) => Unit = (_, _) => ()
  private var rowsRead                                         = 0L

  private[embedded] def onEnd(f: (Option[Long], Option[Throwable]) => Unit): Unit = ended = f

  private def end(failure: Option[Throwable]): Unit =
    val f = synchronized {
      val e = ended
      ended = (_, _) => ()
      e
    }
    f(Option.when(failure.isEmpty)(rowsRead), failure)

  private def pull[A](body: => A): A =
    try
      read(body)
    catch
      case e: Throwable if !closed =>
        end(Some(e))
        throw e

  override def hasNext: Boolean =
    val more = pull(source.hasNext)
    if !more then
      end(None)
    more

  private lazy val positions = ColumnPositions(columns)

  override def next(): WvletEmbedRow =
    val row = pull(source.next())
    rowsRead += 1
    row match
      case r: WvletEmbedRow =>
        r
      case values =>
        WvletEmbedRow(positions, values)

  /** Read the remaining rows into a [[WvletEmbedResult]], and close the cursor */
  def toResult: WvletEmbedResult =
    try WvletEmbedResult.of(columns, this.toIndexedSeq)
    finally close()

  /** Pass every row of an unread cursor to `emit` as Arrow IPC streams with their row counts */
  private[embedded] def writeArrow(emit: (Array[Byte], Long) => Unit): Unit = read(
    arrowWriter(emit)
  )

  /**
    * Stop a streaming cursor's query between reads: the next read fails with `QUERY_CANCELLED`. A
    * read already running is stopped by [[WvletEmbed.cancel]]
    */
  def cancel(): Unit =
    cancelled = true
    onCancel()

  /** Release the rows, deleting their temporary file */
  override def close(): Unit =
    val first = synchronized {
      val wasOpen = !closed
      closed = true
      wasOpen
    }
    if first then
      end(
        Option.when(cancelled)(StatusCode.QUERY_CANCELLED.newException("The query was cancelled"))
      )
      onClose()

end WvletEmbedCursor

object WvletEmbedCursor:
  /** Runs a pull, passing whether it was cancelled before it could start */
  private[lang] trait PullGuard:
    def apply[A](body: (() => Boolean) => A): A

  private[lang] object PullGuard:
    val direct: PullGuard =
      new PullGuard:
        def apply[A](body: (() => Boolean) => A): A = body(() => false)

  private def closedError = StatusCode.INVALID_ARGUMENT.newException("The query result is closed")

  private def noArrow = StatusCode
    .UNEXPECTED_STATE
    .newException("This query result has no Arrow batches")
