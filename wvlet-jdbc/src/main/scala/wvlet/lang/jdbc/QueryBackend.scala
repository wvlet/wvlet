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
package wvlet.lang.jdbc

import wvlet.lang.api.StatusCode
import wvlet.lang.embedded.BoundQuery
import wvlet.lang.embedded.WvletEmbed
import wvlet.lang.embedded.WvletEmbedColumn
import wvlet.lang.embedded.WvletEmbedCursor
import wvlet.lang.embedded.WvletEmbedResult
import wvlet.lang.runner.connector.StatementResult
import wvlet.lang.runner.connector.WvletStatementClient

/** Where a [[WvletConnection]] runs its statements: an engine in this process, or a server */
private[jdbc] trait QueryBackend extends AutoCloseable:
  def openQuery(
      q: BoundQuery,
      maxRows: Int,
      stream: Boolean,
      cancelled: () => Boolean
  ): WvletEmbedCursor

  /** Run a query of the driver itself, such as one for metadata */
  def query(q: BoundQuery, cancelled: () => Boolean): WvletEmbedResult =
    openQuery(q, 0, false, cancelled).toResult

  /** Whether the engine can be reached, waiting for `timeoutSeconds`, or for the default with 0 */
  def isAlive(timeoutSeconds: Int): Boolean = true

  /** Stop the running call */
  def cancel(): Unit

  /**
    * Before a call with a timeout: move streamed rows off the engine, so the timeout is the call's
    */
  def spoolOpenStreams(): Unit = ()

  /** The engine in this process, which user-defined functions need */
  def embedded: Option[WvletEmbed] = None

/** The engine in this process: `jdbc:wvlet:<folder>` */
private[jdbc] class EmbeddedBackend(engine: WvletEmbed) extends QueryBackend:
  override def openQuery(
      q: BoundQuery,
      maxRows: Int,
      stream: Boolean,
      cancelled: () => Boolean
  ): WvletEmbedCursor = engine.openQuery(q, maxRows, stream, cancelled)

  override def query(q: BoundQuery, cancelled: () => Boolean): WvletEmbedResult = engine
    .queryUnrecorded(q, cancelled)

  override def cancel(): Unit               = engine.cancel()
  override def spoolOpenStreams(): Unit     = engine.spoolOpenStreams()
  override def embedded: Option[WvletEmbed] = Some(engine)
  override def close(): Unit                = engine.close()

/**
  * A Wvlet server, over its native query protocol: `jdbc:wvlet://host[:port]`. The connection is
  * one server session. Rows come as the result set reads them, a few batches ahead
  */
private[jdbc] class RemoteBackend(client: WvletStatementClient) extends QueryBackend:
  // The result of the running call, which cancel() stops
  @volatile
  private var running: StatementResult | Null = null

  // Cursors the connection's result sets still read, closed with the connection
  private val open = java.util.concurrent.ConcurrentHashMap.newKeySet[WvletEmbedCursor]()

  override def openQuery(
      q: BoundQuery,
      maxRows: Int,
      stream: Boolean,
      cancelled: () => Boolean
  ): WvletEmbedCursor =
    if cancelled() then
      throw StatusCode.QUERY_CANCELLED.newException("The query was cancelled")
    val result = client.execute(q.text, Some(q.language.toString.toLowerCase))
    running = result
    try
      if cancelled() then
        result.cancel()
        throw StatusCode.QUERY_CANCELLED.newException("The query was cancelled")
      val columns = result.columns.map(c => WvletEmbedColumn(c.name, c.typeName))
      lazy val cursor: WvletEmbedCursor = WvletEmbedCursor(
        columns,
        result.rows,
        () =>
          open.remove(cursor)
          result.close()
        ,
        () => result.cancel()
      )
      open.add(cursor)
      cursor
    catch
      case e: Throwable =>
        result.close()
        throw e
    finally
      running = null

  end openQuery

  override def cancel(): Unit =
    val r = running
    if r != null then
      r.cancel()

  override def isAlive(timeoutSeconds: Int): Boolean = client.isServerAlive(timeoutSeconds * 1000L)

  override def close(): Unit =
    open.forEach(_.close())
    open.clear()
    client.close()

end RemoteBackend
