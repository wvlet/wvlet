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
package wvlet.lang.compiler.analyzer.trino

import wvlet.lang.compiler.Name
import wvlet.lang.compiler.QueryCancel
import wvlet.lang.compiler.connector.QueryHandle
import wvlet.lang.compiler.connector.QueryResult
import wvlet.lang.compiler.connector.QueryResultRow
import wvlet.lang.compiler.connector.QueryState
import wvlet.lang.compiler.connector.QueryStats
import wvlet.lang.compiler.query.QueryAudit
import wvlet.lang.compiler.query.QueryProgressMonitor
import wvlet.lang.model.DataType.NamedType
import wvlet.uni.http.Http
import wvlet.uni.http.HttpMethod
import wvlet.uni.http.HttpSyncClient
import wvlet.uni.http.Request
import wvlet.uni.json.JSON.JSONArray
import wvlet.uni.json.JSON.JSONLong
import wvlet.uni.json.JSON.JSONObject
import wvlet.uni.json.JSON.JSONString
import wvlet.uni.log.LogSupport

import java.util.concurrent.atomic.AtomicBoolean

/**
  * Cross-platform `QueryHandle` backed by uni's `HttpSyncClient` and the Trino client protocol.
  *
  * Lifecycle:
  *   - `Trino.submit` calls `consume(firstResponse)` before returning the handle, so `queryId` and
  *     the initial `state`/`stats`/columns are populated by the time the caller sees the handle.
  *   - `await()` runs the `nextUri` pagination loop, accumulating rows and pushing per-page
  *     [[QueryStats]] through the [[QueryProgressMonitor]]. Idempotent — caches the materialized
  *     result for subsequent calls.
  *   - `cancel()` is safe from any thread. Sets a cooperative flag (so an in-flight loop iteration
  *     exits at the next boundary) and fires `DELETE` on the last `nextUri`. The DELETE is
  *     best-effort: a non-2xx response is logged, never thrown, so the consumer thread isn't
  *     surprised by a cancellation that the server rejected.
  *   - `close()` cancels if not yet terminal, then closes the `HttpSyncClient`. Idempotent.
  */
class TrinoQueryHandle(
    client: HttpSyncClient,
    config: TrinoConfig,
    progressMonitor: QueryProgressMonitor,
    audit: Option[QueryAudit] = None
) extends QueryHandle
    with LogSupport:

  @volatile
  private var _queryId: Option[String] = None

  @volatile
  private var _stats: QueryStats = QueryStats(QueryState.Queued)

  @volatile
  private var lastNextUri: Option[String] = None

  @volatile
  private var cancelRequested: Boolean = false

  @volatile
  private var closed: Boolean = false

  @volatile
  private var cachedResult: Option[QueryResult] = None

  @volatile
  private var streaming: Boolean = false

  private var columnsSnapshot: Option[Seq[NamedType]] = None
  private val rowsBuilder                             = List.newBuilder[QueryResultRow]

  override def queryId: Option[String] = _queryId
  override def state: QueryState       = _stats.state
  override def stats: QueryStats       = _stats

  /**
    * Drive the pagination loop until `nextUri` is absent (Trino's protocol-canonical signal that
    * the query is fully drained, including any final error page) or the caller has cancelled. The
    * `stats.state` value is intentionally NOT used as the loop condition: a coordinator can report
    * `FINISHED`/`FAILED` while still serving a `nextUri` for buffered rows or the final error
    * payload, and trusting `state` would truncate the result. `stats.state` is for progress
    * reporting only. Errors land via `checkError(json)` inside `consume`.
    *
    * Idempotent — caches the materialized result so subsequent calls return the same value without
    * re-running the loop.
    */
  override def await(): QueryResult = synchronized {
    cachedResult match
      case Some(r) =>
        r
      case None =>
        if streaming then
          throw IllegalStateException(
            s"Query ${_queryId.getOrElse(
                "?"
              )} is being streamed via batches(); its rows are handed off page by page and cannot be materialized with await()"
          )
        while lastNextUri.isDefined && !cancelRequested do
          consume(fetchNextPage())
        val result = QueryResult(columnsSnapshot.getOrElse(Seq.empty), rowsBuilder.result())
        cachedResult = Some(result)
        result
  }

  /**
    * Stream the result one Trino protocol page per batch, never holding more than a page of rows in
    * memory. The first batch replays any rows already folded in by `submit`'s initial `consume`;
    * subsequent pages are fetched lazily as the iterator advances. Follows the [[QueryHandle]]
    * contract: every batch carries the column metadata, an empty result yields one zero-row batch,
    * and `await()` becomes unavailable once streaming has started.
    */
  override def batches(): Iterator[QueryResult] = synchronized {
    cachedResult match
      case Some(r) =>
        Iterator.single(r)
      case None =>
        if streaming then
          throw IllegalStateException(
            s"batches() of query ${_queryId.getOrElse(
                "?"
              )} was already consumed — the stream is single-pass"
          )
        streaming = true
        new Iterator[QueryResult]:
          // Rows accumulated before streaming began (the pages `submit` consumed eagerly)
          private var firstRows: Option[List[QueryResultRow]] =
            val rows = rowsBuilder.result()
            rowsBuilder.clear()
            Some(rows)
          private var pending: Option[QueryResult] = None
          private var yieldedAny                   = false

          private def columns: Seq[NamedType] = columnsSnapshot.getOrElse(Seq.empty)

          override def hasNext: Boolean =
            while pending.isEmpty do
              firstRows match
                case Some(rows) =>
                  firstRows = None
                  if rows.nonEmpty then
                    pending = Some(QueryResult(columns, rows))
                case None =>
                  if lastNextUri.isEmpty || cancelRequested then
                    // Drained (or cancelled): emit a final empty batch if nothing was yielded so
                    // consumers always observe the result schema
                    if !yieldedAny then
                      yieldedAny = true
                      pending = Some(QueryResult(columns, Nil))
                    else
                      return false
                  else
                    val pageRows = consume(fetchNextPage())
                    if pageRows.nonEmpty then
                      pending = Some(QueryResult(columns, pageRows))
            true

          override def next(): QueryResult =
            if !hasNext then
              throw java.util.NoSuchElementException("next on an exhausted Trino batch stream")
            val batch = pending.get
            pending = None
            yieldedAny = true
            batch
        end new
  }

  /** GET the next page of the pagination loop and parse its body, surfacing Trino errors. */
  private def fetchNextPage(): JSONObject =
    if QueryCancel.isRequested then
      // Ctrl-C in the npm REPL: stop the query on the server too, then end the loop
      cancel()
      throw QueryCancel.cancelled()
    val uri  = lastNextUri.get
    val req  = Trino.pageRequest(HttpMethod.GET, uri, config, audit)
    val resp = Trino.sendOrThrow(client, req)
    val json = Trino.parseBody(resp)
    if json.get("error").isDefined then
      // The page of an error also holds what the query used
      updateStats(json)
      reportEnd()
    Trino.checkError(json)
    json

  // Whether the monitor knows what the query used. A cancel may come from another thread
  private val endReported = AtomicBoolean()

  private def reportEnd(): Unit =
    if endReported.compareAndSet(false, true) then
      progressMonitor.statementEnded(_stats.usage)

  /**
    * Ask Trino to abort the query. Sets a cooperative flag the `await()` loop checks at the next
    * iteration boundary, then issues `DELETE` on the last known `nextUri` so the server stops
    * working immediately. Idempotent and safe from any thread; failures from the DELETE are logged
    * but never thrown — callers expect cancel to be non-fatal.
    *
    * Uses a freshly-constructed `HttpSyncClient` for the DELETE rather than the handle's `client`,
    * because uni's `HttpSyncClient` may not be safe under concurrent `send` calls on every platform
    * (libcurl's `curl_easy` is single-threaded; Node's worker_threads channel is single-threaded;
    * only Apache HttpClient is fully concurrent). One extra short-lived client costs little and
    * makes thread-safety platform-independent.
    */
  override def cancel(): Unit =
    if !cancelRequested && !state.isTerminal then
      cancelRequested = true
      // Transition state to Canceled immediately so callers polling `handle.state` after `cancel()`
      // see the cancellation, even if `await()` is never called. The DELETE below is best-effort
      // and may fail — the local state still reflects "the caller asked to stop". Also push the
      // final stats through the progress monitor so passive consumers (e.g. the REPL status line)
      // observe the terminal state without having to await.
      _stats = _stats.copy(state = QueryState.Canceled)
      progressMonitor.reportProgress(_stats)
      reportEnd()
      lastNextUri.foreach(sendCancelRequest)

  /**
    * Fire the best-effort DELETE of `cancel()`. Factored out so protocol-level tests can stub it.
    */
  protected def sendCancelRequest(uri: String): Unit =
    val cancelClient = Http.client.withBaseUri(config.baseUri).newSyncClient
    try
      val req  = Trino.pageRequest(HttpMethod.DELETE, uri, config, audit)
      val resp = cancelClient.send(req)
      if !resp.status.isSuccessful then
        warn(
          s"Trino cancel for query ${_queryId.getOrElse("?")} returned ${resp.status.code} ${resp
              .status
              .reason}"
        )
    catch
      case e: Throwable =>
        warn(s"Trino cancel for query ${_queryId.getOrElse("?")} failed: ${e.getMessage}")
    finally
      cancelClient.close()

  override def close(): Unit =
    if !closed then
      closed = true
      try
        if !state.isTerminal then
          cancel()
        // Trino may have finished before its last rows were read
        reportEnd()
      finally
        client.close()

  /**
    * Internal: fold one Trino response page into the handle's state and return the page's rows.
    * Used by `Trino.submit` (first page), `await()`, and the `batches()` stream (subsequent pages).
    * While streaming, rows are NOT accumulated in the handle — the returned page is the only copy,
    * which is what keeps memory bounded.
    */
  private[trino] def consume(json: JSONObject): List[QueryResultRow] =
    extractQueryId(json)
    collectColumns(json)
    val pageRows = collectRows(json)
    if !streaming then
      rowsBuilder ++= pageRows
    updateStats(json)
    lastNextUri = nextUri(json)
    progressMonitor.reportProgress(_stats)
    if lastNextUri.isEmpty then
      reportEnd()
    pageRows

  private def extractQueryId(json: JSONObject): Unit =
    if _queryId.isEmpty then
      json
        .get("id")
        .collect { case s: JSONString =>
          s.v
        }
        .foreach(id => _queryId = Some(id))

  private def collectColumns(json: JSONObject): Unit =
    if columnsSnapshot.isEmpty then
      json
        .get("columns")
        .foreach {
          case arr: JSONArray =>
            val cols =
              arr
                .v
                .collect { case obj: JSONObject =>
                  NamedType(
                    Name.termName(Trino.stringField(obj, "name")),
                    Trino.parseTrinoType(Trino.stringField(obj, "type", "any"))
                  )
                }
                .toList
            columnsSnapshot = Some(cols)
          case _ =>
        }

  private def collectRows(json: JSONObject): List[QueryResultRow] = json
    .get("data")
    .collect { case arr: JSONArray =>
      arr
        .v
        .collect { case row: JSONArray =>
          QueryResultRow(row.v.map(Trino.stringifyCell).toList)
        }
        .toList
    }
    .getOrElse(Nil)

  private def nextUri(json: JSONObject): Option[String] = json
    .get("nextUri")
    .collect { case s: JSONString =>
      s.v
    }

  /**
    * Parse Trino's `stats` block into wvlet's [[QueryStats]]. Trino reports both `processedRows` /
    * `processedBytes` (lifetime totals) and `state`. Missing or non-numeric fields fall back to
    * `None` — every numeric is optional on the wvlet side.
    */
  // A page that was on its way when the query was cancelled leaves it cancelled. The flag is read
  // after the write, since a cancel in between sets the state after the flag
  private def updateStats(json: JSONObject): Unit =
    _stats = parseStats(json)
    if cancelRequested then
      _stats = _stats.copy(state = QueryState.Canceled)

  private def parseStats(json: JSONObject): QueryStats =
    val statsObj: Option[JSONObject] = json
      .get("stats")
      .collect { case obj: JSONObject =>
        obj
      }
    statsObj match
      case None =>
        _stats
      case Some(obj) =>
        QueryStats(
          state = obj
            .get("state")
            .collect { case s: JSONString =>
              QueryState.fromTrino(s.v)
            }
            .getOrElse(_stats.state),
          rowsProcessed = longField(obj, "processedRows"),
          bytesProcessed = longField(obj, "processedBytes"),
          elapsedMs = longField(obj, "elapsedTimeMillis"),
          splitsCompleted = longField(obj, "completedSplits").map(_.toInt),
          splitsTotal = longField(obj, "totalSplits").map(_.toInt),
          cpuMs = longField(obj, "cpuTimeMillis"),
          peakMemoryBytes = longField(obj, "peakMemoryBytes"),
          spilledBytes = longField(obj, "spilledBytes")
        )

  private def longField(obj: JSONObject, name: String): Option[Long] = obj
    .get(name)
    .collect { case n: JSONLong =>
      n.v
    }

end TrinoQueryHandle
