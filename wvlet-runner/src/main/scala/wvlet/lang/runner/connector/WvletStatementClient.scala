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
package wvlet.lang.runner.connector

import java.util.concurrent.atomic.AtomicBoolean
import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.api.v1.query.StatementProtocol as P
import wvlet.lang.api.v1.query.StatementError
import wvlet.lang.api.v1.query.StatementRequest
import wvlet.lang.engine.distributed.Crc32c
import wvlet.lang.compiler.Name
import wvlet.lang.model.DataType
import wvlet.lang.model.DataType.NamedType
import wvlet.lang.model.DataType.SchemaType
import wvlet.lang.runner.DecodedRows
import wvlet.lang.runner.QueryResult
import wvlet.lang.runner.TableRows
import wvlet.lang.runner.ResultArrow
import wvlet.lang.runner.ResultColumn
import wvlet.lang.runner.compat.Pending
import wvlet.lang.runner.compat.Prefetch
import wvlet.lang.runner.compat.Prefetcher
import wvlet.lang.runner.compat.Sleep
import wvlet.uni.http.Http
import wvlet.uni.http.HttpException
import wvlet.uni.http.HttpMaxRetryException
import wvlet.uni.http.Request
import wvlet.uni.http.Response
import wvlet.uni.log.LogSupport
import wvlet.uni.util.ULID
import wvlet.uni.weaver.Weaver

import scala.collection.immutable.ListMap
import scala.collection.mutable
import scala.util.Try
import scala.util.Using
import scala.util.control.NonFatal

/**
  * A client of a wvlet server's native query protocol ([[P]]): it submits a query, reads the first
  * result batch from the submit's answer, and fetches the others by index, `prefetch` at a time on
  * the JVM (one at a time on Scala.js and Native).
  *
  * One server session per client, so `use` statements persist across its queries. Not thread-safe;
  * each [[StatementResult]] is read by one thread.
  *
  * @param waitMillis
  *   how long a submit waits on the server for the first batch
  * @param fetchWaitMillis
  *   how long a batch fetch waits on the server for a batch the query hasn't produced yet
  * @param queue
  *   the server queue to ask for
  * @param clientTag
  *   a tag that the server's queue rules can match
  * @param source
  *   the name of the client program, which the queue rules can match too
  * @param reconnectMillis
  *   how long a fetch asks again while the server doesn't answer, e.g. as it restarts
  * @param tokenSource
  *   gives the token of each request instead of `token`, for one that may expire while a query
  *   runs. Requests call it from several threads
  */
class WvletStatementClient(
    baseUri: String,
    token: Option[String] = None,
    profile: Option[String] = None,
    prefetch: Int = WvletStatementClient.DefaultPrefetch,
    waitMillis: Long = WvletStatementClient.DefaultWaitMillis,
    fetchWaitMillis: Long = WvletStatementClient.DefaultFetchWaitMillis,
    queue: Option[String] = None,
    clientTag: Option[String] = None,
    source: Option[String] = None,
    reconnectMillis: Long = WvletStatementClient.DefaultReconnectMillis,
    tokenSource: Option[() => Option[String]] = None
) extends AutoCloseable
    with LogSupport:

  /** The server session of this client's queries */
  val sessionId: String = ULID.newULIDString

  /**
    * Whether the server answers its health check within `timeoutMillis`, or within 10 seconds when
    * it is 0. It doesn't check the token
    */
  def isServerAlive(timeoutMillis: Long): Boolean =
    val limit =
      if timeoutMillis > 0 then
        timeoutMillis
      else
        10_000L
    try
      Using.resource(
        Http
          .client
          .withBaseUri(baseUri)
          .withConnectTimeoutMillis(limit)
          .withReadTimeoutMillis(limit)
          .noRetry
          .newSyncClient
      )(_.send(Request.get("/health")).status.isSuccessful)
    catch
      case NonFatal(e) =>
        debug(s"No answer from ${baseUri}: ${e.getMessage}")
        false

  private val http =
    Http
      .client
      .withBaseUri(baseUri)
      .withRequestFilter { req =>
        // Batches are Arrow bytes; identity keeps the Native (libcurl) client from seeing gzip
        val r = req.setHeader("Accept-Encoding", "identity")
        tokenSource
          .fold(token)(_())
          .map(t => r.setHeader("Authorization", s"Bearer ${t}"))
          .getOrElse(r)
      }
      .withReadTimeoutMillis(math.max(waitMillis, fetchWaitMillis) + 60000L)
      .withMaxResponseBytes(Prefetch.maxResponseBytes)
      .noRetry
      .newSyncClient

  // Whether the user was told that the server doesn't answer
  private val unreachable = AtomicBoolean()

  private val requestCodec = Weaver.of[StatementRequest]

  override def close(): Unit = http.close()

  /**
    * Submit a query and return its result, whose first batch may already be here. Throws
    * [[wvlet.lang.api.WvletLangException]] when the server rejects the query or it fails before
    * answering
    *
    * @param language
    *   `wvlet` (default), `sql`, or `auto`
    */
  def execute(query: String, language: Option[String] = None): StatementResult =
    val body = requestCodec.toJson(
      StatementRequest(
        query = query,
        language = language,
        sessionId = Some(sessionId),
        profile = profile,
        requestId = Some(ULID.newULIDString),
        waitMillis = Some(waitMillis),
        queue = queue,
        clientTag = clientTag,
        source = source
      )
    )
    val resp    = send(Request.post(P.BasePath).withJsonContent(body))
    val queryId = resp.header(P.QueryIdHeader)
    val slug    = resp.header(P.SlugHeader)
    (queryId, slug) match
      case (Some(id), Some(s)) =>
        StatementResult(this, id, s, WvletStatementClient.answerOf(resp, 0), prefetch.max(1))
      case _ =>
        throw WvletStatementClient.errorOf(resp)

  private[connector] def fetch(queryId: String, slug: String, index: Int): BatchAnswer =
    var answer: BatchAnswer = null
    var failures            = 0
    var firstFailure        = 0L
    while answer == null do
      val resp =
        try
          send(
            Request
              .post(P.batchPath(queryId, slug, index))
              .addQueryParam(P.WaitParam, fetchWaitMillis.toString)
          )
        catch
          // A fetch reads a stored batch, so it is safe to send again: after the server closed a
          // pooled keep-alive connection under it, or restarted, which a long query may survive
          case e: WvletLangException
              if e.getCause.isInstanceOf[WvletStatementClient.ConnectionFailure] &&
                (failures == 0 || System.currentTimeMillis() - firstFailure < reconnectMillis) =>
            if failures == 0 then
              firstFailure = System.currentTimeMillis()
            failures += 1
            // Of all batches asked for at once, one says so
            if failures == WvletStatementClient.QuietRetries &&
              unreachable.compareAndSet(false, true)
            then
              info(s"The server doesn't answer. Asking again for up to ${reconnectMillis / 1000} s")
            debug(s"Retrying batch ${index} of query ${queryId}: ${e.getMessage}")
            Sleep.sleepMillis((100L * failures).min(1000L))
            null
      if resp != null then
        failures = 0
        unreachable.set(false)
        // 202: the batch isn't there yet; ask again
        if resp.statusCode != 202 then
          answer = WvletStatementClient.answerOf(resp, index)
    end while
    answer

  end fetch

  private[connector] def post(path: String): Unit = send(Request.post(path))

  private[connector] def newPrefetcher(): Prefetcher = Prefetch.newPrefetcher(prefetch)

  // uni's client throws on error statuses; the protocol reads them as answers
  private def send(req: Request): Response =
    try
      http.send(req)
    catch
      case e: HttpException if e.response.isDefined =>
        e.response.get
      case e: HttpMaxRetryException =>
        e.getCause match
          case h: HttpException if h.response.isDefined =>
            h.response.get
          case null =>
            e.response
          // A connection or read failure, which uni answers with a 500 of its own
          case c =>
            throw connectionFailure(req, c)
      case e: WvletLangException =>
        throw e
      case e: Exception =>
        throw connectionFailure(req, e)

  private def connectionFailure(req: Request, cause: Throwable): WvletLangException = StatusCode
    .INTERNAL_ERROR
    .newException(
      s"Request to ${baseUri}${req.path} failed: ${cause}${WvletStatementClient.httpsHint(
          baseUri
        )}",
      WvletStatementClient.ConnectionFailure(cause)
    )

end WvletStatementClient

/** An answer to a submit or a batch fetch */
private[connector] case class BatchAnswer(
    // The Arrow stream of the batch, if the answer holds one
    body: Option[Array[Byte]],
    status: Option[String],
    batchCount: Option[Int],
    rowCount: Option[Long],
    truncated: Boolean
)

object WvletStatementClient:
  // A server speaks plain HTTP unless a proxy adds HTTPS, which clients expect beyond this machine
  private[connector] def httpsHint(baseUri: String): String =
    if baseUri.startsWith("https:") then
      ". If this server has no HTTPS and you trust the network, use --no-https, " +
        "\"useHttps\": false in the profile, or ssl=false in a JDBC URL"
    else
      ""

  /** The cause of a request that got no answer: the connection failed or closed mid-response */
  private[connector] class ConnectionFailure(cause: Throwable) extends Exception(cause)

  // Failures before the user is told; a pooled connection that closed is the first
  private val QuietRetries = 4

  /** Long enough for a server to restart */
  val DefaultReconnectMillis: Long = 60_000

  val DefaultPrefetch: Int         = 4
  val DefaultWaitMillis: Long      = 1000L
  val DefaultFetchWaitMillis: Long = 10000L

  private[connector] def answerOf(resp: Response, index: Int): BatchAnswer =
    def header(name: String) = resp.header(name)
    resp.statusCode match
      case 200 =>
        val body = resp.contentAsBytes.getOrElse(Array.emptyByteArray)
        header(P.Crc32cHeader).foreach { expected =>
          val actual = Integer.toUnsignedLong(Crc32c.of(body)).toString
          if actual != expected then
            throw StatusCode
              .CORRUPTED_RESULT_BATCH
              .newException(s"Result batch ${index} failed its checksum")
        }
        BatchAnswer(
          Some(body),
          header(P.StatusHeader),
          header(P.BatchCountHeader).flatMap(_.toIntOption),
          header(P.RowCountHeader).flatMap(_.toLongOption),
          header(P.TruncatedHeader).contains("true")
        )
      case 202 | 204 =>
        BatchAnswer(
          None,
          header(P.StatusHeader),
          header(P.BatchCountHeader).flatMap(_.toIntOption),
          header(P.RowCountHeader).flatMap(_.toLongOption),
          header(P.TruncatedHeader).contains("true")
        )
      case _ =>
        throw errorOf(resp)

  /** The error an error answer reports: its status code and message */
  private[connector] def errorOf(resp: Response): Throwable =
    val code = resp
      .header(P.ErrorCodeHeader)
      .flatMap(c => StatusCode.values.find(_.name == c))
      .getOrElse {
        // Answered before the protocol handler, e.g. by the token filter
        resp.statusCode match
          case 401 =>
            StatusCode.UNAUTHENTICATED
          case 403 =>
            StatusCode.PERMISSION_DENIED
          case 429 =>
            StatusCode.RESOURCE_EXHAUSTED
          case 410 =>
            StatusCode.INVALID_ARGUMENT
          case c if c >= 500 =>
            StatusCode.INTERNAL_ERROR
          case _ =>
            StatusCode.QUERY_EXECUTION_FAILURE
      }
    val message =
      try
        resp.contentAsString.map(errorCodec.fromJson(_).message).getOrElse(resp.status.reason)
      catch
        case NonFatal(_) =>
          resp.contentAsString.getOrElse(resp.status.reason)
    code.newException(message)

  private val errorCodec = Weaver.of[StatementError]

end WvletStatementClient

/**
  * The result of a query submitted with [[WvletStatementClient.execute]]. Read its batches or rows
  * once, in order; batches after the first are fetched ahead. [[close]] frees the server's copy of
  * the result, and stops the query if it still runs
  */
class StatementResult private[connector] (
    client: WvletStatementClient,
    val queryId: String,
    slug: String,
    first: BatchAnswer,
    prefetch: Int
) extends AutoCloseable
    with LogSupport:
  private var nextIndex = 0
  @volatile
  private var ended = false

  @volatile
  private var closed = false

  @volatile
  private var cancelled = false

  private var prefetcher: Prefetcher | Null = null
  private val pending                       = mutable.Queue.empty[(Int, Pending[BatchAnswer])]
  // The first answer's batch, not read yet
  private var held: Option[BatchAnswer]             = first.body.map(_ => first)
  private var last: BatchAnswer                     = first
  private var cols: IndexedSeq[ResultColumn] | Null = null

  if first.body.isDefined then
    nextIndex = 1

  // A complete answer: the server already dropped the result
  if first.batchCount.exists(_ <= nextIndex) then
    ended = true
    closed = true

  /** The total rows, once the last batch was read */
  def rowCount: Option[Long] = last.rowCount

  /** Whether the server stopped the result at its row cap (queries on other engines) */
  def isTruncated: Boolean = last.truncated

  /** The result columns: empty for a statement with no table result. Reads the first batch */
  def columns: IndexedSeq[ResultColumn] =
    if cols == null then
      held = nextAnswer()
      cols = held
        .flatMap(_.body)
        .map(b => ResultArrow.decode(b).columns)
        .getOrElse(IndexedSeq.empty)
    cols.nn

  /** The result's batches, decoded */
  def batches: Iterator[DecodedRows] =
    new Iterator[DecodedRows]:
      private var nextBatch: Option[DecodedRows] = None
      def hasNext: Boolean                       =
        if nextBatch.isEmpty then
          nextBatch = nextAnswer().flatMap(_.body).map(ResultArrow.decode)
          nextBatch.foreach(b =>
            if cols == null then
              cols = b.columns
          )
        nextBatch.isDefined
      def next(): DecodedRows =
        if !hasNext then
          throw java.util.NoSuchElementException("No more result batches")
        val b = nextBatch.get
        nextBatch = None
        b

  /** The result's rows, by column position */
  def rows: Iterator[IndexedSeq[Any]] = batches.flatMap(_.rows)

  /**
    * Read the rows, at most `maxRows` when given, into a [[QueryResult]], and close the result. A
    * statement without a table result gives [[QueryResult.empty]]
    */
  def toQueryResult(maxRows: Option[Int] = None): QueryResult =
    try
      val cs = columns
      if cs.isEmpty then
        QueryResult.empty
      else
        val it       = rows
        val buffered = maxRows.fold(it.toIndexedSeq)(n => it.take(n).toIndexedSeq)
        val more     = maxRows.isDefined && rowCount.fold(it.hasNext)(_ > buffered.size)
        val fields   =
          cs.map(c =>
              NamedType(
                Name.termName(c.name),
                Try(DataType.parse(c.typeName)).getOrElse(DataType.AnyType)
              )
            )
            .toList
        val names = cs.map(_.name)
        TableRows(
          SchemaType(None, Name.NoTypeName, fields),
          // Keyed by name on access, so a large result is held once
          new IndexedSeq[ListMap[String, Any]]:
            def length: Int                         = buffered.length
            def apply(i: Int): ListMap[String, Any] = ListMap.from(names.zip(buffered(i)))
          ,
          rowCount.map(_.min(Int.MaxValue).toInt).getOrElse(buffered.size),
          positionalRows = Some(buffered),
          hasMoreRows = more || isTruncated
        )
    finally
      close()

  /**
    * Stop the query on the server and drop its result. Safe to call from another thread while the
    * reader waits for a batch: the reader's next fetch then fails with QUERY_CANCELLED
    */
  def cancel(): Unit =
    if !closed && !ended && !cancelled then
      cancelled = true
      try
        client.post(P.cancelPath(queryId, slug))
      catch
        // close() still drops the server's copy, which also stops the query
        case NonFatal(e) =>
          debug(s"Cancelling query ${queryId} failed: ${e.getMessage}")

  override def close(): Unit =
    if !closed then
      closed = true
      try
        client.post(P.closePath(queryId, slug))
      catch
        case NonFatal(_) =>
          ()
      stopPrefetch()

  private def stopPrefetch(): Unit =
    pending.clear()
    if prefetcher != null then
      prefetcher.nn.close()

  // The next answer with a batch, or None after the last one
  private def nextAnswer(): Option[BatchAnswer] =
    held match
      case Some(a) =>
        held = None
        Some(a)
      case None if ended || closed =>
        None
      case None =>
        if prefetcher == null then
          prefetcher = client.newPrefetcher()
        // Keep `prefetch` fetches running ahead of the reader, up to the last batch once known
        val end = last.batchCount.getOrElse(Int.MaxValue)
        while pending.size < prefetch && nextIndex + pending.size <= end do
          val i = nextIndex + pending.size
          pending.enqueue(i -> prefetcher.nn.start(() => client.fetch(queryId, slug, i)))
        val (_, p) = pending.dequeue()
        val a      =
          try
            p.get()
          catch
            case e: Throwable =>
              close()
              throw e
        nextIndex += 1
        last = a
        if a.body.isEmpty then
          // Past the last batch: free the server's copy
          ended = true
          close()
          None
        else
          Some(a)

end StatementResult
