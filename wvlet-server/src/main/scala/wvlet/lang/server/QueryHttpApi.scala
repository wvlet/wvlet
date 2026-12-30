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

import wvlet.lang.access.Principal
import wvlet.lang.api.LinePosition
import wvlet.lang.api.StatusCode
import wvlet.lang.api.UrlRedaction
import wvlet.lang.api.WvletLangException
import wvlet.lang.api.v1.job.JobInfo
import wvlet.lang.api.v1.query.QueryInfo
import wvlet.lang.api.v1.query.QueryRequest
import wvlet.lang.api.v1.query.QuerySelection
import wvlet.lang.api.v1.query.QueryStatus
import wvlet.lang.compiler.analyzer.duckdb.QueryResultPrinter
import wvlet.lang.runner.DecodedRows
import wvlet.lang.runner.ResultArrow
import wvlet.lang.server.auth.Authenticator
import wvlet.uni.http.HttpHeader
import wvlet.uni.http.HttpMethod
import wvlet.uni.http.HttpStatus
import wvlet.uni.http.Request
import wvlet.uni.http.Response
import wvlet.uni.http.RxHttpHandler
import wvlet.uni.json.JSON
import wvlet.uni.json.JSON.*
import wvlet.uni.log.LogSupport
import wvlet.uni.rx.Rx
import wvlet.uni.util.ULID

import java.nio.charset.StandardCharsets.UTF_8
import java.security.MessageDigest
import java.time.Duration
import java.time.Instant
import scala.util.control.NonFatal

/**
  * The HTTP query API: plain JSON over POST to submit a query, ask for its status, read its rows
  * page by page, and cancel it. `website/static/openapi.json` describes it. It serves the queries
  * of [[QueryService]] and the batches of [[NativeResult]], as [[StatementHandler]] does.
  *
  * Runs behind the server's authentication, which sets the caller's [[Principal]] on POST requests
  * only, so any other method is refused here before the request is read.
  *
  * @param historyOf
  *   the job of a query that `queryService` doesn't hold any more, if the caller may see it
  */
class QueryHttpApi(queryService: QueryService, historyOf: (String, Request) => Option[JobInfo])
    extends RxHttpHandler
    with LogSupport:
  import QueryHttpApi.*

  // A waiting request blocks this connection's virtual thread, not a shared one
  override def handle(request: Request): Rx[Response] = Rx.single(answer(request))

  private[server] def answer(request: Request): Response =
    if request.method != HttpMethod.POST then
      errorResponse(
        HttpStatus.MethodNotAllowed_405,
        StatusCode.INVALID_ARGUMENT,
        s"${BasePath} requires POST, got ${request.method}"
      ).setHeader("Allow", "POST")
    else
      request.attribute(Authenticator.identity) match
        case None =>
          unauthenticated
        case Some(principal) =>
          try
            route(request, principal)
          catch
            case e: WvletLangException =>
              errorResponse(
                httpStatusOf(e.statusCode),
                e.statusCode,
                UrlRedaction.redact(e.getMessage)
              )
            case NonFatal(e) =>
              val msg = UrlRedaction.redact(Option(e.getMessage).getOrElse(e.toString))
              warn(s"Query API error on ${request.path}: ${msg}", e)
              errorResponse(
                HttpStatus.InternalServerError_500,
                StatusCode.NON_RETRYABLE_INTERNAL_ERROR,
                "The server failed to answer the request"
              )

  private def route(request: Request, principal: Principal): Response =
    request.path.stripPrefix(BasePath).split("/").filter(_.nonEmpty).toList match
      case Nil =>
        submit(Body.of(request, SubmitFields), principal)
      case List(queryId, "status") =>
        status(queryId, Body.of(request, StatusFields), request, principal)
      case List(queryId, "results") =>
        results(queryId, Body.of(request, ResultFields), principal)
      case List(queryId, "cancel") =>
        Body.of(request, Nil)
        cancel(queryId, request, principal)
      case _ =>
        errorResponse(
          HttpStatus.NotFound_404,
          StatusCode.INVALID_ARGUMENT,
          s"Unknown path: ${request.path}"
        )

  private def submit(body: Body, principal: Principal): Response =
    val query = body.string("query").getOrElse(throw invalid("The request needs a query"))
    // Every field is read before the query is admitted: a refused request must not run
    val wait              = body.waitMillis(0L)
    val (queryId, result) = queryService.enqueueDetached(
      QueryRequest(
        query = query,
        querySelection = QuerySelection.All,
        profile = body.string("profile"),
        // Queries on other engines return at most this many rows
        maxRows = Some(queryService.config.resultRowCap),
        sessionId = body.string("sessionId"),
        requestId = body.string("requestId").map(requestIdOf).getOrElse(ULID.newULID),
        queue = body.string("queue"),
        clientTag = body.string("clientTag"),
        source = body.string("source"),
        language = body.string("language").map(languageOf)
      ),
      principal
    )
    val info = awaitFinished(queryId, principal, wait).getOrElse(throw notFound(queryId))
    // The token goes to the submitter only: without it, nobody reads the rows
    jsonResponse(
      statusOf(info, principal) :+
        "nextPageToken" -> JSONString(PageToken(result.slug, 0, 0).toString)
    )

  end submit

  private def status(
      queryId: String,
      body: Body,
      request: Request,
      principal: Principal
  ): Response =
    queryService.touchResult(queryId, principal)
    awaitFinished(queryId, principal, body.waitMillis(0L)) match
      case Some(info) =>
        jsonResponse(statusOf(info, principal))
      case None =>
        // After a restart, or when the query is older than what the service keeps
        jsonResponse(historyJson(jobOf(queryId, request)))

  private def cancel(queryId: String, request: Request, principal: Principal): Response =
    queryService.visibleInfo(queryId, principal) match
      case Some(_) =>
        jsonResponse(statusOf(queryService.cancel(queryId, principal), principal))
      case None =>
        // It ended, so there is nothing to stop
        jsonResponse(historyJson(jobOf(queryId, request)))

  private def statusOf(info: QueryInfo, principal: Principal): Seq[(String, JSONValue)] =
    // What the reader gets, which may be less than what the query returned
    val rows = info
      .result
      .filter(_ => info.status == QueryStatus.FINISHED)
      .map(r =>
        queryService
          .rowsStored(info.queryId, principal)
          .getOrElse((r.totalRows.toLong, r.hasMoreRows))
      )
    val error = info
      .errors
      .headOption
      .map(e =>
        errorJson(e.statusCode.name, e.message, queryService.positionInQuery(info.queryId, e))
      )
    statusFields(
      info.queryId,
      info.status.toString,
      info.createdAt,
      info.startedAt,
      info.completedAt,
      rows.map(_._1)
    ) ++ rows.filter(_._2).map(_ => "truncated" -> JSONBoolean(true)) ++ error.map("error" -> _)

  end statusOf

  private def jobOf(queryId: String, request: Request): JobInfo = historyOf(queryId, request)
    .filter(DurableQueries.isQuery)
    .getOrElse(throw notFound(queryId))

  /** The query once it finished, or as it is after `waitMillis`. None if the caller can't see it */
  private def awaitFinished(
      queryId: String,
      principal: Principal,
      waitMillis: Long
  ): Option[QueryInfo] =
    val deadline = System.nanoTime() + waitMillis * 1000000L
    var info     = queryService.visibleInfo(queryId, principal)
    var pause    = 2L
    while info.exists(!_.status.isFinished) && System.nanoTime() < deadline do
      Thread.sleep(pause.min((deadline - System.nanoTime()) / 1000000L + 1))
      pause = (pause * 2).min(MaxPauseMillis)
      info = queryService.visibleInfo(queryId, principal)
    info

  private def results(queryId: String, body: Body, principal: Principal): Response =
    val token = body
      .string("pageToken")
      .map(PageToken.parse)
      .getOrElse(
        throw invalid("The request needs a pageToken: the nextPageToken of the previous answer")
      )
    val format = body.string("format").getOrElse("json")
    if format != "json" && format != "csv" then
      throw invalid(s"Unknown format: ${format}. Use json or csv")
    val maxRows = body.long("maxRows", 1, MaxPageRows).getOrElse(DefaultPageRows).toInt
    val wait    = body.waitMillis(DefaultResultWaitMillis)
    // An unknown query, another user's, and a wrong token answer alike
    val result = queryService
      .nativeResult(queryId, token.slug, principal)
      .getOrElse(throw notFound(queryId))
    import NativeResult.Answer
    result.await(token.batch, wait, settle = false) match
      case b: Answer.Batch =>
        val (decoded, size) = ResultArrow.decodeSlice(b.bytes, token.row, maxRows)
        if token.row > size then
          throw invalid("Invalid pageToken")
        val until = token.row + decoded.rows.size
        // Whether this page is the last is often known a moment later, which saves a request
        val settled =
          if until < size || b.batchCount.isDefined then
            b
          else
            result.await(token.batch, wait.min(SettleMillis), settle = true) match
              case s: Answer.Batch =>
                s
              case _ =>
                b
        val next =
          if until < size then
            Some(token.copy(row = until))
          else if settled.batchCount.contains(b.index + 1) then
            None
          else
            Some(token.copy(batch = token.batch + 1, row = 0))
        page(
          queryId,
          principal,
          format,
          Some(decoded),
          hasHeader = token.isFirst,
          next,
          settled.totalRows,
          settled.truncated
        )
      case Answer.NotYet =>
        page(queryId, principal, format, None, false, Some(token), None, false)
      case Answer.End(count, rows, truncated) =>
        if token.batch > count then
          throw invalid("Invalid pageToken")
        page(queryId, principal, format, None, false, None, Some(rows), truncated)
      case Answer.Failed(code, message) =>
        // The result fails just before the query, whose error has the position
        val error = awaitFinished(queryId, principal, FailureWaitMillis)
          .flatMap(_.errors.headOption)
          .filter(_.statusCode == code)
        errorResponse(
          httpStatusOf(code),
          code,
          error.fold(message)(_.message),
          error.flatMap(queryService.positionInQuery(queryId, _))
        )
      case Answer.Expired =>
        errorResponse(
          HttpStatus.Gone_410,
          StatusCode.RESULT_EXPIRED,
          s"The rows of query ${queryId} are gone, because nobody read them for ${queryService
              .config
              .resultIdleTimeout
              .toCoarsest}"
        )
    end match

  end results

  private def page(
      queryId: String,
      principal: Principal,
      format: String,
      rows: Option[DecodedRows],
      hasHeader: Boolean,
      next: Option[PageToken],
      rowCount: Option[Long],
      truncated: Boolean
  ): Response =
    val status = queryService
      .visibleInfo(queryId, principal)
      .map(_.status.toString)
      // Evicted between the answer and here
      .getOrElse("FINISHED")
    if format == "csv" then
      var r = Response
        .ok
        .withBytesContent(rows.fold("")(csvOf(_, hasHeader)).getBytes(UTF_8))
        .setHeader("Content-Type", "text/csv; charset=utf-8")
        .setHeader(QueryStatusHeader, status)
      next.foreach(t => r = r.setHeader(NextPageTokenHeader, t.toString))
      rowCount.foreach(n => r = r.setHeader(RowCountHeader, n.toString))
      if truncated then
        r = r.setHeader(TruncatedHeader, "true")
      noStore(r)
    else
      val b = StringBuilder()
      b.append(s"""{"queryId":${quoted(queryId)},"status":${quoted(status)}""")
      rows.foreach { d =>
        b.append(",\"columns\":[")
        d.columns
          .zipWithIndex
          .foreach { (c, i) =>
            if i > 0 then
              b.append(',')
            b.append(s"""{"name":${quoted(c.name)},"type":${quoted(c.typeName)}}""")
          }
        b.append(']')
      }
      b.append(",\"rows\":")
      appendJson(b, rows.fold(Nil)(_.rows))
      rowCount.foreach(n => b.append(s""","rowCount":${n}"""))
      if truncated then
        b.append(",\"truncated\":true")
      next.foreach(t => b.append(s""","nextPageToken":${quoted(t.toString)}"""))
      b.append('}')
      noStore(Response.ok.withJsonContent(b.toString))
    end if

  end page

end QueryHttpApi

object QueryHttpApi:
  val BasePath: String = "/v1/queries"

  val QueryStatusHeader: String   = "X-Wvlet-Query-Status"
  val NextPageTokenHeader: String = "X-Wvlet-Next-Page-Token"
  val RowCountHeader: String      = "X-Wvlet-Row-Count"
  val TruncatedHeader: String     = "X-Wvlet-Truncated"

  /** The longest a request waits on the server, so a connection is never held indefinitely */
  val MaxWaitMillis: Long           = 60000L
  val DefaultResultWaitMillis: Long = 10000L

  /** The rows of a page. A page also ends where a stored batch does, which bounds its bytes */
  val DefaultPageRows: Long = 10000L
  val MaxPageRows: Long     = 100000L

  val MaxRequestIdLength: Int = 128

  private val MaxPauseMillis    = 100L
  private val SettleMillis      = 200L
  private val FailureWaitMillis = 1000L

  private[server] val SubmitFields = Seq(
    "query",
    "language",
    "sessionId",
    "profile",
    "requestId",
    "waitMillis",
    "queue",
    "clientTag",
    "source"
  )

  private[server] val StatusFields = Seq("waitMillis")
  private[server] val ResultFields = Seq("pageToken", "maxRows", "format", "waitMillis")

  /** Whether `path` is of this API, which the web UI's fallback must not answer */
  def handles(path: String): Boolean = path == BasePath || path.startsWith(s"${BasePath}/")

  /**
    * Gives the refusals of the layers around the API, such as a missing token, the API's own shape
    * of an error
    */
  def withErrorShape(handler: RxHttpHandler): RxHttpHandler =
    request =>
      if !handles(request.path) then
        handler.handle(request)
      else
        handler
          .handle(request)
          .map { r =>
            if r.status.code < 400 || r.header(ErrorCodeHeader).isDefined then
              r
            else if r.status == HttpStatus.Unauthorized_401 then
              r.header(HttpHeader.WWWAuthenticate)
                .fold(unauthenticated)(unauthenticated.setHeader(HttpHeader.WWWAuthenticate, _))
            else
              val code =
                if r.status == HttpStatus.Forbidden_403 then
                  StatusCode.PERMISSION_DENIED
                else
                  StatusCode.INVALID_ARGUMENT
              errorResponse(r.status, code, messageOf(r).getOrElse(r.status.reason))
          }

  private def messageOf(r: Response): Option[String] =
    try
      r.contentAsString
        .map(JSON.parse(_))
        .collect { case o: JSONObject =>
          o.get("message")
        }
        .flatten
        .collect { case s: JSONString =>
          s.v
        }
    catch
      case NonFatal(_) =>
        None

  private val ErrorCodeHeader = "X-Wvlet-Error-Code"

  private def unauthenticated: Response = errorResponse(
    HttpStatus.Unauthorized_401,
    StatusCode.UNAUTHENTICATED,
    "Missing or invalid bearer token"
  )

  private def invalid(message: String): WvletLangException = StatusCode
    .INVALID_ARGUMENT
    .newException(message)

  private def notFound(queryId: String): WvletLangException = StatusCode
    .QUERY_NOT_FOUND
    .newException(s"Query not found: ${queryId}")

  private def httpStatusOf(code: StatusCode): HttpStatus =
    if code == StatusCode.QUERY_NOT_FOUND then
      HttpStatus.NotFound_404
    else
      StatementHandler.httpStatusOf(code)

  // Rows and errors hold users' data, which no proxy or browser should keep
  private def noStore(r: Response): Response = r.setHeader("Cache-Control", "no-store")

  private def jsonResponse(fields: Seq[(String, JSONValue)]): Response = noStore(
    Response.ok.withJsonContent(JSONObject(fields).toJSON)
  )

  private def errorResponse(
      status: HttpStatus,
      code: StatusCode,
      message: String,
      position: Option[LinePosition] = None
  ): Response = noStore(
    Response(status)
      .withJsonContent(JSONObject(Seq("error" -> errorJson(code.name, message, position))).toJSON)
      .setHeader(ErrorCodeHeader, code.name)
  )

  private def errorJson(code: String, message: String, position: Option[LinePosition]): JSONObject =
    JSONObject(
      Seq("code" -> JSONString(code), "message" -> JSONString(message)) ++
        position
          .toSeq
          .flatMap(p =>
            Seq("line" -> JSONLong(p.line.toLong), "column" -> JSONLong(p.column.toLong))
          )
    )

  // The history has the error's position only in its message
  private def historyJson(job: JobInfo): Seq[(String, JSONValue)] =
    val state = job.state.toString
    statusFields(
      job.jobId,
      if state == "LOST" then
        "FAILED"
      else
        state
      ,
      job.createdAt,
      job.startedAt,
      job.finishedAt,
      job.resultRows
    ) ++ job.statusCode.map(c => "error" -> errorJson(c, job.error.getOrElse(c), None))

  private def statusFields(
      queryId: String,
      status: String,
      createdAt: Instant,
      startedAt: Option[Instant],
      completedAt: Option[Instant],
      rowCount: Option[Long]
  ): Seq[(String, JSONValue)] =
    def time(name: String, t: Option[Instant]) = t.map(i => name -> JSONString(i.toString))
    Seq("queryId" -> JSONString(queryId), "status" -> JSONString(status)) ++
      time("createdAt", Some(createdAt)) ++ time("startedAt", startedAt) ++
      time("completedAt", completedAt) ++
      startedAt
        .zip(completedAt)
        .map((s, c) => "runMillis" -> JSONLong(Duration.between(s, c).toMillis)) ++
      rowCount.map(n => "rowCount" -> JSONLong(n))

  /** Any text as the id of a request, so that clients can send ids of their own, such as UUIDs */
  private[server] def requestIdOf(id: String): ULID =
    if id.isEmpty || id.length > MaxRequestIdLength then
      throw invalid(s"requestId must have 1 to ${MaxRequestIdLength} characters")
    if ULID.isValid(id) then
      ULID.fromString(id)
    else
      ULID.fromBytes(MessageDigest.getInstance("SHA-256").digest(id.getBytes(UTF_8)).take(16))

  private def languageOf(s: String): String =
    if Set("wvlet", "sql", "auto").contains(s) then
      s
    else
      throw invalid(s"Unknown language: ${s}. Use wvlet, sql, or auto")

  /** A place in a result. It holds the slug, so only who submitted the query can have one */
  private[server] case class PageToken(slug: String, batch: Int, row: Int):
    def isFirst: Boolean          = batch == 0 && row == 0
    override def toString: String = s"${slug}.${batch}.${row}"

  private[server] object PageToken:
    private val Pattern = """([A-Za-z0-9_-]{1,64})\.(\d{1,9})\.(\d{1,9})""".r

    def parse(s: String): PageToken =
      s match
        case Pattern(slug, batch, row) =>
          PageToken(slug, batch.toInt, row.toInt)
        case _ =>
          throw invalid("Invalid pageToken")

  /**
    * The fields of a request. An unknown one fails: a misspelled `requestId` could run a query
    * twice
    */
  private class Body(fields: Map[String, JSONValue]):
    def string(name: String): Option[String] = fields
      .get(name)
      .map {
        case s: JSONString =>
          s.v
        case _ =>
          throw invalid(s"${name} must be a string")
      }

    def long(name: String, min: Long, max: Long): Option[Long] = fields
      .get(name)
      .map {
        case n: JSONLong if n.v >= min && n.v <= max =>
          n.v
        case _ =>
          throw invalid(s"${name} must be an integer from ${min} to ${max}")
      }

    def waitMillis(default: Long): Long = long("waitMillis", 0, MaxWaitMillis).getOrElse(default)

  private object Body:
    def of(request: Request, names: Seq[String]): Body =
      val text = request.content.asString.getOrElse("")
      if text.isBlank then
        Body(Map.empty)
      else
        val json =
          try
            JSON.parse(text)
          catch
            case NonFatal(e) =>
              throw invalid(s"The request isn't valid JSON: ${e.getMessage}")
            case _: StackOverflowError =>
              throw invalid("The request is nested too deeply")
        json match
          case o: JSONObject =>
            o.v
              .map(_._1)
              .find(!names.contains(_))
              .foreach { n =>
                val known =
                  if names.isEmpty then
                    "This request takes no fields"
                  else
                    s"Use ${names.mkString(", ")}"
                throw invalid(s"Unknown field: ${n}. ${known}")
              }
            Body(o.v.filterNot(_._2.isInstanceOf[JSONNull]).toMap)
          case _ =>
            throw invalid("The request must be a JSON object")

  end Body

  private def quoted(s: String): String = JSONString(s).toJSON

  /** The JSON of a result value, without losing digits. JSON has no NaN and infinity: strings */
  private[server] def appendJson(b: StringBuilder, v: Any): Unit =
    v match
      case null | None =>
        b.append("null")
      case Some(x) =>
        appendJson(b, x)
      case x: Boolean =>
        b.append(x)
      case d: Double if d.isNaN || d.isInfinite =>
        b.append(quoted(d.toString))
      case f: Float if f.isNaN || f.isInfinite =>
        b.append(quoted(f.toString))
      case n: (Byte | Short | Int | Long | Float | Double | BigInt | java.math.BigInteger) =>
        b.append(n.toString)
      case m: Map[?, ?] =>
        b.append('{')
        var isFirst = true
        m.foreach { (k, x) =>
          if !isFirst then
            b.append(',')
          isFirst = false
          b.append(quoted(String.valueOf(k))).append(':')
          appendJson(b, x)
        }
        b.append('}')
      case s: Iterable[?] =>
        b.append('[')
        var isFirst = true
        s.foreach { x =>
          if !isFirst then
            b.append(',')
          isFirst = false
          appendJson(b, x)
        }
        b.append(']')
      case other =>
        b.append(quoted(other.toString))

  // NULL is an empty field, and an empty string is ""
  private def csvOf(d: DecodedRows, hasHeader: Boolean): String =
    val b                              = StringBuilder()
    def line(cells: Seq[String]): Unit = b.append(cells.mkString(",")).append('\n')
    if hasHeader then
      line(d.columns.map(c => QueryResultPrinter.csvEscape(c.name)))
    d.rows
      .foreach { row =>
        line(
          row.map {
            case null =>
              ""
            case "" =>
              "\"\""
            case nested: Iterable[?] =>
              val json = StringBuilder()
              appendJson(json, nested)
              QueryResultPrinter.csvEscape(json.toString)
            case v =>
              QueryResultPrinter.csvEscape(v.toString)
          }
        )
      }
    b.toString

end QueryHttpApi
