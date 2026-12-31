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
import wvlet.lang.api.StatusCode
import wvlet.lang.api.UrlRedaction
import wvlet.lang.api.WvletLangException
import wvlet.lang.api.v1.query.QueryRequest
import wvlet.lang.api.v1.query.QuerySelection
import wvlet.lang.api.v1.query.StatementError
import wvlet.lang.api.v1.query.StatementProtocol as P
import wvlet.lang.api.v1.query.StatementRequest
import wvlet.lang.server.auth.Authenticator
import wvlet.uni.http.HttpMethod
import wvlet.uni.http.HttpStatus
import wvlet.uni.http.Request
import wvlet.uni.http.Response
import wvlet.uni.http.RxHttpHandler
import wvlet.uni.rx.Rx
import wvlet.uni.util.ULID
import wvlet.uni.weaver.Weaver

import scala.util.control.NonFatal

/**
  * The native query protocol ([[P]]) over HTTP: submit, batch fetches, cancel, and close, all POST.
  * Runs behind the server's authentication, which sets the caller's [[Principal]] on POST requests
  * only, so any other method is refused here before the request is read.
  */
class StatementHandler(queryService: QueryService) extends RxHttpHandler:
  import StatementHandler.*

  private val requestCodec = Weaver.of[StatementRequest]
  private val errorCodec   = Weaver.of[StatementError]

  override def handle(request: Request): Rx[Response] =
    // A long-polling fetch blocks this connection's virtual thread, not a shared one
    Rx.single(answer(request))

  private[server] def answer(request: Request): Response =
    if request.method != HttpMethod.POST then
      errorResponse(
        HttpStatus.MethodNotAllowed_405,
        StatusCode.INVALID_ARGUMENT,
        s"${P.BasePath} requires POST, got ${request.method}"
      )
    else
      request.attribute(Authenticator.identity) match
        case None =>
          errorResponse(
            HttpStatus.Unauthorized_401,
            StatusCode.UNAUTHENTICATED,
            "Missing or invalid bearer token"
          )
        case Some(principal) =>
          try
            route(request, principal)
          catch
            case e: WvletLangException =>
              ErrorLog.ofServer(s"Native protocol error on ${shownPath(request)}", e)
              errorOf(e)
            case NonFatal(e) =>
              ErrorLog.ofServer(s"Native protocol error on ${shownPath(request)}", e)
              errorResponse(
                HttpStatus.InternalServerError_500,
                StatusCode.NON_RETRYABLE_INTERNAL_ERROR,
                ErrorLog.messageOf(e)
              )

  /** The path without the slug, which lets others read the result */
  private def shownPath(request: Request): String =
    request.path.stripPrefix(P.BasePath).split("/").filter(_.nonEmpty).toList match
      case id :: _ :: rest =>
        (P.BasePath :: id :: "..." :: rest).mkString("/")
      case _ =>
        request.path

  private def route(request: Request, principal: Principal): Response =
    request.path.stripPrefix(P.BasePath).split("/").filter(_.nonEmpty).toList match
      case Nil =>
        submit(request, principal)
      case List(queryId, slug, "batch", index) =>
        val i = index
          .toIntOption
          .filter(_ >= 0)
          .getOrElse(
            throw StatusCode.INVALID_ARGUMENT.newException(s"Invalid batch index: ${index}")
          )
        val waitMillis = request
          .getQueryParam(P.WaitParam)
          .flatMap(_.toLongOption)
          .getOrElse(DefaultFetchWaitMillis)
          .max(0L)
          .min(MaxWaitMillis)
        withResult(queryId, slug, principal)(r => batchResponse(r.await(i, waitMillis), queryId))
      case List(queryId, slug, "cancel") =>
        withResult(queryId, slug, principal) { _ =>
          queryService.cancel(queryId, principal)
          statusOnly(HttpStatus.NoContent_204, queryId)
        }
      case List(queryId, slug, "close") =>
        withResult(queryId, slug, principal) { r =>
          queryService.closeNative(r, queryId, principal)
          statusOnly(HttpStatus.NoContent_204, queryId)
        }
      case _ =>
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(s"Unknown native protocol path: ${request.path}")

  // An unknown query, another user's, and a wrong slug answer alike. Not 404: the server answers
  // unknown paths with the web UI
  private def withResult(queryId: String, slug: String, principal: Principal)(
      f: NativeResult => Response
  ): Response =
    queryService.nativeResult(queryId, slug, principal) match
      case Some(r) =>
        f(r)
      case None =>
        errorResponse(
          HttpStatus.Gone_410,
          StatusCode.INVALID_ARGUMENT,
          s"Query not found: ${queryId}"
        )

  private def submit(request: Request, principal: Principal): Response =
    val body = request.content.asString.getOrElse("")
    val req  =
      try
        requestCodec.fromJson(body)
      catch
        case NonFatal(e) =>
          throw StatusCode
            .INVALID_ARGUMENT
            .newException(s"Invalid statement request: ${e.getMessage}", e)
    val requestId = req
      .requestId
      .map(id =>
        try
          ULID.fromString(id)
        catch
          case NonFatal(_) =>
            throw StatusCode.INVALID_ARGUMENT.newException(s"Invalid request id: ${id}")
      )
      .getOrElse(ULID.newULID)
    val (queryId, result) = queryService.enqueueNative(
      QueryRequest(
        query = req.query,
        querySelection = QuerySelection.All,
        profile = req.profile,
        // Queries on other engines return at most this many rows
        maxRows = Some(queryService.config.resultRowCap),
        sessionId = req.sessionId,
        requestId = requestId,
        queue = req.queue,
        clientTag = req.clientTag,
        source = req.source,
        language = req.language
      ),
      principal
    )
    val waitMillis = req.waitMillis.getOrElse(DefaultSubmitWaitMillis).max(0L).min(MaxWaitMillis)
    val answer     = result.await(0, waitMillis, settle = true)
    answer match
      case b: NativeResult.Answer.Batch if b.batchCount.contains(1) =>
        // The whole result goes out now; nothing is left to fetch or close
        result.drop()
      // Without rows, so it can stay for a client that lost this answer and submits again
      case a: NativeResult.Answer.End =>
        result.drop(a)
      case a: NativeResult.Answer.Failed =>
        result.drop(a)
      case _ =>
        ()
    // The slug goes to the submitter only: every later path needs it
    batchResponse(answer, queryId).setHeader(P.SlugHeader, result.slug)

  end submit

  private def batchResponse(answer: NativeResult.Answer, id: String): Response =
    import NativeResult.Answer
    answer match
      case b: Answer.Batch =>
        var r = Response
          .ok
          .withBytesContent(b.bytes)
          .setHeader("Content-Type", P.ArrowStreamMediaType)
          .setHeader(P.QueryIdHeader, id)
          .setHeader(P.StatusHeader, statusName(id))
          .setHeader(P.BatchHeader, b.index.toString)
          .setHeader(P.BatchRowsHeader, b.rows.toString)
          .setHeader(P.Crc32cHeader, b.crc.toString)
        b.batchCount.foreach(c => r = r.setHeader(P.BatchCountHeader, c.toString))
        b.totalRows.foreach(n => r = r.setHeader(P.RowCountHeader, n.toString))
        if b.truncated then
          r = r.setHeader(P.TruncatedHeader, "true")
        r
      case Answer.NotYet =>
        statusOnly(HttpStatus.Accepted_202, id)
      case Answer.End(count, rows, truncated) =>
        val r = statusOnly(HttpStatus.NoContent_204, id)
          .setHeader(P.BatchCountHeader, count.toString)
          .setHeader(P.RowCountHeader, rows.toString)
        if truncated then
          r.setHeader(P.TruncatedHeader, "true")
        else
          r
      case Answer.Failed(code, message) =>
        errorResponse(httpStatusOf(code), code, message).setHeader(P.QueryIdHeader, id)
      case Answer.Expired =>
        errorResponse(
          HttpStatus.Gone_410,
          StatusCode.INVALID_ARGUMENT,
          s"The result of query ${id} expired or was closed"
        ).setHeader(P.QueryIdHeader, id)
    end match

  end batchResponse

  private def statusName(queryId: String): String =
    try
      queryService.statusOf(queryId).toString
    catch
      // Evicted between the answer and here
      case _: WvletLangException =>
        "FINISHED"

  private def statusOnly(status: HttpStatus, queryId: String): Response = Response(status)
    .setHeader(P.QueryIdHeader, queryId)
    .setHeader(P.StatusHeader, statusName(queryId))

  private def errorOf(e: WvletLangException): Response = errorResponse(
    httpStatusOf(e.statusCode),
    e.statusCode,
    UrlRedaction.redact(e.getMessage)
  )

  private def errorResponse(status: HttpStatus, code: StatusCode, message: String): Response =
    Response(status)
      .withJsonContent(errorCodec.toJson(StatementError(code.name, message)))
      .setHeader(P.ErrorCodeHeader, code.name)

end StatementHandler

object StatementHandler:
  val DefaultSubmitWaitMillis: Long = 1000L
  val DefaultFetchWaitMillis: Long  = 10000L

  /** The longest a request waits on the server, so a connection is never held indefinitely */
  val MaxWaitMillis: Long = 60000L

  /** Whether `path` is the native protocol's, which the web UI's fallback must not answer */
  def handles(path: String): Boolean = path == P.BasePath || path.startsWith(s"${P.BasePath}/")

  private[server] def httpStatusOf(code: StatusCode): HttpStatus =
    code match
      case StatusCode.UNAUTHENTICATED =>
        HttpStatus.Unauthorized_401
      case StatusCode.PERMISSION_DENIED =>
        HttpStatus.Forbidden_403
      case StatusCode.RESOURCE_EXHAUSTED =>
        HttpStatus.TooManyRequests_429
      case _ if code.isInternalError =>
        HttpStatus.InternalServerError_500
      case _ =>
        HttpStatus.BadRequest_400

end StatementHandler
