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

import scala.util.control.NonFatal

/**
  * A part of the server's public HTTP API, which `website/static/openapi.json` describes: JSON over
  * POST, with one shape of errors.
  *
  * Runs behind the server's authentication, which sets the caller's [[Principal]] on POST requests
  * only, so any other method is refused here before the request is read
  */
trait JsonHttpApi extends RxHttpHandler with LogSupport:
  import JsonHttpApi.*

  protected def route(request: Request, principal: Principal): Response

  // A waiting request blocks this connection's virtual thread, not a shared one
  override def handle(request: Request): Rx[Response] = Rx.single(answer(request))

  private[server] def answer(request: Request): Response =
    if request.method != HttpMethod.POST then
      errorResponse(
        HttpStatus.MethodNotAllowed_405,
        StatusCode.INVALID_ARGUMENT,
        s"${request.path} requires POST, got ${request.method}"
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
              warn(s"HTTP API error on ${request.path}: ${msg}", e)
              errorResponse(
                HttpStatus.InternalServerError_500,
                StatusCode.NON_RETRYABLE_INTERNAL_ERROR,
                "The server failed to answer the request"
              )

end JsonHttpApi

object JsonHttpApi:
  /** Whether `path` is of the public API, which the web UI's fallback must not answer */
  def handles(path: String): Boolean =
    QueryHttpApi.handles(path) || TokenHttpApi.handles(path) || UsageHttpApi.handles(path)

  /**
    * Gives the refusals of the layers around the API, such as a missing token, the API's own shape
    * of an error
    */
  def withErrorShape(handler: RxHttpHandler): RxHttpHandler =
    request =>
      if !JsonHttpApi.handles(request.path) then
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

  def messageOf(r: Response): Option[String] =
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

  val ErrorCodeHeader = "X-Wvlet-Error-Code"

  def unauthenticated: Response = errorResponse(
    HttpStatus.Unauthorized_401,
    StatusCode.UNAUTHENTICATED,
    "Missing or invalid bearer token"
  )

  def invalid(message: String): WvletLangException = StatusCode
    .INVALID_ARGUMENT
    .newException(message)

  def httpStatusOf(code: StatusCode): HttpStatus =
    if code == StatusCode.QUERY_NOT_FOUND || code == StatusCode.TOKEN_NOT_FOUND then
      HttpStatus.NotFound_404
    else
      StatementHandler.httpStatusOf(code)

  // Rows and errors hold users' data, which no proxy or browser should keep
  def noStore(r: Response): Response = r.setHeader("Cache-Control", "no-store")

  def jsonResponse(fields: Seq[(String, JSONValue)]): Response = noStore(
    Response.ok.withJsonContent(JSONObject(fields).toJSON)
  )

  def errorResponse(
      status: HttpStatus,
      code: StatusCode,
      message: String,
      position: Option[LinePosition] = None
  ): Response = noStore(
    Response(status)
      .withJsonContent(JSONObject(Seq("error" -> errorJson(code.name, message, position))).toJSON)
      .setHeader(ErrorCodeHeader, code.name)
  )

  def errorJson(code: String, message: String, position: Option[LinePosition]): JSONObject =
    JSONObject(
      Seq("code" -> JSONString(code), "message" -> JSONString(message)) ++
        position
          .toSeq
          .flatMap(p =>
            Seq("line" -> JSONLong(p.line.toLong), "column" -> JSONLong(p.column.toLong))
          )
    )

  /**
    * The fields of a request. An unknown one fails: a misspelled `requestId` could run a query
    * twice
    */
  class Body(fields: Map[String, JSONValue]):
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

    def array(name: String): Option[JSONArray] = fields
      .get(name)
      .map {
        case a: JSONArray =>
          a
        case _ =>
          throw invalid(s"${name} must be an array")
      }

    def bool(name: String): Boolean =
      fields.get(name) match
        case None =>
          false
        case Some(b: JSONBoolean) =>
          b.v
        case _ =>
          throw invalid(s"${name} must be true or false")

  end Body

  object Body:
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

end JsonHttpApi
