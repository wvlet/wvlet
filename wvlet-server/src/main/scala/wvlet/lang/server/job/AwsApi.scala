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
package wvlet.lang.server.job

import wvlet.lang.server.auth.ApiKeyAuthenticator
import wvlet.lang.server.job.AwsJsonApi.*
import wvlet.uni.cloud.AwsCredentialsProvider
import wvlet.uni.cloud.SigV4
import wvlet.uni.cloud.SigV4Request
import wvlet.uni.http.Http
import wvlet.uni.http.HttpContent
import wvlet.uni.http.HttpException
import wvlet.uni.http.HttpMaxRetryException
import wvlet.uni.http.Request
import wvlet.uni.http.Response
import wvlet.uni.log.LogSupport

import java.nio.charset.StandardCharsets.UTF_8
import scala.util.control.NonFatal

/**
  * An error of an AWS service, or of the way there.
  *
  * @param code
  *   the service's name of the error; `NoAnswer` if there was none
  * @param canRetry
  *   whether the same call may succeed later. Without an answer, the service may have done it
  */
class AwsApiException(val code: String, message: String, val canRetry: Boolean)
    extends RuntimeException(s"${code}: ${message}")

/**
  * Signed calls of an AWS service. It sends a call once: only the caller knows whether it may be
  * repeated
  */
class AwsApi(service: String, region: String, endpoint: String, credentials: AwsCredentialsProvider)
    extends AutoCloseable:

  private val (scheme, authority) =
    endpoint.stripSuffix("/") match
      case s"${s}://${a}" =>
        (s, a)
      case _ =>
        throw IllegalArgumentException(s"Not a URL: ${endpoint}")

  private val client =
    Http
      .client
      .withConnectTimeoutMillis(5000)
      .withReadTimeoutMillis(20000)
      .noFollowRedirects
      .noRetry
      .newSyncClient

  override def close(): Unit = client.close()

  /**
    * Returns the content of the answer
    *
    * @param path
    *   of characters that need no encoding
    */
  def post(
      path: String,
      headers: Seq[(String, String)],
      content: String,
      query: Seq[(String, String)] = Nil
  ): String =
    val c =
      try
        credentials.credentials
      catch
        case NonFatal(e) =>
          throw AwsApiException("NoCredentials", e.getMessage, canRetry = true)
    val signed = SigV4.signHeaders(
      SigV4Request("POST", authority, path, query, headers, ApiKeyAuthenticator.sha256Hex(content)),
      c.getOrElse(
        throw AwsApiException(
          "NoCredentials",
          "The server has no AWS credentials",
          canRetry = false
        )
      ),
      region,
      service = service,
      includeContentSha256 = false
    )
    val search =
      if query.isEmpty then
        ""
      else
        s"?${SigV4.canonicalQuery(query)}"
    val request = (headers ++ signed).foldLeft(
      Request
        .post(s"${scheme}://${authority}${path}${search}")
        .withContent(HttpContent.bytes(content.getBytes(UTF_8)))
    ) { case (r, (k, v)) =>
      r.setHeader(k, v)
    }
    val response = send(request)
    val text     = response.contentAsString.getOrElse("")
    val status   = response.statusCode
    if status / 100 != 2 then
      throw errorOf(response, status, text)
    text

  end post

  private def errorOf(response: Response, status: Int, text: String): AwsApiException =
    val json = parseObject(text)
    val code = json
      .flatMap(_.string("__type"))
      .orElse(response.header("x-amzn-errortype"))
      // Such as "com.amazonaws.ecs#ClientException", or "ServiceException:http://..."
      .map(t => t.substring(t.lastIndexOf('#') + 1).takeWhile(_ != ':'))
      .getOrElse(s"HTTP ${status}")
    val message = json.flatMap(j => j.string("message").orElse(j.string("Message"))).getOrElse("")
    AwsApiException(
      code,
      message,
      status >= 500 || status == 429 || AwsApi.Throttled.contains(code)
    )

  private def send(request: Request): Response =
    def answered(e: Throwable): Option[Response] =
      e match
        case e: HttpException =>
          e.response
        case e: HttpMaxRetryException =>
          Option(e.getCause).flatMap(answered)
        case _ =>
          None
    try
      client.send(request)
    catch
      case NonFatal(e) =>
        answered(e).getOrElse(
          throw AwsApiException("NoAnswer", s"${authority}: ${e.getMessage}", canRetry = true)
        )

end AwsApi

object AwsApi extends LogSupport:
  private val MaxAttempts = 5

  private val Throttled = Set(
    "ThrottlingException",
    "Throttling",
    "TooManyRequestsException",
    "RequestLimitExceeded",
    "ServerException"
  )

  /** Makes the same call again after a pause, if it may succeed then */
  def repeating[A](pauseMillis: Long)(call: => A): A =
    var result  = Option.empty[A]
    var attempt = 1
    while result.isEmpty do
      try
        result = Some(call)
      catch
        case e: AwsApiException if e.canRetry && attempt < MaxAttempts =>
          debug(s"Calling AWS again: ${e.code}")
          Thread.sleep((pauseMillis << (attempt - 1)) + (Math.random() * pauseMillis).toLong)
          attempt += 1
    result.get

end AwsApi
