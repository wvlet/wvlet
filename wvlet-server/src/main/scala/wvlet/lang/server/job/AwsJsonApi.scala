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
import wvlet.uni.cloud.AwsCredentialsProvider
import wvlet.uni.cloud.SigV4
import wvlet.uni.cloud.SigV4Request
import wvlet.uni.http.Http
import wvlet.uni.http.HttpContent
import wvlet.uni.http.HttpException
import wvlet.uni.http.HttpMaxRetryException
import wvlet.uni.http.Request
import wvlet.uni.http.Response
import wvlet.uni.json.JSON
import wvlet.uni.json.JSON.*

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
  * Signed calls of an AWS service with the JSON 1.1 protocol. It sends a call once: only the caller
  * knows whether it may be repeated
  */
class AwsJsonApi(
    service: String,
    targetPrefix: String,
    region: String,
    endpoint: String,
    credentials: AwsCredentialsProvider
) extends AutoCloseable:
  import AwsJsonApi.*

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

  def call(action: String, body: JSONObject): JSONObject =
    val c =
      try
        credentials.credentials
      catch
        case NonFatal(e) =>
          throw AwsApiException("NoCredentials", e.getMessage, canRetry = true)
    val content = body.toJSON
    val headers = Seq("content-type" -> ContentType, "x-amz-target" -> s"${targetPrefix}.${action}")
    val signed  = SigV4.signHeaders(
      SigV4Request("POST", authority, "/", Nil, headers, ApiKeyAuthenticator.sha256Hex(content)),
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
    val request = (headers ++ signed).foldLeft(
      Request
        .post(s"${scheme}://${authority}/")
        .withContent(HttpContent.bytes(content.getBytes(UTF_8)))
    ) { case (r, (k, v)) =>
      r.setHeader(k, v)
    }
    val response = send(request)
    val text     = response.contentAsString.getOrElse("")
    val json     =
      try
        JSON.parse(text) match
          case o: JSONObject =>
            Some(o)
          case _ =>
            None
      catch
        case NonFatal(_) =>
          None
    val status = response.statusCode
    if status == 200 then
      json.getOrElse(throw AwsApiException("NoAnswer", "The answer is no JSON", canRetry = true))
    else
      val code = json
        .flatMap(_.string("__type"))
        .map(t => t.substring(t.lastIndexOf('#') + 1))
        .getOrElse(s"HTTP ${status}")
      val message = json.flatMap(j => j.string("message").orElse(j.string("Message"))).getOrElse("")
      throw AwsApiException(code, message, status >= 500 || status == 429 || Throttled(code))

  end call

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

end AwsJsonApi

object AwsJsonApi:
  private val ContentType = "application/x-amz-json-1.1"

  private val Throttled = Set(
    "ThrottlingException",
    "Throttling",
    "TooManyRequestsException",
    "RequestLimitExceeded",
    "ServerException"
  )

  extension (o: JSONObject)
    def field(name: String): Option[JSONValue] = o.v.find(_._1 == name).map(_._2)

    def string(name: String): Option[String] = field(name).collect { case JSONString(s) =>
      s
    }

    def objects(name: String): Seq[JSONObject] = field(name)
      .collect { case JSONArray(vs) =>
        vs.collect { case o: JSONObject =>
          o
        }
      }
      .getOrElse(Nil)

    def strings(name: String): Seq[String] = field(name)
      .collect { case JSONArray(vs) =>
        vs.collect { case JSONString(s) =>
          s
        }
      }
      .getOrElse(Nil)

  end extension

  /** An object without the fields that are None */
  def obj(fields: (String, JSONValue | Option[JSONValue])*): JSONObject = JSONObject(
    fields.flatMap {
      case (k, Some(v: JSONValue)) =>
        Some(k -> v)
      case (k, v: JSONValue) =>
        Some(k -> v)
      case _ =>
        None
    }
  )

  def arr(values: Seq[String]): JSONArray = JSONArray(values.map(JSONString(_)).toIndexedSeq)

end AwsJsonApi
