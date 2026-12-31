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
package wvlet.lang.runner

import wvlet.lang.api.StatusCode
import wvlet.lang.api.UrlRedaction
import wvlet.uni.http.ContentType
import wvlet.uni.http.Http
import wvlet.uni.http.HttpException
import wvlet.uni.http.Request
import wvlet.uni.log.LogSupport

import scala.util.control.NonFatal

/**
  * A built-in sink posting the stage output to an HTTP endpoint:
  * `activate('webhook', url: 'https://...')`.
  *
  * Rows are serialized as a JSON array of objects (`format: 'json'`, the default) or as
  * newline-delimited JSON (`format: 'ndjson'`) and sent in a single POST request with up to
  * `max_rows:` rows (1000 by default; a larger result is truncated with a warning). A non-2xx
  * response or a connection failure fails the stage attempt and follows its regular retry policy.
  * On a server, the URL must be one of the [[WebhookTargets]]
  */
abstract class WebhookSink extends ActivationSink with LogSupport:

  override def name: String = "webhook"

  /**
    * Send the body in a POST request, and return the status of the response. It must not follow a
    * redirect, which could lead anywhere
    */
  protected def post(url: String, contentType: String, body: String): Int

  protected def unreachable(url: String, e: Throwable): Throwable = StatusCode
    .ACTIVATION_FAILED
    .newException(
      s"Can't reach ${UrlRedaction.redactUrl(url)}: ${Option(e.getMessage)
          .flatMap(_.linesIterator.nextOption())
          .getOrElse(e.toString)}",
      e
    )

  override def activate(request: ActivationRequest): Unit =
    val requested = request
      .params
      .getOrElse(
        "url",
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(
            s"activate('webhook') of stage ${request.stageName} requires a url: parameter"
          )
      )
    val url = WebhookTargets.process.check(requested)
    // A query string often holds a secret
    val shownUrl = UrlRedaction.redactUrl(url)
    val format   = request.params.getOrElse("format", "json")
    if format != "json" && format != "ndjson" then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          s"activate('webhook') of stage ${request
              .stageName}: unsupported format '${format}'. Use json or ndjson"
        )
    val maxRows =
      request
        .params
        .get("max_rows")
        .fold(1000) { n =>
          // One more is read
          n.toIntOption
            .filter(i => i >= 0 && i < Int.MaxValue)
            .getOrElse(
              throw StatusCode
                .INVALID_ARGUMENT
                .newException(
                  s"activate('webhook') of stage ${request
                      .stageName}: max_rows must be a number of rows, not '${n}'"
                )
            )
        }

    val (rows, truncated) = readRows(request, maxRows)
    if truncated then
      warn(
        s"activate('webhook') of stage ${request
            .stageName}: sending only the first ${maxRows} rows of ${request.table}"
      )
    val (contentType, body) =
      format match
        case "ndjson" =>
          ("application/x-ndjson", rows.mkString("", "\n", "\n"))
        case _ =>
          ("application/json", rows.mkString("[", ",", "]"))

    info(
      s"Posting ${rows.size} row(s) of stage ${request.stageName} output ${request
          .table} to ${shownUrl}"
    )
    val status = post(url, contentType, body)
    if status < 200 || status >= 300 then
      throw StatusCode
        .ACTIVATION_FAILED
        .newException(
          s"activate('webhook') of stage ${request
              .stageName}: ${shownUrl} responded with status ${status}"
        )

  end activate

  /** Read up to maxRows rows of the stage table as JSON objects, reporting truncation */
  private def readRows(request: ActivationRequest, maxRows: Int): (List[String], Boolean) =
    // Read one extra row to detect truncation
    val rows = request.jsonRows(maxRows + 1)
    if rows.size > maxRows then
      (rows.take(maxRows), true)
    else
      (rows, false)

end WebhookSink

/** The [[WebhookSink]] of the npm and Native CLIs */
private[runner] class UniWebhookSink extends WebhookSink:
  override protected def post(url: String, contentType: String, body: String): Int =
    // A followed redirect would arrive as a GET without the rows
    val client = Http.client.noRetry.noFollowRedirects.withReadTimeoutMillis(30000).newSyncClient
    try
      client
        .send(Request.post(url).withTextContent(body).withContentType(ContentType(contentType)))
        .status
        .code
    catch
      case NonFatal(e) =>
        // The client reports an error answer as an exception, which its retry wraps
        Iterator
          .iterate[Throwable](e)(_.getCause)
          .takeWhile(_ != null)
          .take(8)
          .collectFirst {
            case h: HttpException if h.statusCode.isDefined =>
              h.statusCode.get
          }
          .getOrElse(throw unreachable(url, e))
    finally
      client.close()

  end post

end UniWebhookSink
