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
import wvlet.uni.log.LogSupport

import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.time.Duration

/**
  * A built-in sink posting the stage output to an HTTP endpoint:
  * `activate('webhook', url: 'https://...')`.
  *
  * Rows are serialized as a JSON array of objects (`format: 'json'`, the default) or as
  * newline-delimited JSON (`format: 'ndjson'`) and sent in a single POST request with up to
  * `max_rows:` rows (1000 by default; a larger result is truncated with a warning). A non-2xx
  * response or a connection failure fails the stage attempt and follows its regular retry policy
  */
class WebhookActivationSink(httpClient: => HttpClient = WebhookActivationSink.defaultHttpClient)
    extends ActivationSink
    with LogSupport:

  override def name: String = "webhook"

  override def activate(request: ActivationRequest): Unit =
    val url = request
      .params
      .getOrElse(
        "url",
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(
            s"activate('webhook') of stage ${request.stageName} requires a url: parameter"
          )
      )
    val format = request.params.getOrElse("format", "json")
    if format != "json" && format != "ndjson" then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          s"activate('webhook') of stage ${request
              .stageName}: unsupported format '${format}'. Use json or ndjson"
        )
    val maxRows = request.params.get("max_rows").map(_.toInt).getOrElse(1000)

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
      s"Posting ${rows.size} row(s) of stage ${request.stageName} output ${request.table} to ${url}"
    )
    val httpRequest = HttpRequest
      .newBuilder(URI.create(url))
      .timeout(Duration.ofSeconds(30))
      .header("Content-Type", contentType)
      .POST(HttpRequest.BodyPublishers.ofString(body))
      .build()
    val response = httpClient.send(httpRequest, HttpResponse.BodyHandlers.ofString())
    if response.statusCode() < 200 || response.statusCode() >= 300 then
      throw StatusCode
        .ACTIVATION_FAILED
        .newException(
          s"activate('webhook') of stage ${request
              .stageName}: ${url} responded with status ${response.statusCode()}"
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

end WebhookActivationSink

object WebhookActivationSink:
  private lazy val defaultHttpClient: HttpClient = HttpClient
    .newBuilder()
    .connectTimeout(Duration.ofSeconds(10))
    .build()
