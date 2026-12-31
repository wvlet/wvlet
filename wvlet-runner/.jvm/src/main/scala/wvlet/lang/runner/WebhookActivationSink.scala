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

import java.io.IOException
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.time.Duration

/** The [[WebhookSink]] of the JVM */
class WebhookActivationSink(httpClient: => HttpClient = WebhookActivationSink.defaultHttpClient)
    extends WebhookSink:
  override protected def post(url: String, contentType: String, body: String): Int =
    val builder =
      try
        HttpRequest.newBuilder(URI.create(url))
      catch
        case _: IllegalArgumentException =>
          // Its message quotes the whole URL, which may hold a secret
          throw StatusCode
            .INVALID_ARGUMENT
            .newException(s"activate('webhook'): invalid URL ${UrlRedaction.redactUrl(url)}")
    val request = builder
      .timeout(Duration.ofSeconds(30))
      .header("Content-Type", contentType)
      .POST(HttpRequest.BodyPublishers.ofString(body))
      .build()
    try
      httpClient.send(request, HttpResponse.BodyHandlers.ofString()).statusCode()
    catch
      case e: IOException =>
        throw unreachable(url, e)

object WebhookActivationSink:
  private lazy val defaultHttpClient: HttpClient = HttpClient
    .newBuilder()
    .connectTimeout(Duration.ofSeconds(10))
    .followRedirects(HttpClient.Redirect.NEVER)
    .build()
