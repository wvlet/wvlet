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
package wvlet.lang.cli

import wvlet.lang.api.StatusCode
import wvlet.lang.engine.catalog.lstore.git.GitHubHttp
import wvlet.uni.http.ContentType
import wvlet.uni.http.Http
import wvlet.uni.http.HttpException
import wvlet.uni.http.HttpMaxRetryException
import wvlet.uni.http.Request

/**
  * Where `wvlet changes --sink <uri>` sends changes: each call of [[send]] carries the lines of one
  * transaction and returns once the sink has acknowledged them, so the command advances a
  * subscription only past what the sink holds (at least once)
  */
trait WvletChangeSink extends AutoCloseable:
  /** The format the sink writes when `--format` isn't given */
  def defaultFormat: WvletChangeFormat

  /** Sends the lines of one transaction, returning after the sink acknowledged them */
  def send(lines: Seq[String]): Unit

/**
  * Opens the sinks of one URI scheme. Sinks that need a platform's own client (Kafka on the JVM)
  * register a provider with `java.util.ServiceLoader` in their own module
  */
trait WvletChangeSinkProvider:
  /** The URI scheme the provider opens, such as `kafka` */
  def scheme: String

  /** A sink writing the changes of `table` to `uri` */
  def open(uri: String, table: String): WvletChangeSink

object WvletChangeSink:
  /** The sink of `uri`: an http(s) webhook, or a sink of a registered provider */
  def open(uri: String, table: String): WvletChangeSink =
    val scheme = uri.takeWhile(_ != ':').toLowerCase
    if !uri.contains("://") then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          s"wvlet changes --sink takes an http(s):// or kafka:// URI: ${uri.takeWhile(_ != '?')}"
        )
    scheme match
      case "http" | "https" if WvletChangeSinkCompat.canBlock =>
        WebhookChangeSink(uri)
      case "http" | "https" =>
        throw StatusCode
          .NOT_IMPLEMENTED
          .newException("wvlet changes --sink http(s):// needs the JVM or native wvlet CLI")
      case other =>
        WvletChangeSinkCompat
          .providers
          .find(_.scheme.equalsIgnoreCase(other))
          .map(_.open(uri, table))
          .getOrElse {
            throw StatusCode
              .NOT_IMPLEMENTED
              .newException(
                s"This wvlet CLI can't send changes to ${other}:// URIs" + (
                  if other == "kafka" then
                    " (the JVM wvlet CLI can)"
                  else
                    ""
                )
              )
          }

  end open

end WvletChangeSink

/**
  * A webhook: one POST of each transaction's lines as `application/x-ndjson`. The HTTP client
  * retries connection failures and 5xx answers with backoff; another non-2xx answer, or one after
  * the retries, fails the command, which leaves the subscription where it was
  */
class WebhookChangeSink(uri: String) extends WvletChangeSink:
  private val client = Http.client.newSyncClient
  // Webhook paths and queries often hold a secret, and so may the user part of the address, so
  // messages name only the scheme and host
  private val site = GitHubHttp.originOf(uri)

  override def defaultFormat: WvletChangeFormat = WvletChangeFormat.Jsonl

  override def send(lines: Seq[String]): Unit =
    val req = Request
      .post(uri)
      .withTextContent(lines.mkString("", "\n", "\n"))
      .withContentType(ContentType("application/x-ndjson"))
    def failed(status: Option[Int], e: Exception) = StatusCode
      .QUERY_EXECUTION_FAILURE
      .newException(
        s"The webhook at ${site} failed with ${status.fold("no answer")(c => s"status ${c}")}",
        e
      )
    val status =
      try
        client.send(req).status
      catch
        case e: HttpException =>
          throw failed(e.statusCode, e)
        // After the last retry
        case e: HttpMaxRetryException =>
          e.getCause match
            case h: HttpException =>
              throw failed(h.statusCode, e)
            case null =>
              throw failed(Some(e.response.statusCode), e)
            case _ =>
              throw failed(None, e)
    if !status.isSuccessful then
      throw StatusCode
        .QUERY_EXECUTION_FAILURE
        .newException(s"The webhook at ${site} answered ${status}")

  end send

  override def close(): Unit = client.close()

end WebhookChangeSink
