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
import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.remote.RemoteLocation

import java.net.URI
import java.net.URISyntaxException

/** The URLs that flows may post rows to, with `activate('webhook', ...)` and as a hook */
sealed trait WebhookTargets:
  /** The URL to post to for `url` of a flow, or PERMISSION_DENIED when it isn't a target */
  def check(url: String): String

object WebhookTargets:
  /** For a process that runs the flows of its own user (the command line): every URL */
  case object Open extends WebhookTargets:
    override def check(url: String): String = url

  /** For a server, which runs the flows of others: only the URLs its operator lists */
  final class Listed private[WebhookTargets] (targets: Seq[RemoteLocation]) extends WebhookTargets:
    override def check(url: String): String =
      // The request goes to what was compared, so no client can read the text in another way
      def denied(why: String): Nothing =
        throw StatusCode
          .PERMISSION_DENIED
          .newException(s"Posting to ${UrlRedaction.redactUrl(url)} is not allowed: ${why}")
      val to =
        try
          parse(url)
        catch
          case e: WvletLangException =>
            denied(e.getMessage)
      if targets.exists(allows(_, to)) then
        to.url
      else
        denied(
          "this server posts webhooks only to the URLs its operator lists (allowWebhooks in " +
            "server.jsonc)"
        )

    private def allows(target: RemoteLocation, to: RemoteLocation): Boolean =
      if target.path.endsWith("/") then
        target.scheme == to.scheme && target.host == to.host && target.port == to.port &&
        to.path.startsWith(target.path)
      else
        target.url == to.url

    /** The hosts only: the path of a webhook often is its secret */
    override def toString: String = targets
      .map(t => t.display.dropRight(t.path.length))
      .distinct
      .mkString(", ")

  end Listed

  // Also what an HTTP client of the JVM can send a request to
  private def parse(url: String): RemoteLocation =
    val l          = RemoteLocation.parse(url, allowQuery = true)
    val isSendable =
      try
        URI(l.url).getHost != null
      catch
        case _: URISyntaxException =>
          false
    if !isSendable then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(s"Invalid URL ${l.display}: it has characters that a URL must encode")
    l

  /**
    * The targets `urls`: one that ends with `/` allows every URL under it, and any other only
    * itself. None when empty.
    *
    * A host name needs https, whose certificate proves that the listed host answers. Over http, the
    * name could lead to another address, such as an internal one, whenever its DNS entry changes
    *
    * @throws wvlet.lang.api.WvletLangException
    *   INVALID_ARGUMENT for a URL that can't be a target
    */
  def listed(urls: Seq[String]): Listed = Listed(
    urls.map { u =>
      def invalid(why: String): Nothing =
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(s"Invalid URL in allowWebhooks, ${UrlRedaction.redactUrl(u)}: ${why}")
      val l = parse(u)
      if !l.isHttp then
        invalid("expected an https URL")
      // Parsed as `/`, which would allow the whole host
      if !u.takeWhile(c => c != '?' && c != '#').drop(u.indexOf("://") + 3).contains('/') then
        invalid("it needs a path; end it with / to allow the whole host")
      if l.scheme == "http" && !l.isLoopback && !isAddress(l.host) then
        invalid("use https, or http with an IP address")
      if l.path.contains('*') then
        invalid("it has no wildcards; end it with / to allow everything under it")
      if l.path.endsWith("/") && l.url != l.display then
        invalid("a URL that ends with / has no query string")
      l
    }
  )

  private def isAddress(host: String): Boolean =
    host.startsWith("[") || host.matches("""\d{1,3}(\.\d{1,3}){3}""")

  @volatile
  private var processTargets: WebhookTargets = Open

  /** The targets of this process */
  def process: WebhookTargets = processTargets

  /** Set the targets of the process, as a server does before it runs any flow */
  def setProcess(targets: WebhookTargets): Unit = processTargets = targets

end WebhookTargets
